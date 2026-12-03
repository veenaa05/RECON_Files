"""
Standalone endpoints (no imports from ReconciliationGroup, matching_engine, etc.).
Keeps: commit_data (ONE SP), reject_data (ONE SP), get_header_details, websocket_endpoint.
"""

import asyncio
import json
import logging
import os
import re
import time
import uuid as uuid_mod
from datetime import datetime, timezone, timedelta
from functools import lru_cache
from typing import Optional

# Server timezone: India Standard Time (UTC+5:30)
SERVER_TZ = timezone(timedelta(hours=5, minutes=30))

import httpx
from fastapi import BackgroundTasks, Form, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse, FileResponse
from sqlalchemy import text, or_

from database import SessionLocal, engine, UploadedFileDetails, RawTransactionData
from helpers.ws_manager import manager, push_progress
from helpers.datatype import _get_param_dropdown, _get_system_standard_dropdown

# ── Shared dropdown cache ────────────────────────────────────────────────────────

# Backward compat alias
_fetch_dropdown_cached = _get_param_dropdown
_fetch_system_standard_dropdown = _get_system_standard_dropdown


# ── LLM helpers ─────────────────────────────────────────────────────────────────

_DATE_COL_WORDS = ("date", "time", "txn_date", "txn_time", "posted", "value_date", "posting", "entry")
_DATE_COL_EXACT = {"date", "txn_date", "transaction_date", "entry_date", "posting_date"}
_AMOUNT_COL_EXACT = {"amount", "txn_amount", "transaction_amount", "settlement_amount", "balance"}
_AMOUNT_WORDS = ("amount", "amt", "balance", "debit", "credit", "value", "sum", "total", "payable", "receivable")

_DATATYPE_MAP = {
    "date": ["date", "date_only", "ddmmyyyy"],
    "excel_serial_fix": ["date", "date_only", "ddmmyyyy", "excel_serial_fix"],
    "datetime": ["datetime", "timestamp", "ddmmyyyy_hhmmss"],
    "numeric": ["numeric", "integer", "double"],
    "currency": ["currency", "money"],
    "text": ["text", "string", "varchar", "char"],
    "boolean": ["boolean", "bool", "yes_no"],
}


# ── Value-based datatype detection (used by get-header-details) ─────────────────
#
# Datatypes are worked out from the actual cell values, not the column name:
#   excel_serial_fix : date column mixing Excel serial numbers (e.g. 45658) with real dates,
#                      or a date-named column holding only Excel serial numbers
#   datetime         : every date value carries a time (e.g. 01-01-2026 13:45:00)
#   date             : date values without a time
#   time             : time-only values (e.g. 13:29:41)
#   boolean          : true/false, yes/no, y/n
#   numeric          : numbers (commas and currency symbols allowed)
#   text             : anything else

_DTYPE_SAMPLE_ROWS = 300          # rows sampled per upload
_DTYPE_MIN_SHARE = 0.9            # share of non-empty values that must agree
_EXCEL_SERIAL_MIN, _EXCEL_SERIAL_MAX = 30000, 55000   # ~1982 .. ~2050
_EMPTY_VALUES = {"", "nan", "none", "null", "nat", "n/a", "na", "-"}
_BOOL_VALUES = {"true", "false", "yes", "no", "y", "n"}
_NAME_DATE_WORDS = ("date", "posted", "posting")

_DATE_ONLY_FMTS = (
    "%d-%m-%Y", "%d/%m/%Y", "%d.%m.%Y", "%Y-%m-%d", "%Y/%m/%d", "%m/%d/%Y", "%m-%d-%Y",
    "%d-%m-%y", "%d/%m/%y", "%d-%b-%Y", "%d-%b-%y", "%d %b %Y", "%d %B %Y", "%d-%B-%Y",
    "%b %d %Y", "%b %d, %Y",
)
_TIME_PARTS = ("%H:%M:%S", "%H:%M", "%I:%M:%S %p", "%I:%M %p", "%H:%M:%S.%f", "%I:%M:%S%p", "%I:%M%p")

_RE_HAS_DIGIT = re.compile(r"\d")
_RE_CURRENCY = re.compile(r"[,\s$€£¥₹]|^rs\.?|^inr", re.IGNORECASE)
# Cheap shape checks so strptime is only tried on values that look like a date/time
_RE_TIME = re.compile(r"^\d{1,2}:\d{2}(:\d{2}(\.\d+)?)?\s?([AaPp][Mm])?$")
_RE_DATE = re.compile(
    r"^(\d{1,4}[-/.]\d{1,2}[-/.]\d{2,4}"            # 01-01-2026, 2026/01/01, 1.1.26
    r"|\d{1,2}[- ][A-Za-z]{3,9}[- ,]+\d{2,4}"        # 01-Jan-2026, 1 January 2026
    r"|[A-Za-z]{3,9} \d{1,2},? \d{4})$"              # Jan 1, 2026
)
_RE_DATETIME = re.compile(r"^(.+?)[ T](\d{1,2}:\d{2}(?::\d{2}(?:\.\d+)?)?\s?(?:[AaPp][Mm])?)$")


def _parses(value: str, fmts) -> Optional[datetime]:
    for fmt in fmts:
        try:
            return datetime.strptime(value, fmt)
        except ValueError:
            continue
    return None


def _to_number(value: str) -> Optional[float]:
    try:
        return float(_RE_CURRENCY.sub("", value))
    except ValueError:
        return None


@lru_cache(maxsize=20000)
def _classify_value(value: str) -> str:
    """Return one of: serial, date, datetime, time, bool, number, text."""
    low = value.lower()
    if low in _BOOL_VALUES:
        return "bool"
    if not _RE_HAS_DIGIT.search(value):
        return "text"
    num = _to_number(value)
    if num is not None:
        if _EXCEL_SERIAL_MIN <= num <= _EXCEL_SERIAL_MAX:
            return "serial"
        return "number"
    if _RE_TIME.match(value):
        return "time" if _parses(value.upper(), _TIME_PARTS) else "text"
    if _RE_DATE.match(value):
        return "date" if _parses(value, _DATE_ONLY_FMTS) else "text"
    m = _RE_DATETIME.match(value)
    if m and _RE_DATE.match(m.group(1)) and _parses(m.group(1), _DATE_ONLY_FMTS):
        t = _parses(m.group(2).upper(), _TIME_PARTS)
        if t is not None:
            # Excel date cells are read back as "YYYY-MM-DD 00:00:00"; a midnight time is a plain date.
            return "date" if (t.hour, t.minute, t.second, t.microsecond) == (0, 0, 0, 0) else "datetime"
    return "text"


def _detect_column_datatype(values, col_name="") -> Optional[str]:
    """Work out a column's datatype from its sample values. Returns None if there are no values."""
    cleaned = [str(v).strip() for v in values if v is not None and str(v).strip().lower() not in _EMPTY_VALUES]
    total = len(cleaned)
    if total == 0:
        return None

    counts = {"serial": 0, "date": 0, "datetime": 0, "time": 0, "bool": 0, "number": 0, "text": 0}
    for v in cleaned:
        counts[_classify_value(v)] += 1

    def share(n):
        return n / total >= _DTYPE_MIN_SHARE

    date_like = counts["date"] + counts["datetime"]
    name_is_date = any(w in str(col_name).lower() for w in _NAME_DATE_WORDS)

    # Mix of Excel serial numbers and real dates
    if counts["serial"] and date_like and share(counts["serial"] + date_like):
        return "excel_serial_fix"
    if date_like and share(date_like):
        return "datetime" if counts["datetime"] == date_like else "date"
    # Time-only values: if the column name is clearly a system-standard "Time" column,
    # treat as text (not Transaction Time). "Time" is a standard system column name,
    # and "Transaction Time" is a system standard name, not a datatype.
    _SYSTEM_TIME_NAMES = {"time", "system time"}
    if counts["time"] and share(counts["time"]):
        name_lower = str(col_name).lower().strip()
        if name_lower in _SYSTEM_TIME_NAMES:
            return "text"  # standard system column — "Time" is not a datatype
        return "time"
    # Only serial numbers, in a column whose name says it is a date
    if name_is_date and counts["serial"] and share(counts["serial"]):
        return "excel_serial_fix"
    if counts["bool"] and share(counts["bool"]):
        return "boolean"
    if share(counts["number"] + counts["serial"]):
        return "numeric"
    return "text"


def _detect_datatypes_from_rows(rows, columns) -> dict:
    """Detect a datatype per column from raw_transaction_data rows (data_json dicts)."""
    samples = {col: [] for col in columns}
    for dj in rows:
        if not isinstance(dj, dict):
            continue
        for i, col in enumerate(columns):
            val = dj.get(col)
            if val is None:
                val = dj.get(str(i))  # rows still keyed by position
            if val is not None:
                samples[col].append(val)
    detected = {}
    for col in columns:
        dtype = _detect_column_datatype(samples[col], col)
        if dtype:
            detected[col] = dtype
    return detected


# Mapping from value-based detection output to dropdown datatype names
_DETECT_TO_DROPDOWN = {
    "text": "Text",
    "bool": "Boolean",
    "number": "Number",
    "numeric": "Number",
    "date": "Date",
    "datetime": "Date",
    # "Transaction Time" is a system standard name, not a datatype; the dropdown has no time type.
    "time": "Text",
    "boolean": "Boolean",
    "serial": "Date – Excel corruption fix",
    "currency": "Number",
    # Map other stored datatype names to dropdown options
    "date_only": "Date",
    "ddmmyyyy": "Date",
    "ddmmyyyy_hhmmss": "Date",
    "excel_serial_fix": "Date – Excel corruption fix",
    "date_serial": "Date – Excel serial",
    "combination_rule": "Date – combination rule",
    "varchar": "Text",
    "string": "Text",
    "char": "Text",
    "money": "Number",
    "integer": "Number",
    "double": "Number",
}


def _canon_name(s) -> str:
    return re.sub(r"[^a-z0-9]", "", str(s or "").lower())


def _to_dropdown(dtype) -> str:
    """Detected / LLM datatype code → the datatype dropdown's own spelling.

    The UI matches datatypes by name. The names above use an en dash ("Date – Excel corruption
    fix") while parameter_master has a middle dot ("Date · Excel corruption fix"), so the UI
    found no match and left the datatype blank. Match on letters/digits only to get the DB name.
    """
    if not dtype:
        return dtype
    name = _DETECT_TO_DROPDOWN.get(dtype, _DETECT_TO_DROPDOWN.get(str(dtype).lower(), dtype))
    names = list(_fetch_dropdown_cached().values())
    if name in names:
        return name
    key = _canon_name(name)
    return next((n for n in names if _canon_name(n) == key), name)


def _resolve_standard_name(std, standard_dropdown: dict) -> dict:
    """Return {"id": <dashed uuid>, "name": <dropdown name>} for an LLM standard_name, or an empty one.

    The LLM echoes dropdown keys as 32-char hex (no dashes) — the UI compares with dashed uuids and
    showed nothing — and sometimes returns a truncated id or an id from another dropdown. Only ids
    found in the standard-name dropdown are kept; otherwise the name is looked up.
    """
    empty = {"id": None, "name": ""}
    if not isinstance(std, dict) or not standard_dropdown:
        return empty
    by_hex = {k.lower(): (k, v) for k, v in standard_dropdown.items()}
    sid = str(std.get("id") or "").strip()
    try:
        hit = by_hex.get(uuid_mod.UUID(sid).hex) if sid else None
    except (ValueError, AttributeError):
        hit = None
    if not hit and std.get("name"):
        key = _canon_name(std["name"])
        hit = next(((k, v) for k, v in standard_dropdown.items() if _canon_name(v) == key), None)
    if not hit:
        return empty
    return {"id": str(uuid_mod.UUID(hit[0])), "name": hit[1]}


def _finalize_columns(columns: list, standard_dropdown: dict) -> list:
    """Make WebSocket column metadata directly usable by the UI: datatype as the dropdown name
    (same convention as get-header-details "datatypes"), its uuid, and a valid standard name."""
    dt_ids = {v: k for k, v in _fetch_dropdown_cached().items()}
    for c in columns or []:
        if not isinstance(c, dict):
            continue
        c["datatype"] = _to_dropdown(c.get("datatype") or "")
        hx = dt_ids.get(c["datatype"])
        c["datatype_id"] = str(uuid_mod.UUID(hx)) if hx else None
        c["standard_name"] = _resolve_standard_name(c.get("standard_name"), standard_dropdown)
    return columns


def _prefer_detected_dtype(detected: str, suggested: str) -> str:
    """Pick the final datatype: values win, except numeric vs currency (values can't tell those apart)."""
    if not detected:
        return suggested
    if detected == "numeric":
        return suggested if suggested in ("currency", "numeric") else "numeric"
    return detected


def _build_column_classifier_prompt(columns_info: list, dropdown: dict, standard_dropdown: dict = None) -> str:
    """Build the LLM prompt for column classification.
    
    columns_info entries may carry:
      - column_name: the column header from the file
      - header_value: the value from the header row (for when re-keyed headers differ from original)
      - sample_values: list of up to 3 sample data values from rows below the header
      - existing_datatype: the value-based detected datatype (e.g. 'date', 'numeric', 'text')
      - existing_standard: pre-existing system standard name (if any)
    """
    # Build datatype dropdown list string
    dropdown_list = ""
    for uid, name in sorted(dropdown.items()):
        dropdown_list += f"  - {uid} → {name}\n"

    # Build system standard name dropdown list string
    standard_list = ""
    if standard_dropdown:
        for uid, name in sorted(standard_dropdown.items()):
            standard_list += f"  - {uid} → {name}\n"

    # Build columns info string
    columns_str = ""
    for i, col in enumerate(columns_info):
        col_name = col.get("column_name", col.get("name", f"Column_{i}"))
        header_val = col.get("header_value", "")
        sample_vals = col.get("sample_values", [])
        sample_str = "; ".join(str(v) for v in sample_vals[:3]) if sample_vals else ""
        existing_datatype = col.get("existing_datatype", "")
        existing_standard = col.get("existing_standard", "")
        columns_str += f"  - Column: {col_name} | Header: {header_val} | Sample Values: {sample_str} | Existing Datatype: {existing_datatype} | Existing Standard: {existing_standard}\n"

    return f"""You are a financial reconciliation column classifier.

Analyze each column and classify it for use in a bank reconciliation system.

COLUMN DROPDOWN (datatype UUID → name):
{dropdown_list}
""" + (f"""
SYSTEM STANDARD NAME DROPDOWN (UUID → name):
{standard_list}
""" if standard_list else "") + f"""
COLUMNS TO CLASSIFY:
{columns_str}

RULES:
1. datatype: Choose ONLY ONE of these values: date, datetime, date_serial_fix, numeric, currency, text, boolean
   IMPORTANT: datatype must be from the list above. Do NOT put system standard names (like "Transaction Time") as the datatype.
   - date/datetime: contains date/time values
   - numeric/currency: contains monetary/number values
   - text: contains reference/narration/other text values (e.g. outlet names, card numbers)
   - boolean: true/false or yes/no values
   - If a column has a date-like name but the sample values are text (like outlet names), use datatype=text
2. standard_name: EVERY column must get a standard name from the SYSTEM STANDARD NAME DROPDOWN.
   - Pick the entry that best matches the column's purpose, judged from the column name AND its sample values.
   - When there is no exact match, pick the closest related entry (e.g. a transaction / reference id
     column → the closest reference-type entry; a transaction type such as SALE/REFUND → the closest
     type/status entry). Do not leave it empty because the match is not perfect.
   - Copy the id and name exactly as written in the dropdown; never use an id from the datatype dropdown.
   - Use {{"id": null, "name": ""}} only if the dropdown above is empty.
3. action_key: true if this is THE primary date column OR THE primary amount column (at most 1 of each)
4. show_in_grid: true if action_key is true

USE THE SAMPLE VALUES to determine the datatype:
- If sample values look like dates (e.g. 01-01-2026, 46254) → datatype=date
- If sample values look like times (e.g. 13:45:00) → datatype=TEXT (not datetime — these are transaction times, not reconciliation dates)
- If sample values look like numbers (e.g. 6948.75, 7509.47) → datatype=currency or numeric
- If sample values look like text (e.g. MASTERCARD, Indiranagar - IN06) → datatype=text

IMPORTANT: "Transaction Time" is a SYSTEM STANDARD NAME (goes in standard_name), NOT a datatype. Never use it as datatype.

BE SPECIFIC:
- If the column name is "date", "txn_date", "posting_date" → datatype=date, action_key=true for date
- If the column name is "amount", "amt", "balance", "debit", "credit" → datatype=currency, action_key=true for amount
- "Time" column → datatype=text (even though it contains time-like values, it is NOT a system standard name for datatype — "Transaction Time" is a system standard name for the purpose field, not a datatype)
- If existing_datatype already looks correct, keep it
- If existing_standard already has a value, keep it
- Be confident — pick the best match even if not perfect

OUTPUT ONLY valid JSON array, no markdown, no extra text:
[
  {{
    "column_name": "...",
    "datatype": "date|datetime|numeric|currency|text|boolean",
    "standard_name": {{"id": "uuid-hex", "name": "dropdown_name"}},
    "action_key": true/false,
    "show_in_grid": true/false
  }},
  ...
]"""


async def _call_llm_async(prompt: str, max_retries: int = 2) -> str:
    """Call LLM asynchronously via httpx.AsyncClient. Returns raw response text."""
    llm_url = os.environ.get("LLM_URL", "https://litellm.osourceglobal.com/v1/chat/completions")
    llm_model = os.environ.get("LLM_MODEL", "local-qwen3.6-nvfp4-vllm")
    api_key = os.environ.get("API_KEY", "").strip()
    llm_timeout = float(os.environ.get("LLM_TIMEOUT", "30"))

    headers = {"Content-Type": "application/json"}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"

    attempt = 0
    while True:
        attempt += 1
        try:
            async with httpx.AsyncClient(timeout=llm_timeout) as client:
                res = await client.post(
                    llm_url,
                    headers=headers,
                    json={
                        "model": llm_model,
                        "messages": [{"role": "user", "content": prompt}],
                        "stream": False,
                    }
                )
                payload = res.json()
                raw_text = payload.get("response", "") or payload.get("choices", [{}])[0].get("message", {}).get("content", "")
                return raw_text.strip()
        except Exception as e:
            err_msg = str(e) if str(e) else f"{type(e).__name__}: {repr(e)}"
            if attempt <= max_retries:
                logging.warning(f"[LLM column classifier] retry {attempt}/{max_retries} after: {err_msg}")
                await asyncio.sleep(1.0 * attempt)
                continue
            logging.error(f"[LLM column classifier] failed after {attempt} retries: {err_msg}")
            return ""


def _parse_llm_column_result(text: str) -> list:
    """Parse LLM response into list of column classification dicts."""
    if not text:
        return []
    cleaned = text.strip()
    cleaned = re.sub(r"^```json", "", cleaned, flags=re.IGNORECASE).strip()
    cleaned = re.sub(r"^```", "", cleaned).strip()
    cleaned = re.sub(r"```$", "", cleaned).strip()
    try:
        parsed = json.loads(cleaned)
        if isinstance(parsed, list):
            return parsed
        return []
    except json.JSONDecodeError:
        first = cleaned.find("[")
        last = cleaned.rfind("]")
        if first != -1 and last != -1 and last > first:
            try:
                parsed = json.loads(cleaned[first:last + 1])
                if isinstance(parsed, list):
                    return parsed
            except json.JSONDecodeError:
                pass
    return []


async def _build_llm_prompt_async(columns_info: list, dropdown: dict, standard_dropdown: dict = None, max_retries: int = 2) -> list:
    """Async wrapper: build prompt, call LLM, parse result."""
    prompt = _build_column_classifier_prompt(columns_info, dropdown, standard_dropdown)
    raw_text = await _call_llm_async(prompt, max_retries)
    return _parse_llm_column_result(raw_text)


def _detect_columns_fallback(columns: list, datatypes: dict, detected: dict = None) -> list:
    """Fallback heuristic when LLM is unavailable. Detects datatype/action_key from column names.
    Datatypes detected from the actual values (``detected``) take precedence over name guesses."""
    detected = detected or {}
    results = []
    date_action_found = False
    amount_action_found = False

    for col_name in columns:
        cn_lower = str(col_name).lower().strip()
        existing_dtype = datatypes.get(col_name, "")

        # Determine datatype
        if cn_lower in _DATE_COL_EXACT or (not existing_dtype and any(w in cn_lower for w in _DATE_COL_WORDS)):
            col_datatype = "date"
        elif "time" in cn_lower or "txn_time" in cn_lower or "posted_at" in cn_lower:
            col_datatype = "datetime"
        elif cn_lower in _AMOUNT_COL_EXACT or any(w in cn_lower for w in _AMOUNT_WORDS):
            col_datatype = "currency"
        elif existing_dtype and existing_dtype in _DATATYPE_MAP:
            col_datatype = existing_dtype
        elif not existing_dtype:
            col_datatype = "text"
        else:
            col_datatype = existing_dtype
        col_datatype = _prefer_detected_dtype(detected.get(col_name), col_datatype)

        # Determine action_key
        is_date_action = (cn_lower in _DATE_COL_EXACT or any(w in cn_lower for w in _DATE_COL_WORDS)) and not date_action_found
        is_amount_action = (cn_lower in _AMOUNT_COL_EXACT or any(w in cn_lower for w in _AMOUNT_WORDS)) and not amount_action_found
        col_action_key = is_date_action or is_amount_action

        if is_date_action:
            date_action_found = True
        if is_amount_action:
            amount_action_found = True

        results.append({
            "column_name": col_name,
            "datatype": col_datatype,
            "standard_name": {"id": None, "name": ""},
            "action_key": col_action_key,
            "show_in_grid": col_action_key,
        })

    return results


def _merge_llm_metadata(columns: list, datatypes: dict, llm_result: list, fallback: list, detected: dict = None) -> list:
    """Merge LLM results into a columns array. Fills only null/missing values. Falls back to heuristics.
    Datatypes detected from the actual values (``detected``) take precedence over the LLM's guess."""
    detected = detected or {}
    llm_map = {}
    if llm_result:
        for item in llm_result:
            if isinstance(item, dict) and "column_name" in item:
                llm_map[item["column_name"]] = item

    if fallback:
        for item in fallback:
            if isinstance(item, dict) and "column_name" in item:
                llm_map.setdefault(item["column_name"], item)

    final_columns = []
    for col_name in columns:
        entry = llm_map.get(col_name)
        if entry:
            dtype = entry.get("datatype", "")
            std = entry.get("standard_name", {})
            ak = entry.get("action_key", False)
            sig = entry.get("show_in_grid", False)

            # Preserve existing datatype if it's more specific (uuid-based)
            existing_dtype = datatypes.get(col_name, "")
            if existing_dtype and existing_dtype not in _DATATYPE_MAP:
                dtype = existing_dtype
            dtype = _prefer_detected_dtype(detected.get(col_name), dtype)

            final_columns.append({
                "column_name": col_name,
                "datatype": dtype if dtype else "",
                "standard_name": std if std and std.get("name") else {"id": None, "name": ""},
                "action_key": ak,
                "show_in_grid": sig,
            })
        else:
            # No LLM/heuristic data — just list the column
            final_columns.append({
                "column_name": col_name,
                "datatype": detected.get(col_name, ""),
                "standard_name": {"id": None, "name": ""},
                "action_key": False,
                "show_in_grid": False,
            })

    return final_columns


async def _run_llm_column_detection(
    job_id: str,
    columns: list,
    datatypes: dict,
    detected: dict = None,
    header_row_num: int = 0,
    columns_info: list = None,
):
    """Background task: run LLM column detection and broadcast via WebSocket.
    ``detected`` holds datatypes worked out from the actual values; they win over AI/name guesses.
    
    If ``columns_info`` is provided (pre-built with header values and sample values),
    it is used directly for the LLM prompt. Otherwise, the function builds columns_info
    from the raw columns and datatypes.
    """
    logger = logging.getLogger(__name__)
    detected = detected or {}
    try:
        push_progress(job_id, {"status": "fetching", "message": "Loading dropdown data..."})

        dropdown = _fetch_dropdown_cached()
        if not dropdown:
            logger.warning("[run_llm_column_detection] No dropdown data available")
            columns_metadata = _finalize_columns(_detect_columns_fallback(columns, datatypes, detected), {})
            push_progress(job_id, {"status": "fallback", "columns": columns_metadata, "message": "Using heuristic detection"})
            return

        standard_dropdown = _fetch_system_standard_dropdown()

        # Use pre-built columns_info (with header values and samples) if provided,
        # otherwise build a minimal version for the LLM prompt
        if columns_info is None:
            columns_info = []
            for col_name in columns:
                existing_dtype = datatypes.get(col_name, "")
                columns_info.append({
                    "column_name": col_name,
                    "header_value": "",
                    "sample_values": [],
                    "existing_datatype": existing_dtype,
                    "existing_standard": "",
                })

        push_progress(job_id, {"status": "llm_calling", "message": "Analyzing columns with AI..."})
        llm_result = await _build_llm_prompt_async(columns_info, dropdown, standard_dropdown)

        if llm_result:
            columns_metadata = _finalize_columns(_merge_llm_metadata(columns, datatypes, llm_result, [], detected), standard_dropdown)
            push_progress(job_id, {"status": "complete", "columns": columns_metadata, "message": "Done"})
        else:
            columns_metadata = _finalize_columns(_detect_columns_fallback(columns, datatypes, detected), standard_dropdown)
            push_progress(job_id, {"status": "fallback", "columns": columns_metadata, "message": "Using heuristic detection"})
    except Exception as e:
        logger.error(f"[run_llm_column_detection] ERROR: {e}", exc_info=True)
        columns_metadata = _finalize_columns(_detect_columns_fallback(columns, datatypes, detected), {})
        push_progress(job_id, {"status": "error", "columns": columns_metadata, "message": f"LLM failed, using fallback: {e}"})


# ── Endpoints ───────────────────────────────────────────────────────────────────


# Remarks that mark a raw row as invalid (set by validation). Any other remark
# ('header', 'header_row', 'footer_row') marks a non-data row that is simply never committed.
_INVALID_REMARKS = (
    "Invalid", "null_date", "null_amount", "wrong_date_format", "wrong_amount_format",
    "duplicate_from_file", "duplicate_from_db",
)
# One name per duplicate kind: duplicate_from_file (in-file copy) and duplicate_from_db.
_DUPLICATE_REMARKS = ("duplicate_from_file", "duplicate_from_db")
_NON_DUP_INVALID_REMARKS = tuple(r for r in _INVALID_REMARKS if r not in _DUPLICATE_REMARKS)
_STRUCTURAL_REMARKS = ("metadata", "header", "header_row", "footer_row", "empty_row")


def _mark_footer_rows(upload_ids):
    """Mark each upload's last N rows (N = document_master.footer_row) as 'footer_row'.

    Same rule as validate-data. Only adds marks — never clears them. (The old code read
    footer_row from uploaded_file_details, which has no such column, so it always took the
    "no footer" branch and RESET every footer row's remark to NULL on each commit.)
    """
    if not upload_ids:
        return 0
    conn = engine.raw_connection()
    try:
        cur = conn.cursor()
        marked = 0
        for uid in upload_ids:
            cur.execute(
                "SELECT COALESCE(dm.footer_row, 0) FROM uploaded_file_details u "
                "JOIN document_master dm ON dm.id = u.document_id WHERE u.id = %s::uuid",
                (str(uid),),
            )
            row = cur.fetchone()
            n = int(row[0]) if row and row[0] else 0
            if n <= 0:
                continue
            cur.execute(
                "UPDATE raw_transaction_data r SET remarks = 'footer_row' "
                "FROM (SELECT id FROM raw_transaction_data WHERE upload_id = %s::uuid "
                "      ORDER BY row_num DESC LIMIT %s) f "
                "WHERE r.id = f.id AND (r.remarks IS NULL OR r.remarks = 'new' OR r.remarks = ANY(%s))",
                (str(uid), n, list(_INVALID_REMARKS)),
            )
            marked += cur.rowcount
        conn.commit()
        return marked
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def _upload_counts_after_commit(cur, upload_id, document_id, file_id):
    """Row counts / committed amount for one upload, valid at any point of the commit flow.

    Committed rows are no longer in raw_transaction_data, so they are counted where they went
    (unreconcile / reconcile / exclude, keyed by the upload's file_id); the rest from the data
    rows still in raw_transaction_data (header / metadata / footer rows excluded).
      valid    = committed rows
      invalid  = remaining rows with a non-duplicate validation remark
      total    = committed + all remaining data rows   (duplicates included)
      amount   = sum of committed amounts
      from/to  = earliest / latest committed transaction_date
    """
    cur.execute(
        "SELECT COUNT(*), "
        "       COUNT(*) FILTER (WHERE remarks = ANY(%s)), "
        "       COUNT(*) FILTER (WHERE remarks = ANY(%s)) "
        "FROM raw_transaction_data "
        "WHERE upload_id = %s::uuid AND row_num >= 1 "
        "  AND (remarks IS NULL OR NOT (remarks = ANY(%s)))",
        (list(_NON_DUP_INVALID_REMARKS), list(_DUPLICATE_REMARKS), str(upload_id), list(_STRUCTURAL_REMARKS)),
    )
    remaining, invalid, dups = cur.fetchone()
    committed, committed_amt, from_dt, to_dt = 0, 0, None, None
    if file_id and document_id:
        cur.execute(
            "SELECT COUNT(*), COALESCE(SUM(transaction_amount), 0), MIN(transaction_date), MAX(transaction_date) FROM ("
            "  SELECT transaction_amount, transaction_date FROM unreconcile_transactions WHERE file_id::text = %s AND document_id = %s::uuid"
            "  UNION ALL SELECT transaction_amount, transaction_date FROM reconcile_transactions WHERE file_id::text = %s AND document_id = %s::uuid"
            "  UNION ALL SELECT transaction_amount, transaction_date FROM exclude_transactions WHERE file_id::text = %s AND document_id = %s::uuid"
            ") t",
            (str(file_id), str(document_id)) * 3,
        )
        committed, committed_amt, from_dt, to_dt = cur.fetchone()
    committed, remaining = int(committed or 0), int(remaining or 0)
    return {
        "valid": committed, "invalid": int(invalid or 0), "duplicates": int(dups or 0),
        "total": committed + remaining, "amount": float(committed_amt or 0),
        "from_date": from_dt.date() if hasattr(from_dt, "date") else from_dt,
        "to_date": to_dt.date() if hasattr(to_dt, "date") else to_dt,
    }


def _write_upload_counts(uf, tag):
    """Recompute and store an upload's counts via usp_uploaded_file_details_update."""
    logger = logging.getLogger(__name__)
    if not uf or not uf.document_id:
        return None
    conn = engine.raw_connection()
    try:
        cur = conn.cursor()
        c = _upload_counts_after_commit(cur, uf.id, uf.document_id, uf.total_file_id)
        cur.execute(
            "CALL public.usp_uploaded_file_details_update("
            "%s::uuid, %s::uuid, %s, %s, NULL, NULL, %s::date, %s::date, %s::numeric, %s)",
            (str(uf.id), str(uf.document_id), c["valid"], c["invalid"],
             c["from_date"], c["to_date"], c["amount"], c["total"]),
        )
        conn.commit()
        logger.info(f"[{tag}] uploaded_file_details {uf.id}: valid={c['valid']} invalid={c['invalid']} "
                    f"duplicates_left={c['duplicates']} total={c['total']} amount={c['amount']} "
                    f"from={c['from_date']} to={c['to_date']}")
        return c
    except Exception as e:
        conn.rollback()
        logger.error(f"[{tag}] uploaded_file_details count update failed for {uf.id}: {e}", exc_info=True)
        return None
    finally:
        conn.close()


def _move_rows_to_unreconcile(cur, row_ids, user_id):
    """Copy exactly these raw_transaction_data rows into unreconcile_transactions, then
    delete exactly those rows from raw_transaction_data. Returns (inserted, deleted).

    Works by row id and takes document_id from uploaded_file_details, so rows whose own
    raw_transaction_data.document_id is NULL are moved too (SP_COMMIT_VALID_RECORDS filters
    on raw.document_id, skipped those rows, and the follow-up DELETE then lost them).
    """
    if not row_ids:
        return 0, 0
    try:
        user_uuid = str(uuid_mod.UUID(str(user_id))) if user_id else None
    except (ValueError, AttributeError):
        user_uuid = None
    ids = [int(i) for i in row_ids]
    cur.execute(
        """
        INSERT INTO unreconcile_transactions (
            document_id, side, transaction_amount, "references",
            company_id, created_by, created_date,
            remarks, checksum, remaining_columns, batch_no,
            transaction_date, file_id, recon_status
        )
        SELECT
            ufd.document_id::uuid, rtd.side, rtd.amount, rtd."references"::text,
            ufd.company_id::uuid, COALESCE(%s::uuid, ufd.created_by::uuid), now(),
            CASE WHEN rtd.remarks = 'new' THEN NULL ELSE rtd.remarks END,
            rtd.checksums, rtd.remaining_columns::text, ufd.batch_no,
            rtd.txn_datetime::timestamp, rtd.file_id, 0
        FROM raw_transaction_data rtd
        JOIN uploaded_file_details ufd ON rtd.upload_id = ufd.id
        WHERE rtd.id = ANY(%s)
        """,
        (user_uuid, ids),
    )
    inserted = cur.rowcount
    if inserted != len(ids):
        # Never delete staging rows that did not reach unreconcile_transactions.
        raise RuntimeError(f"Inserted {inserted} of {len(ids)} rows into unreconcile_transactions; nothing committed")
    cur.execute("DELETE FROM raw_transaction_data WHERE id = ANY(%s)", (ids,))
    return inserted, cur.rowcount


def commit_data(
    document_id: str = Form(...),
    company_id: str = Form(...),
    user_id: str = Form(...),
):
    """Commit valid records — ONE SP call.

    Valid rows = data rows (row_num >= 1) of the document whose remark is empty or 'new'
    (freshly uploaded) and that have a transaction date and amount. Header / footer rows and
    rows marked invalid by validation are never committed.
    """
    logger = logging.getLogger(__name__)
    t0 = time.time()
    logger.info(f"[commit_data] START doc={document_id}, user={user_id}")

    db = SessionLocal()
    try:
        doc_uuid = None
        try:
            doc_uuid = uuid_mod.UUID(document_id)
        except (ValueError, AttributeError):
            pass

        doc_filter = (
            UploadedFileDetails.document_id == str(doc_uuid)
        ) if doc_uuid else (
            UploadedFileDetails.file_name == document_id
        )

        def _raw_query():
            return db.query(RawTransactionData).join(
                UploadedFileDetails, RawTransactionData.upload_id == UploadedFileDetails.id
            ).filter(doc_filter, RawTransactionData.row_num >= 1)

        # Footer rows first, so a footer row whose mark was lost can never become a candidate.
        _mark_footer_rows([str(u.id) for u in db.query(UploadedFileDetails.id).filter(doc_filter).all()])

        # Candidate data rows: not yet remarked (NULL) or freshly uploaded ('new').
        # Row 0 is the header/metadata row and is never a data row.
        candidates = _raw_query().filter(
            or_(RawTransactionData.remarks.is_(None), RawTransactionData.remarks == "new")
        ).all()
        valid_records = [
            r for r in candidates
            if r.amount is not None and r.txn_datetime is not None and str(r.txn_datetime).strip() != ""
        ]
        # Rows without amount/date cannot be committed; they are marked null_amount / null_date below.
        valid_id_set = {r.id for r in valid_records}
        missing_ids = [int(r.id) for r in candidates if r.id not in valid_id_set]
        missing_amount_date = len(missing_ids)

        if not valid_records:
            invalid_count = _raw_query().filter(RawTransactionData.remarks.in_(_INVALID_REMARKS)).count() + missing_amount_date
            if invalid_count > 0:
                # Duplicates are left in staging: they are committed only by commit-all-data.
                dup_count = _raw_query().filter(RawTransactionData.remarks.in_(_DUPLICATE_REMARKS)).count()
                return {
                    "status_code": 400,
                    "error": f"Cannot commit: {invalid_count} rows have validation issues (including {dup_count} duplicates).",
                    "invalid_count": invalid_count,
                    "duplicate_count": dup_count,
                }
            already_committed = db.query(UploadedFileDetails).filter(
                doc_filter, UploadedFileDetails.file_status == "valid"
            ).count()
            if already_committed > 0:
                return {
                    "document_id": document_id, "records_moved": 0, "amount_sum": 0.0,
                    "upload_ids": [], "message": "Records already committed"
                }
            return {"status_code": 400, "error": "No valid records found for this document"}

        upload_ids = list(set(str(r.upload_id) for r in valid_records))

        uploads_for_marking = db.query(UploadedFileDetails).filter(
            UploadedFileDetails.id.in_(upload_ids)
        ).all()

        valid_ids = [int(r.id) for r in valid_records]

        # One transaction: mark rows lacking amount/date, then move exactly the valid rows
        # (remarks NULL / 'new') into unreconcile_transactions and delete them from staging.
        # Duplicates and invalid rows stay in raw_transaction_data.
        raw_conn = engine.raw_connection()
        try:
            cur = raw_conn.cursor()
            try:
                if missing_ids:
                    cur.execute(
                        "UPDATE raw_transaction_data "
                        "SET remarks = CASE WHEN amount IS NULL THEN 'null_amount' ELSE 'null_date' END "
                        "WHERE id = ANY(%s)",
                        (missing_ids,),
                    )
                inserted, removed = _move_rows_to_unreconcile(cur, valid_ids, user_id)
            finally:
                cur.close()
            raw_conn.commit()
        except Exception:
            raw_conn.rollback()
            raise
        finally:
            raw_conn.close()

        result = {
            "document_id": document_id,
            "records_moved": len(valid_ids),
            "amount_sum": float(sum(float(r.amount) for r in valid_records)),
            "upload_ids": upload_ids,
        }
        skipped = _raw_query().filter(RawTransactionData.remarks.in_(_INVALID_REMARKS)).count()
        if skipped:
            result["invalid_rows_not_committed"] = skipped
        logger.info(f"[commit_data] inserted {inserted}, removed {removed} committed rows from staging")

        # ── Update uploaded_file_details with row counts and totals ──
        # Counts come from _upload_counts_after_commit (committed rows + remaining data rows),
        # NOT from what is left in raw_transaction_data: the committed rows were just deleted,
        # so the old "remarks IS NULL" count gave valid ≈ 0 and total = valid + invalid
        # (no duplicates, but metadata/header rows counted as invalid).
        totals = {}
        for uf in uploads_for_marking:
            if str(uf.id) in upload_ids:
                c = _write_upload_counts(uf, "commit_data")
                if c:
                    totals[str(uf.id)] = {"total_amount": c["amount"], "from_date": c["from_date"], "to_date": c["to_date"]}
        if len(totals) == 1:
            result.update(next(iter(totals.values())))
        elif totals:
            result["upload_totals"] = totals

        if upload_ids:
            for uf in uploads_for_marking:
                if str(uf.id) in upload_ids:
                    uf.committed_by = user_id
                    uf.committed_date = datetime.now(SERVER_TZ).replace(tzinfo=None)
                    uf.pending_action = "FALSE"
                    uf.file_status = "valid"
        db.commit()

        logger.info(f"[commit_data] DONE: {result.get('records_moved', 0)} records in {time.time()-t0:.2f}s")
        return result

    except ValueError:
        return {"status_code": 400, "error": "Invalid document_id UUID format"}
    except Exception as e:
        elapsed = time.time() - t0
        logger.error(f"[commit_data] ERROR ({elapsed:.2f}s): {e}", exc_info=True)
        return {"status_code": 500, "error": str(e)}
    finally:
        db.close()


def commit_all_data(
    upload_id: str = Form(...),
    user_id: str = Form(...),
):
    """Commit in-file duplicate and in-db duplicate records.

    Unlike commit_data (which moves valid new rows with empty/new remarks + valid amount/date),
    this endpoint only moves rows marked duplicate_from_file (in-file copy) or
    duplicate_from_db to unreconcile_transactions and deletes them from raw_transaction_data.
    Rows with null_amount, null_date, wrong_date_format, wrong_amount_format are excluded.
    Header / footer rows are also excluded.
    """
    logger = logging.getLogger(__name__)
    t0 = time.time()
    logger.info(f"[commit_all_data] START upload={upload_id}, user={user_id}")

    db = SessionLocal()
    try:
        upload_uuid = None
        try:
            upload_uuid = uuid_mod.UUID(upload_id)
        except (ValueError, AttributeError):
            return {"status_code": 400, "error": "Invalid upload_id format"}

        # Footer rows first, so a footer row is never committed as a duplicate.
        _mark_footer_rows([str(upload_uuid)])

        # Only rows validation marked as duplicates (in-file or from-db). Valid 'new' rows
        # belong to commit-data; invalid rows (null_amount, wrong_date_format, ...) and
        # header / footer rows are never committed.
        eligible = (
            db.query(RawTransactionData)
            .filter(
                RawTransactionData.upload_id == upload_uuid,
                RawTransactionData.row_num >= 1,
                RawTransactionData.remarks.in_(_DUPLICATE_REMARKS),
            )
            .all()
        )
        logger.info(f"[commit_all_data] Eligible duplicate rows: {len(eligible)}")
        if not eligible:
            return {"status_code": 400, "error": "No eligible records to commit (in-file duplicate or in-db duplicate)"}

        eligible_ids = [int(r.id) for r in eligible]

        uf = db.query(UploadedFileDetails).filter(
            UploadedFileDetails.id == upload_uuid
        ).first()

        raw_conn = engine.raw_connection()
        try:
            cur = raw_conn.cursor()
            try:
                inserted, removed = _move_rows_to_unreconcile(cur, eligible_ids, user_id)
            finally:
                cur.close()
            raw_conn.commit()
        except Exception:
            raw_conn.rollback()
            raise
        finally:
            raw_conn.close()
        logger.info(f"[commit_all_data] inserted {inserted}, removed {removed} duplicate rows from staging")

        result = {
            "upload_id": upload_id,
            "total_eligible": len(eligible),
            "records_moved": inserted,
            "amount_sum": float(sum(float(r.amount) for r in eligible if r.amount is not None)),
            "upload_ids": [upload_id],
        }

        if uf:
            uf.committed_by = user_id
            uf.committed_date = datetime.now(SERVER_TZ).replace(tzinfo=None)
            uf.pending_action = "FALSE"
            uf.file_status = "valid"
        db.commit()

        # ── Update uploaded_file_details (committed + remaining data rows; see _upload_counts_after_commit)
        # Previously: valid = rows left with remarks IS NULL (≈ 0), total = valid + invalid, and
        # total_amount was overwritten with the amount of the duplicates committed in this call only.
        c = _write_upload_counts(uf, "commit_all_data")
        if c:
            result.update({"total_amount": c["amount"], "from_date": c["from_date"], "to_date": c["to_date"]})

        logger.info(f"[commit_all_data] DONE: {result.get('records_moved', 0)} records in {time.time()-t0:.2f}s")
        return result

    except Exception as e:
        elapsed = time.time() - t0
        logger.error(f"[commit_all_data] ERROR ({elapsed:.2f}s): {e}", exc_info=True)
        return {"status_code": 500, "error": str(e)}
    finally:
        db.close()


def reject_data(
    document_id: str = Form(...),
    company_id: str = Form(...),
    user_id: str = Form(...),
):
    """Reject: ONE SP call."""
    logger = logging.getLogger(__name__)
    t0 = time.time()
    logger.info(f"[reject_data] START doc={document_id}, user={user_id}")

    db = SessionLocal()
    try:
        doc_uuid = None
        try:
            doc_uuid = uuid_mod.UUID(document_id)
        except (ValueError, AttributeError):
            pass

        doc_filter = (
            UploadedFileDetails.document_id == str(doc_uuid)
        ) if doc_uuid else (
            UploadedFileDetails.file_name == document_id
        )

        uploads = db.query(UploadedFileDetails).filter(doc_filter).all()
        upload_ids = [str(u.id) for u in uploads]

        if not upload_ids:
            return {"status_code": 400, "error": "No uploads found for this document"}

        # Delete every staging row of the document's uploads. By upload_id, not
        # raw_transaction_data.document_id (SP_REJECT_ALL_RECORDS): that column is NULL on
        # some rows, which the SP left behind.
        raw_conn = engine.raw_connection()
        try:
            cur = raw_conn.cursor()
            try:
                cur.execute(
                    "DELETE FROM raw_transaction_data WHERE upload_id = ANY(%s::uuid[])",
                    (upload_ids,),
                )
                deleted = cur.rowcount
            finally:
                cur.close()
            raw_conn.commit()
            result = {"document_id": document_id, "records_deleted": deleted}
        except Exception:
            raw_conn.rollback()
            raise
        finally:
            raw_conn.close()
        result["upload_ids"] = upload_ids

        for uf in uploads:
            uf.rejected_by = user_id
            uf.rejected_date = datetime.now(SERVER_TZ).replace(tzinfo=None)
            uf.pending_action = "FALSE"
            uf.file_status = "rejected"
        db.commit()

        logger.info(f"[reject_data] DONE: {len(upload_ids)} uploads rejected in {time.time()-t0:.2f}s")
        return result

    except Exception as e:
        elapsed = time.time() - t0
        logger.error(f"[reject_data] ERROR ({elapsed:.2f}s): {e}", exc_info=True)
        return {"status_code": 500, "error": str(e)}
    finally:
        db.close()


def _order_columns_like_excel(db, upload_id, upload_rec, columns):
    """Return `columns` in the original Excel column order.

    Order sources, in priority:
      1. `_headers` of the metadata row (row_num = 0) — the file's columns as parsed at upload.
      2. `detected_columns` list order — kept in file order and renamed in place by Step 3
         re-keying, so it also covers columns whose key changed to the header value.
    The source matching the most keys wins; the other only places what is left.
    Columns found in neither keep their relative order at the end.
    """
    sources = []

    def _add(names):
        seq = [n for n in (names or []) if isinstance(n, str)]
        if seq:
            sources.append(seq)

    try:
        meta = db.execute(text(
            "SELECT data_json FROM raw_transaction_data WHERE upload_id = :uid AND row_num = 0 LIMIT 1"
        ), {"uid": upload_id}).fetchone()
        mj = meta[0] if meta else None
        if isinstance(mj, str):
            mj = json.loads(mj)
        if isinstance(mj, dict):
            _add(mj.get("_headers"))
    except Exception:
        pass

    dc = upload_rec.detected_columns if upload_rec else None
    if isinstance(dc, str):
        try:
            dc = json.loads(dc)
        except (json.JSONDecodeError, TypeError):
            dc = None
    if isinstance(dc, list):
        ordered_dc = sorted(
            (c for c in dc if isinstance(c, dict)),
            key=lambda c: c.get("display_order") if isinstance(c.get("display_order"), (int, float)) else 10 ** 9,
        )
        _add([c.get("column_name") or c.get("sourceColumn") or c.get("destinationColumn") for c in ordered_dc])

    if not sources:
        return columns
    colset = set(columns)
    sources.sort(key=lambda seq: -len(colset.intersection(seq)))  # stable: _headers wins ties
    rank = {}
    for seq in sources:
        for n in seq:
            if n in colset and n not in rank:
                rank[n] = len(rank)
    fallback = {c: i for i, c in enumerate(columns)}
    return sorted(columns, key=lambda c: (rank.get(c, 10 ** 9), fallback[c]))


async def get_header_details(upload_id: str, header_row_num: Optional[int], background_tasks: BackgroundTasks):
    """Get header values asynchronously. Returns immediately with row_data, then sends columns via WebSocket."""
    logger = logging.getLogger(__name__)
    job_id = str(uuid_mod.uuid4())

    db = SessionLocal()
    try:
        upload_rec = db.query(UploadedFileDetails).filter(UploadedFileDetails.id == upload_id).first()
        if not upload_rec:
            return {"status_code": 400, "error": f"No upload found for upload_id={upload_id}"}

        if header_row_num is None and upload_rec.document_id:
            # Existing document: use its stored header row when none is sent.
            hr = db.execute(text("SELECT header_row FROM document_master WHERE id = :d"),
                            {"d": str(upload_rec.document_id)}).scalar()
            header_row_num = int(hr) if hr else None
        if header_row_num is None or header_row_num < 1:
            return {"status_code": 400, "error": "Row number must be >= 1"}

        # row_num in DB = Excel row number directly (row_num=0 is metadata, row_num=1 = Excel row 1, etc.)
        header_row = db.execute(text(
            "SELECT data_json FROM raw_transaction_data WHERE upload_id = :uid AND row_num = :rn LIMIT 1"
        ), {"uid": upload_id, "rn": header_row_num}).fetchone()

        if not header_row:
            return {"status_code": 400, "error": "No header row found in raw_transaction_data"}

        header_json = header_row[0] if isinstance(header_row[0], dict) else json.loads(header_row[0]) if isinstance(header_row[0], str) else {}
        columns = header_json.get("_headers", [])
        datatypes = header_json.get("_datatypes", {})

        if not columns:
            # Fallback: use the keys from the header row itself (post-Step 3 re-keyed data).
            # data_json is jsonb, which does NOT preserve key order (it sorts keys by length),
            # so restore the Excel column order from the stored metadata.
            if isinstance(header_json, dict):
                columns = [k for k in header_json.keys() if not k.startswith("_")]
                if not columns:
                    return {"status_code": 400, "error": "No columns found in header row"}
                columns = _order_columns_like_excel(db, upload_id, upload_rec, columns)
            else:
                return {"status_code": 400, "error": "No columns found in header row"}

        row_data = []
        has_col_keys = False
        if columns and isinstance(header_json, dict):
            # If the header row doesn't have column name keys (still has _headers),
            # the row_data should be the column names themselves
            has_col_keys = any(k in header_json for k in columns) if columns else False
            for col in columns:
                if has_col_keys:
                    val = header_json.get(col)
                    if val is None or (isinstance(val, str) and val == "NULL"):
                        row_data.append(f"Column_{columns.index(col)}")
                    else:
                        row_data.append(str(val))
                else:
                    # Header row hasn't been re-keyed; the column name IS the value
                    row_data.append(col)

        # Work out each column's datatype from the actual data rows (below the header row).
        # Falls back to the datatype stored at upload time when a column has no values.
        detected = {}
        try:
            sample_rows = db.execute(text(
                "SELECT data_json FROM raw_transaction_data "
                "WHERE upload_id = :uid AND row_num > :rn ORDER BY row_num LIMIT :lim"
            ), {"uid": upload_id, "rn": header_row_num, "lim": _DTYPE_SAMPLE_ROWS}).fetchall()
            rows = []
            for (dj,) in sample_rows:
                if isinstance(dj, str):
                    try:
                        dj = json.loads(dj)
                    except (json.JSONDecodeError, TypeError):
                        continue
                rows.append(dj)
            detected = _detect_datatypes_from_rows(rows, columns)
        except Exception as det_err:
            logger.warning(f"[get_header_details] datatype detection skipped: {det_err}")

        datatypes = dict(datatypes)
        datatypes.update(detected)

        # Map detected value-based types to dropdown datatype names (in Excel column order)
        dropdown_datatypes = {}
        for col in columns:
            if col in datatypes:
                dropdown_datatypes[col] = _to_dropdown(datatypes[col])
        for col, dtype in datatypes.items():
            if col not in dropdown_datatypes:
                dropdown_datatypes[col] = _to_dropdown(dtype)

        # ── Name columns by the chosen header row's values ──
        # data_json keys come from the row the parser took as header at upload (e.g. a title row
        # like "OSOURCE" → keys "OSOURCE", "Unnamed: 1", ...). When the user picks another header
        # row, the real names are that row's values (Step 3 re-keys data_json to exactly these),
        # so datatypes / LLM columns are keyed by them, not by the internal keys.
        display_name = {c: c for c in columns}
        if has_col_keys:
            used = set()
            for i, col in enumerate(columns):
                name = row_data[i] if i < len(row_data) else col
                if not name or name in used:
                    name = col
                used.add(name)
                display_name[col] = name
        if any(k != v for k, v in display_name.items()):
            dropdown_datatypes = {display_name.get(k, k): v for k, v in dropdown_datatypes.items()}
            detected = {display_name.get(k, k): v for k, v in detected.items()}

        response = {
            "upload_id": upload_id,
            "header_row_num": header_row_num,
            "row_data": row_data,
            "datatypes": dropdown_datatypes,
            "job_id": job_id,
        }

        if upload_rec.detected_columns and isinstance(upload_rec.detected_columns, dict):
            for col, dtype in upload_rec.detected_columns.items():
                if col not in dropdown_datatypes or not dropdown_datatypes[col]:
                    dropdown_datatypes[col] = _to_dropdown(dtype)
                response["datatypes"][col] = dropdown_datatypes.get(col, dtype)

        # ── Build columns_info with header row values + data sample rows for LLM ──
        header_value_map = {}  # col_name -> value from header row
        for i, col in enumerate(columns):
            if has_col_keys and isinstance(header_json, dict):
                header_value_map[col] = str(header_json.get(col, "")) if header_json.get(col) not in (None, "", "NULL") else ""
            else:
                header_value_map[col] = col  # header row hasn't been re-keyed

        # Sample data rows from below the header (up to 1000 rows for LLM context)
        _LLM_SAMPLE_ROWS = 1000
        sample_data_rows = []
        try:
            sample_result = db.execute(text(
                "SELECT data_json FROM raw_transaction_data "
                "WHERE upload_id = :uid AND row_num > :rn AND (remarks IS NULL OR remarks = 'new') "
                "ORDER BY row_num LIMIT :lim"
            ), {"uid": upload_id, "rn": header_row_num, "lim": _LLM_SAMPLE_ROWS}).fetchall()
            for (dj,) in sample_result:
                if isinstance(dj, str):
                    try:
                        dj = json.loads(dj)
                    except (json.JSONDecodeError, TypeError):
                        continue
                if isinstance(dj, dict):
                    sample_data_rows.append(dj)
        except Exception:
            pass

        columns_info_for_llm = []
        for col in columns:
            sample_vals = []
            if sample_data_rows:
                for row in sample_data_rows[:20]:  # up to 20 sample values is enough
                    val = row.get(col, "")
                    if val is not None and str(val).strip() not in ("", "NULL", "None"):
                        sample_vals.append(str(val))
                        if len(sample_vals) >= 3:
                            break
            columns_info_for_llm.append({
                "column_name": display_name[col],
                "header_value": header_value_map.get(col, ""),
                "sample_values": sample_vals,
                "existing_datatype": dropdown_datatypes.get(display_name[col], ""),
                "existing_standard": "",
            })

        background_tasks.add_task(
            _run_llm_column_detection, job_id, [display_name[c] for c in columns],
            response["datatypes"], detected, header_row_num,
            columns_info_for_llm,
        )
        return response

    except Exception as e:
        logger.error(f"[get_header_details_async] ERROR: {e}", exc_info=True)
        return {"status_code": 500, "error": str(e)}
    finally:
        db.close()


async def websocket_endpoint(websocket: WebSocket, job_id: str):
    """WebSocket endpoint for progress updates."""
    await manager.connect(websocket, job_id)
    try:
        db = SessionLocal()
        db.close()

        while True:
            await websocket.receive_text()

    except WebSocketDisconnect:
        manager.disconnect(websocket, job_id)
    except Exception:
        manager.disconnect(websocket, job_id)
