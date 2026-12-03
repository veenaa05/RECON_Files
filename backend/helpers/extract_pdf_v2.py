"""
extract_pdf_v2 — PDF extraction via LangGraph pipeline.

Adapted from Loyalty Reconciliation repo (Flask → FastAPI).
Accepts a PDF file + field_config JSON, runs LLM-based extraction,
normalization, and validation, returns extracted transactions.
"""

import os
import json
import tempfile
import traceback
import time
import uuid
import logging
from pathlib import Path
from typing import List, Optional, Any, Dict
from dataclasses import dataclass, field
from datetime import datetime

import pymupdf
import pytesseract
import pandas as pd
from PIL import Image
import io
import httpx
from fastapi import UploadFile, File, Form
from fastapi.responses import JSONResponse

logger = logging.getLogger(__name__)


# ─────────────────────────────────────────────────────────────────────────────
# 1. State
# ─────────────────────────────────────────────────────────────────────────────

@dataclass(repr=True)
class TransactionState:
    pdf_path: str = ""
    field_config_path: Optional[str] = None

    raw_text: str = ""
    pages: List[str] = field(default_factory=list)
    is_scanned: bool = False

    ocr_text: str = ""
    extracted_text: str = ""

    merged_content: str = ""

    document_type: Optional[str] = None
    confidence: float = 0.0

    extracted_transactions: List[Dict[str, Any]] = field(default_factory=list)
    normalized_transactions: List[Dict[str, Any]] = field(default_factory=list)

    validation_errors: List[str] = field(default_factory=list)

    retry_count: int = 0
    max_retries: int = 3

    final_response: Dict[str, Any] = field(default_factory=dict)


# ─────────────────────────────────────────────────────────────────────────────
# 2. Field config loader
# ─────────────────────────────────────────────────────────────────────────────

import functools

@functools.lru_cache(maxsize=8)
def _load_field_config_cached(path: str, mtime: float) -> dict:
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def load_field_config(path: str = None) -> dict:
    if not path:
        return {"ErrorMsg": "Json prompt file missing."}
    mtime = os.path.getmtime(path)
    return _load_field_config_cached(path, mtime)


# ─────────────────────────────────────────────────────────────────────────────
# 3. LLM call (LiteLLM-compatible, matches existing LLM_URL pattern)
# ─────────────────────────────────────────────────────────────────────────────

def invoke_llm(system_prompt: str, user_text: str, model: Optional[str] = None, max_retries: int = 2) -> str:
    """Sync LLM call — matches existing project LLM setup (matching_engine.py)."""
    from os import getenv
    base_url = getenv("LLM_URL", "").strip()
    model_name = model or getenv("LLM_MODEL", "")
    api_key = getenv("API_KEY", "").strip()

    if not base_url:
        raise RuntimeError("LLM_URL not configured — cannot extract PDF")

    payload = {
        "model": model_name,
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_text},
        ],
        "stream": False,
        "response_format": {"type": "json_object"},
        "temperature": 0,
        "top_p": 0.1,
        "seed": 42,
        "max_tokens": 4000,
    }
    headers = {"Content-Type": "application/json"}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"

    last_exc: Optional[Exception] = None
    for attempt in range(1, max_retries + 2):
        start_time = time.perf_counter()
        try:
            with httpx.Client(timeout=600.0) as client:
                response = client.post(
                    base_url,
                    json=payload,
                    headers=headers,
                )
                response.raise_for_status()
                data = response.json()
                content = data["choices"][0]["message"]["content"]
                total_time = time.perf_counter() - start_time
                logger.info(
                    f"[TIMING] invoke_llm: {total_time:.2f}s | "
                    f"len={len(content)} | attempt={attempt}"
                )
                return content
        except (httpx.HTTPStatusError, httpx.RequestError, KeyError, IndexError) as e:
            last_exc = e
            if attempt <= max_retries:
                wait = attempt * 3
                logger.warning(f"[WARNING] LLM error (attempt {attempt}/{max_retries + 1}): {e} — retrying in {wait}s")
                time.sleep(wait)
                continue
            raise RuntimeError(f"LLM unreachable after {max_retries + 1} attempts: {e}") from e

    raise RuntimeError(f"LLM failed after {max_retries + 1} attempts: {last_exc}")


# ─────────────────────────────────────────────────────────────────────────────
# 4. Nodes
# ─────────────────────────────────────────────────────────────────────────────

MIN_CHARS_PER_PAGE = 40


def _looks_scanned(raw_text: str, num_pages: int) -> bool:
    if num_pages == 0:
        return True
    avg_chars_per_page = len(raw_text.strip()) / num_pages
    return avg_chars_per_page < MIN_CHARS_PER_PAGE


def load_pdf_node(state: TransactionState) -> dict:
    doc = pymupdf.open(state.pdf_path)
    try:
        pages = [page.get_text() for page in doc]
    finally:
        doc.close()
    raw_text = "\n".join(pages)
    is_scanned = _looks_scanned(raw_text, num_pages=len(pages))
    return {"pages": pages, "raw_text": raw_text, "is_scanned": is_scanned}


def ocr_node(state: TransactionState) -> dict:
    doc = pymupdf.open(state.pdf_path)
    try:
        ocr_pages = []
        for page in doc:
            pix = page.get_pixmap(dpi=300)
            img = Image.open(io.BytesIO(pix.tobytes("png")))
            ocr_pages.append(
                pytesseract.image_to_string(img, config="--psm 6 -c preserve_interword_spaces=1")
            )
    finally:
        doc.close()
    return {"ocr_text": "\n".join(ocr_pages)}


def extract_text_node(state: TransactionState) -> dict:
    return {"extracted_text": state.raw_text}


def merge_content_node(state: TransactionState) -> dict:
    merged = state.ocr_text if state.is_scanned else state.extracted_text
    return {"merged_content": merged}


def _build_extraction_prompt(config: dict) -> str:
    field_lines = "\n".join(
        f"  - {f['name']}: {f['description']}" for f in config["fields"]
    )
    prompt = (
        "You are given the raw text of a financial statement. It may contain "
        "a single flat table, or multiple sections grouped by some heading "
        "(terminal, account, category, etc.), each with its own subtotal row.\n"
        "First, locate the transaction table(s) - ignore headers, footers, "
        "page numbers, and any surrounding narrative text.\n"
        "Then extract every individual transaction row into a JSON array. "
        "Each element must have exactly these fields (use null for any field "
        "that is genuinely not present in the source):\n"
        f"{field_lines}\n"
        "Different statements use different column names and layouts for the "
        "same underlying data - match each field to the column whose "
        "MEANING fits its description, not by exact wording or position.\n"
        "Do NOT emit subtotal, 'Total for ...', section-total, or grand-total "
        "rows as transactions. Skip any row whose value is a sum of other "
        "rows in its section rather than a single transaction's value.\n"
        "Read every field value directly from its own column in the source "
        "text - do NOT calculate, derive, or infer any field's value from "
        "other fields. If a value is not explicitly present as its own "
        "column entry, use null for that field.\n"
        "Some statements contain more than one column that could plausibly "
        "match a field's description. When a field's description states it "
        "must satisfy an arithmetic or logical relationship with other fields, "
        "use that relationship to pick the correct column.\n"
        "Respond with ONLY a JSON array, even if there is exactly one "
        "transaction — return an array containing that single object. "
        "No markdown fences, no commentary."
    )
    extra = config.get("extra_instructions")
    if extra:
        prompt += extra + "\n"
    return prompt


def _is_grounded(raw_value, source_text: str) -> bool:
    if raw_value is None or raw_value == "":
        return True
    needle = str(raw_value).replace(",", "").strip()
    haystack = source_text.replace(",", "")
    return needle in haystack


def extract_transactions_node(state: TransactionState) -> dict:
    config = load_field_config(state.field_config_path)
    system_prompt = _build_extraction_prompt(config)

    if state.retry_count > 0:
        system_prompt += (
            f" This is retry attempt {state.retry_count}. The previous attempt "
            f"failed validation with these errors: {state.validation_errors}. "
            "Fix those specific issues."
        )

    raw_response = invoke_llm(system_prompt, state.merged_content)
    field_names = {f["name"] for f in config["fields"]}
    amount_field_names = {f["name"] for f in config["fields"] if f.get("type") == "amount"}

    transactions = []
    try:
        parsed = json.loads(raw_response)
        if isinstance(parsed, list):
            transactions = parsed
        elif isinstance(parsed, dict):
            list_values = [v for v in parsed.values() if isinstance(v, list)]
            if list_values:
                transactions = list_values[0]
            elif field_names & set(parsed.keys()):
                transactions = [parsed]
    except json.JSONDecodeError:
        logger.error(f"[ERROR] JSON parse failed: {raw_response[:500]!r}")

    if not transactions:
        logger.warning(f"[WARNING] extract_transactions_node produced 0 transactions.")

    # Grounding pass: drop ungrounded amounts
    for idx, txn in enumerate(transactions):
        if not isinstance(txn, dict):
            continue
        for fname in amount_field_names:
            val = txn.get(fname)
            if not _is_grounded(val, state.merged_content):
                logger.info(f"[GROUNDING] Txn {idx}: dropping ungrounded '{fname}': {val!r}")
                txn[fname] = None

    return {"extracted_transactions": transactions}


_DATETIME_FORMATS = ("%m/%d/%Y %I:%M:%S %p", "%d/%m/%Y %I:%M:%S %p")
_DATE_FORMATS = ("%m/%d/%Y", "%d/%m/%Y", "%d-%m-%Y", "%Y-%m-%d", "%d %b %Y", "%d-%b-%Y", "%d %B %Y")


def _normalize_date(value: str) -> str:
    if not value:
        return ""
    value = value.strip()
    for fmt in _DATETIME_FORMATS:
        try:
            return datetime.strptime(value, fmt).strftime("%Y-%m-%d")
        except (ValueError, AttributeError):
            continue
    date_part = value.split(" ")[0]
    for fmt in _DATE_FORMATS:
        try:
            return datetime.strptime(date_part, fmt).strftime("%Y-%m-%d")
        except (ValueError, AttributeError):
            continue
    return value


def _normalize_amount(value) -> Optional[float]:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    cleaned = str(value).replace(",", "").replace("₹", "").replace("Rs.", "").strip()
    match = __import__('re').match(r"^[A-Za-z]{2,4}\s*(-?[\d.]+)$", cleaned)
    if match:
        cleaned = match.group(1)
    try:
        return float(cleaned)
    except ValueError:
        return None


def normalize_transactions_node(state: TransactionState) -> dict:
    config = load_field_config(state.field_config_path)
    fields = config["fields"]
    field_names = {f["name"] for f in fields}
    recon = config.get("recon_check")
    currency_field_names = [
        f["name"] for f in fields
        if f.get("type") == "text" and (f["name"] == "currency" or f["name"].endswith("_currency"))
    ]

    def _paired_amount_field(currency_field_name, recon):
        if currency_field_name == "currency":
            return recon["gross_field"] if recon else None
        if currency_field_name.endswith("_currency"):
            candidate = currency_field_name[:-len("_currency")] + "_amount"
            if candidate in field_names:
                return candidate
        return None

    def _extract_currency(value, fallback):
        if fallback:
            return str(fallback).strip().upper()
        match = __import__('re').match(r"^([A-Za-z]{2,4})\s*-?[\d.]", value.strip())
        if match:
            return match.group(1).upper()
        return None

    inferred_currency = {}
    for cf in currency_field_names:
        if not state.extracted_transactions:
            break
        if not state.extracted_transactions[0].get(cf):
            amount_field = _paired_amount_field(cf, recon)
            if amount_field and state.extracted_transactions:
                c = _extract_currency(state.extracted_transactions[0].get(amount_field), None)
                if c:
                    inferred_currency[cf] = c

    normalized = []
    for txn in state.extracted_transactions:
        row = {}
        for f in fields:
            name, ftype = f["name"], f.get("type", "text")
            value = txn.get(name)
            if ftype == "date":
                row[name] = _normalize_date(value) or None
            elif ftype == "amount":
                row[name] = _normalize_amount(value)
            elif name in currency_field_names:
                currency = value or inferred_currency.get(name)
                row[name] = str(currency).strip().upper() if currency else None
            else:
                row[name] = value.strip() if isinstance(value, str) else value

        if recon and all(row.get(recon[k]) is not None for k in ("fee_field", "net_field", "gross_field")):
            expected_gross = round(row[recon["fee_field"]] + row[recon["net_field"]], 2)
            actual_gross = row.get(recon["gross_field"])
            tolerance = recon.get("tolerance", 0.02)
            if abs(expected_gross - actual_gross) > tolerance:
                row["_recon_mismatch"] = True

        normalized.append(row)

    return {"normalized_transactions": normalized}


def validate_transactions_node(state: TransactionState) -> dict:
    config = load_field_config(state.field_config_path)
    required_fields = [f["name"] for f in config["fields"] if f.get("required")]
    recon = config.get("recon_check")

    errors = []
    if not state.normalized_transactions:
        errors.append("No transactions were extracted.")

    for idx, txn in enumerate(state.normalized_transactions):
        for name in required_fields:
            if txn.get(name) in (None, ""):
                errors.append(f"Transaction {idx}: missing required field '{name}'.")
        if recon and txn.get("_recon_mismatch"):
            gross = txn.get(recon["gross_field"])
            fee = txn.get(recon["fee_field"])
            net = txn.get(recon["net_field"])
            errors.append(
                f"Transaction {idx}: reconciliation mismatch - "
                f"{recon['gross_field']} ({gross}) != {recon['fee_field']} ({fee}) + {recon['net_field']} ({net})."
            )

    return {"validation_errors": errors}


def retry_extraction_node(state: TransactionState) -> dict:
    return {"retry_count": state.retry_count + 1}


def generate_json_node(state: TransactionState) -> dict:
    config = load_field_config(state.field_config_path)
    recon = config.get("recon_check")
    txns = state.normalized_transactions

    totals = {}
    if recon:
        for key in ("gross_field", "fee_field", "net_field"):
            field_name = recon[key]
            totals[field_name] = round(sum(t.get(field_name) or 0 for t in txns), 2)

    clean_txns = [{k: v for k, v in t.items() if k != "_recon_mismatch"} for t in txns]

    return {
        "final_response": {
            "pdf_path": state.pdf_path,
            "document_type": state.document_type,
            "is_scanned": state.is_scanned,
            "transactions": clean_txns,
            "transaction_count": len(clean_txns),
            "totals": totals,
            "validation_errors": state.validation_errors,
            "retries_used": state.retry_count,
            "status": "success" if not state.validation_errors else "completed_with_errors",
        }
    }


# ─────────────────────────────────────────────────────────────────────────────
# 5. Pipeline (Flask → FastAPI adapter)
# ─────────────────────────────────────────────────────────────────────────────

def _apply(state: TransactionState, updates: dict) -> TransactionState:
    for k, v in updates.items():
        setattr(state, k, v)
    return state


def _timed(name: str, timings: dict, func, *args, **kwargs):
    start = time.perf_counter()
    result = func(*args, **kwargs)
    timings[name] = round(time.perf_counter() - start, 3)
    return result


def run_extraction_pipeline(pdf_path: str, field_config_path: str = None) -> dict:
    state = TransactionState(pdf_path=pdf_path, field_config_path=field_config_path)
    timings = {}

    state = _apply(state, load_pdf_node(state))
    state = _apply(state, ocr_node(state) if state.is_scanned else extract_text_node(state))
    state = _apply(state, merge_content_node(state))

    attempt = 0
    while True:
        attempt += 1
        state = _apply(state, extract_transactions_node(state))
        state = _apply(state, normalize_transactions_node(state))
        state = _apply(state, validate_transactions_node(state))

        if not state.validation_errors or state.retry_count >= state.max_retries:
            break
        state.retry_count += 1

    state = _apply(state, generate_json_node(state))
    timings["total"] = round(time.perf_counter() - 0, 3)
    state.final_response["step_timings_sec"] = timings
    return state.final_response


# ─────────────────────────────────────────────────────────────────────────────
# 6. FastAPI endpoint
# ─────────────────────────────────────────────────────────────────────────────

# Create a temp directory for uploads in the project root
_RECON_API_DIR = os.path.dirname(os.path.abspath(__file__))
_EXTRACTION_DIR = os.path.join(_RECON_API_DIR, "..", "extract_uploads")
os.makedirs(_EXTRACTION_DIR, exist_ok=True)


async def extract_pdf_v2(
    pdf_file: UploadFile = File(...),
    field_config_path: UploadFile = File(...),
):
    """Extract transactions from a PDF file using LLM-based pipeline.

    Accepts multipart/form-data with:
      - pdf_file: PDF file to extract from
      - field_config_path: JSON file defining field names, types, and descriptions
    """
    temp_pdf_path = None
    temp_config_path = None

    try:
        # Validate PDF
        if not pdf_file.filename.lower().endswith('.pdf'):
            return JSONResponse(
                status_code=400,
                content={"status": "error", "message": "Uploaded file must be a PDF"},
            )

        # Save temp files
        temp_pdf_path = Path(_EXTRACTION_DIR) / f"{uuid.uuid4().hex}.pdf"
        content = await pdf_file.read()
        temp_pdf_path.write_bytes(content)

        temp_config_path = Path(_EXTRACTION_DIR) / f"{uuid.uuid4().hex}.json"
        config_content = await field_config_path.read()
        temp_config_path.write_bytes(config_content)

        # Validate JSON
        try:
            json.loads(config_content.decode("utf-8"))
        except json.JSONDecodeError as e:
            return JSONResponse(
                status_code=400,
                content={"status": "error", "message": f"Invalid field_config JSON: {e}"},
            )

        # Run pipeline
        final_response = run_extraction_pipeline(
            pdf_path=str(temp_pdf_path),
            field_config_path=str(temp_config_path),
        )

        extracted_data = final_response["transactions"]
        validation_errors = final_response.get("validation_errors", [])
        step_timings = final_response.get("step_timings_sec", {})

        if not extracted_data:
            return JSONResponse(
                status_code=400,
                content={
                    "status": "failed",
                    "message": (
                        "Data could not be extracted. Please verify the correct "
                        "PDF file was uploaded and matches the expected column layout."
                    ),
                    "inserted_record_count": 0,
                    "data": [],
                    "step_timings_sec": step_timings,
                },
            )

        response = {
            "status": "success" if not validation_errors else "completed_with_errors",
            "message": "Data extracted successfully" if not validation_errors
                       else "Data extracted with validation warnings - please review.",
            "inserted_record_count": len(extracted_data),
            "data": extracted_data,
            "step_timings_sec": step_timings,
        }
        if validation_errors:
            response["validation_errors"] = validation_errors
        return JSONResponse(status_code=200, content=response)

    except Exception as e:
        logger.error(f"[extract_pdf_v2] ERROR: {e}", exc_info=True)
        return JSONResponse(
            status_code=500,
            content={
                "status": "error",
                "message": str(e),
                "traceback": traceback.format_exc(),
                "inserted_record_count": 0,
                "data": [],
            },
        )

    finally:
        # Cleanup temp files
        for p in (temp_pdf_path, temp_config_path):
            if p and os.path.exists(str(p)):
                try:
                    os.remove(str(p))
                except OSError:
                    pass
