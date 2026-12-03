"""
Step 4: ConvertComputedColumnData — Python-level conversion + SP call
"""

import hashlib
import json
import logging
import uuid as uuid_mod
from datetime import datetime, date, timedelta
from decimal import Decimal, InvalidOperation
from functools import lru_cache

try:
    import orjson as _orjson
    HAS_ORJSON = True
except ImportError:
    HAS_ORJSON = False

from sqlalchemy import text

from fastapi import Form
from fastapi.responses import JSONResponse

from helpers.upload_sp import usp_upload_column_mapping_upsert
from database import engine, UploadedFileDetails, DocumentMaster, RawTransactionData, SessionLocal


def _json_dumps(obj):
    """Fast JSON serialization — uses orjson if available."""
    if HAS_ORJSON:
        return _orjson.dumps(obj).decode()
    return json.dumps(obj, separators=(',', ':'))


def _json_loads(s):
    """Fast JSON deserialization — uses orjson if available."""
    if isinstance(s, bytes):
        if HAS_ORJSON:
            return _orjson.loads(s)
        return json.loads(s)
    if HAS_ORJSON:
        return _orjson.loads(s)
    return json.loads(s)

# ── Constants ──

_DATE_TYPES = {"date", "datetime", "excel_corruption_fix", "excel_serial", "combination_rule"}
_NUMERIC_TYPES = {"numeric", "currency", "money", "number", "float", "decimal"}
_REF_TYPES = {"text", "varchar", "str", "string", "char"}

_CURRENCY_REMOVAL = [("$", ""), ("Rs.", ""), ("Rs ", ""), ("INR ", ""), ("\u20ac", ""), ("\u00a3", ""), ("\u00a5", "")]

_DATETIME_FORMATS = [
    "%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%dT%H:%M:%S",
    "%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%dT%H:%M:%S.%f",
    "%d-%m-%Y %H:%M:%S", "%d/%m/%Y %H:%M:%S", "%m-%d-%Y %H:%M:%S",
    "%d-%m-%Y %H:%M", "%d/%m/%Y %H:%M", "%d.%m.%Y %H:%M:%S", "%d.%m.%Y %H:%M",
    "%Y/%m/%d %H:%M:%S", "%Y/%m/%d %H:%M", "%m/%d/%Y %H:%M:%S", "%m/%d/%Y %H:%M",
    "%d-%m-%Y %I:%M:%S %p", "%d/%m/%Y %I:%M:%S %p", "%d-%m-%Y %I:%M %p", "%d/%m/%Y %I:%M %p",
    "%m/%d/%Y %I:%M:%S %p", "%m/%d/%Y %I:%M %p", "%Y-%m-%d %I:%M:%S %p",
    "%d-%b-%Y %H:%M:%S", "%d-%b-%Y %H:%M", "%d %b %Y %H:%M:%S", "%d %b %Y %H:%M",
    "%Y-%m-%d", "%d-%m-%Y", "%d/%m/%Y", "%m-%d-%Y", "%m/%d/%Y",
]
_DATE_ONLY_FORMATS = [
    "%Y-%m-%d", "%d-%m-%Y", "%d/%m/%Y", "%m-%d-%Y", "%m/%d/%Y",
    "%Y/%m/%d", "%d-%b-%Y", "%d-%b-%y", "%d %b %Y", "%d %B %Y",
    "%d.%m.%Y", "%d-%m-%y", "%d/%m/%y", "%Y%m%d",
    "%b-%Y", "%B-%Y", "%b %Y", "%B %Y",
]

# Excel stores dates as days since 1899-12-30 ("serial" numbers, e.g. 46024 = 2026-01-02).
_EXCEL_EPOCH = datetime(1899, 12, 30)
_EXCEL_SERIAL_MIN, _EXCEL_SERIAL_MAX = 20000, 80000   # ~1954 .. ~2119

# Canonical date datatypes understood by Step 4 (see _canonical_dtype)
_DATE_FAMILY = {"date", "datetime", "excel_serial_fix"}
_REF_WORDS = ("ref", "card", "narrat", "part", "type", "outlet", "merchant", "bank", "auth", "arn", "mid", "currency", "settlement", "batch", "code")
_AMOUNT_WORDS = ("amount", "amt", "balance", "debit", "credit", "value", "sum", "total")
_DATE_COL_WORDS = ("date", "time", "txn_date", "txn_time", "posted", "value_date")

_DATE_COL_EXACT = {"date", "txn_date", "transaction_date"}
_AMOUNT_COL_EXACT = {"amount", "txn_amount", "transaction_amount", "settlement_amount"}


# ── Caches ──

_DATATYPE_DROPDOWN_UUID = "cab11266-e72f-4137-ae7e-4fbf0773509f"
_SYSTEM_STANDARD_DROPDOWN_UUID = "aad338c2-d449-4c63-8c94-24308b1a15f5"


def _fetch_dropdown(uuid: str) -> dict[str, str]:
    """Fetch a parameter master dropdown from DB via fn_drp_get_data."""
    try:
        db = SessionLocal()
        try:
            rows = db.execute(
                text(f"SELECT id, value FROM fn_drp_get_data('parameter', NULL, '{uuid}'::uuid)")
            )
            result = {}
            for row in rows:
                iid = str(row[0])
                val = str(row[1]) if row[1] else ""
                try:
                    result[uuid_mod.UUID(str(iid)).hex] = val
                except (ValueError, AttributeError):
                    pass
            return result
        finally:
            db.close()
    except Exception:
        return {}


def _fetch_group_dropdown(group_uuid: str) -> dict[str, str]:
    """Active parameter_master rows of one parameter group as {uuid hex: description}."""
    try:
        db = SessionLocal()
        try:
            rows = db.execute(
                text("SELECT id, description FROM parameter_master "
                     "WHERE parameter_group_id = CAST(:g AS uuid) AND is_active = true"),
                {"g": group_uuid},
            )
            return {uuid_mod.UUID(str(r[0])).hex: (str(r[1]) if r[1] else "") for r in rows}
        finally:
            db.close()
    except Exception:
        return {}


@lru_cache(maxsize=1)
def _get_param_dropdown() -> dict[str, str]:
    """Datatype dropdown {uuid hex: description} (Text, Number, Date, Date · Excel corruption fix, ...).

    Read by parameter_group_id: fn_drp_get_data('parameter', NULL, <group>) ignores the group
    and returns every parameter (~200 rows: months, roles, statuses, ...), which went into the
    LLM column prompt as "datatypes" — slow, and the LLM sometimes picked one of them
    (e.g. the Date *datatype* id as a column's standard name).
    """
    return _fetch_group_dropdown(_DATATYPE_DROPDOWN_UUID) or _fetch_dropdown(_DATATYPE_DROPDOWN_UUID)


@lru_cache(maxsize=1)
def _get_system_standard_dropdown() -> dict[str, str]:
    """Fetch system standard name dropdown from parameter_master by parameter_group_id."""
    try:
        db = SessionLocal()
        try:
            rows = db.execute(
                text(f"SELECT id, description FROM parameter_master WHERE parameter_group_id = '{_SYSTEM_STANDARD_DROPDOWN_UUID}' AND is_active = true")
            )
            result = {}
            for row in rows:
                iid = str(row[0])
                val = str(row[1]) if row[1] else ""
                try:
                    result[uuid_mod.UUID(str(iid)).hex] = val
                except (ValueError, AttributeError):
                    pass
            return result
        finally:
            db.close()
    except Exception:
        return {}


@lru_cache(maxsize=512)
def _datatype_name_cached(uuid_val: str) -> str:
    """Cached UUID → type name lookup."""
    if not uuid_val:
        return ""
    try:
        uid = uuid_mod.UUID(str(uuid_val)).hex
    except (ValueError, AttributeError):
        return ""
    return _get_param_dropdown().get(uid, "")


def _dtype_name(value) -> str:
    """Datatype name for a dropdown UUID, or the value itself when a plain name is sent (e.g. 'datetime')."""
    if not value:
        return ""
    name = _datatype_name_cached(value)
    return name if name else str(value)


def _canonical_dtype(name) -> str:
    """Map any datatype name to one canonical value.

    'Date' -> date; 'datetime' / 'timestamp' -> datetime;
    'Date - Excel corruption fix' / 'Date - Excel serial' / 'excel_serial_fix' / 'excel_corruption_fix'
    -> excel_serial_fix; 'Date - combination rule' / 'combination_rule' -> date;
    'Number' / 'numeric' / 'currency' ... -> numeric; 'Boolean' -> boolean; 'Text' ... -> text.
    """
    n = str(name or "").strip().lower()
    if not n:
        return ""
    if "excel" in n or "serial" in n or "corruption" in n:
        return "excel_serial_fix"
    if "combination" in n:
        return "date"
    if n in ("datetime", "timestamp", "date_time", "date time", "date & time") or ("date" in n and "time" in n):
        return "datetime"
    if n in ("date", "date_only", "ddmmyyyy"):
        return "date"
    if n in _NUMERIC_TYPES or n in ("integer", "int", "double"):
        return "numeric"
    if n in ("boolean", "bool", "yes_no"):
        return "boolean"
    if n in _REF_TYPES:
        return "text"
    return n


def _is_date_family(name) -> bool:
    return _canonical_dtype(name) in _DATE_FAMILY


# ── Pure functions (no I/O) ──

def _is_same_type(datatype_uuid: str, attribute_type_uuid: str) -> bool:
    if not datatype_uuid or not attribute_type_uuid:
        return False
    try:
        return uuid_mod.UUID(str(datatype_uuid)) == uuid_mod.UUID(str(attribute_type_uuid))
    except (ValueError, AttributeError):
        return False


def _excel_serial_to_datetime(s):
    """'46024' / '46024.0' / '46024.5625' -> datetime, or None if s is not an Excel serial date."""
    try:
        serial = float(str(s).strip())
    except (ValueError, TypeError):
        return None
    if not (_EXCEL_SERIAL_MIN <= serial <= _EXCEL_SERIAL_MAX):
        return None
    # round to whole seconds so 0.5625 -> 13:30:00 exactly
    return _EXCEL_EPOCH + timedelta(seconds=round(serial * 86400))


def _to_datetime(s, date_format=None):
    """Parse a date / datetime string or an Excel serial number into a datetime (None if impossible)."""
    s = str(s).strip()
    if not s:
        return None
    if date_format:
        try:
            return datetime.strptime(s, date_format)
        except ValueError:
            pass
    for fmt in _DATETIME_FORMATS:
        try:
            return datetime.strptime(s, fmt)
        except ValueError:
            continue
    for fmt in _DATE_ONLY_FORMATS:
        try:
            return datetime.strptime(s, fmt)
        except ValueError:
            continue
    return _excel_serial_to_datetime(s)


def _parse_date(s, date_format=None):
    d = _to_datetime(s, date_format)
    return d.strftime("%Y-%m-%d") if d else None


def _parse_datetime(s, date_format=None):
    d = _to_datetime(s, date_format)
    return d.strftime("%Y-%m-%dT%H:%M:%S") if d else None


def _parse_numeric(s):
    for prefix, replacement in _CURRENCY_REMOVAL:
        s = s.replace(prefix, replacement)
    s = s.replace(",", "")
    try:
        d = Decimal(s)
        return float(d)
    except (InvalidOperation, ValueError):
        return s


def _parse_boolean(s):
    return s.lower() in ("true", "1", "yes", "y", "t")


def _convert_value(value, target_datatype, date_format=None):
    if value is None or value in ("", "NULL", "None"):
        return None
    s = str(value).strip()
    if not s or s in ("NULL", "None"):
        return None
    dt = _canonical_dtype(target_datatype)
    if dt in ("date", "excel_serial_fix"):
        # Dates, datetimes and Excel serial numbers all become yyyy-mm-dd.
        # If the value cannot be read as a date, keep it unchanged (never blank it out).
        return _parse_date(s, date_format) or s
    elif dt == "datetime":
        # Dates, datetimes and Excel serial numbers all become yyyy-mm-ddTHH:MM:SS.
        return _parse_datetime(s, date_format) or s
    elif dt == "numeric":
        return _parse_numeric(s)
    elif dt == "boolean":
        return _parse_boolean(s)
    # Fallback: if the datatype is not recognised (e.g. an unknown UUID),
    # still attempt Excel serial → date conversion for any value that looks
    # like an Excel serial number (20000-80000).  This catches date columns
    # where the frontend sent a generic datatype UUID instead of the actual
    # date-type UUID.
    serial_dt = _excel_serial_to_datetime(s)
    if serial_dt is not None:
        return serial_dt.strftime("%Y-%m-%d") if date_format is None else serial_dt.strftime(date_format)
    return s


# ── Pre-built column config helpers ──

def _build_col_cache(column_configs):
    """Pre-parse column configs into a fast lookup dict. Called once per side."""
    cache = {}  # col_name -> {datatype_name, data_transform, needs_conversion, ...}
    key_date = None
    key_amount = None
    ref_cols = []
    remaining_cols = []

    for col_config in column_configs:
        if not isinstance(col_config, dict):
            continue
        col_name = col_config.get("column_name") or col_config.get("destinationColumn", "") or col_config.get("sourceColumn", "")
        if not col_name:
            continue

        attr_type_uuid = col_config.get("attribute_type") or col_config.get("attributeType") or ""
        datatype_uuid = col_config.get("datatype") or col_config.get("dataType") or ""
        datatype_name = _dtype_name(datatype_uuid)   # UUID from dropdown or plain name ("datetime")
        action_key = col_config.get("action_key", False) or col_config.get("actionKey", False)
        data_transform = col_config.get("data_transformation") or col_config.get("data_format") or col_config.get("date_format")

        needs_conversion = not _is_same_type(datatype_uuid, attr_type_uuid)

        cache[col_name] = {
            "datatype_name": datatype_name,
            "data_transform": data_transform,
            "needs_conversion": needs_conversion,
            "action_key": action_key,
        }

        if action_key:
            eff_dtype = (datatype_name or "").lower()
            eff_attr = col_config.get("attribute_type") or col_config.get("attributeType") or ""
            eff_attr_type = (_dtype_name(eff_attr) or "").lower()
            if _is_date_family(eff_attr_type) or _is_date_family(eff_dtype):
                if not key_date:
                    key_date = col_name
            elif eff_dtype in _NUMERIC_TYPES:
                if not key_amount:
                    key_amount = col_name
            else:
                # Text/unknown type — check name for amount/date cues before treating as ref
                cn_lower = col_name.lower()
                if any(w in cn_lower for w in _AMOUNT_WORDS) and not key_amount:
                    key_amount = col_name
                elif any(w in cn_lower for w in _DATE_COL_WORDS) and not key_date:
                    key_date = col_name
                elif col_name not in ref_cols:
                    ref_cols.append(col_name)
        else:
            if col_name not in remaining_cols:
                remaining_cols.append(col_name)

    return cache, {
        "key_date": key_date,
        "key_amount": key_amount,
        "ref_cols": ref_cols,
        "remaining_cols": remaining_cols,
    }


def _convert_side_data(upload_id, col_cache, col_info, nrows=5):
    """Convert columns for one upload side. Uses pre-built col_cache for speed."""
    db = SessionLocal()
    try:
        # Raw SQL fetch: much faster than ORM for 2500+ rows
        result = db.execute(
            text("SELECT id, data_json, amount, txn_datetime, \"references\", checksums, remaining_columns "
                 "FROM raw_transaction_data WHERE upload_id = :uid AND remarks IN (NULL, 'new') ORDER BY row_num"),
            {"uid": upload_id}
        )
        raw_rows = result.fetchall()
        total_row_count = len(raw_rows)
        updated_count = 0
        col_names = list(col_cache.keys())

        amount_col = col_info["key_amount"]
        date_col = col_info["key_date"]
        ref_cols = col_info["ref_cols"]
        remaining_cols = col_info["remaining_cols"]

        # Get date format from the key date column's cache entry
        date_format = None
        if date_col and date_col in col_cache:
            date_format = col_cache[date_col].get("data_transform")

        # Pre-filter: only columns needing conversion, or date-family columns (serial to date always needed)
        convert_cols = {k: v for k, v in col_cache.items()
                        if v["needs_conversion"] or _is_date_family(v["datatype_name"])}

        # Track which rows need updates + new values (batch update)
        updates = []
        for row_id, data_json_raw, old_amount, old_txn_dt, old_refs, old_cs, old_rc in raw_rows:
            try:
                if isinstance(data_json_raw, str):
                    dj = _json_loads(data_json_raw)
                elif isinstance(data_json_raw, dict):
                    dj = dict(data_json_raw)
                else:
                    continue

                row_updated = False

                # Apply conversions (only for columns that need it)
                if convert_cols:
                    for col_name, cfg in convert_cols.items():
                        old_val = dj.get(col_name)
                        new_val = _convert_value(old_val, cfg["datatype_name"], cfg["data_transform"])
                        if new_val != old_val:
                            dj[col_name] = new_val
                            row_updated = True

                # Remaining columns
                new_rc = old_rc
                if remaining_cols:
                    rem = {}
                    for rc in remaining_cols:
                        rv = dj.get(rc)
                        if rv is not None and str(rv).strip() not in ("", "NULL", "None"):
                            rem[rc] = str(rv) if rv is not None else ""
                    if rem:
                        new_rc = _json_dumps(rem)
                        if new_rc != old_rc:
                            row_updated = True

                # Populate typed columns
                if amount_col:
                    av = dj.get(amount_col)
                    if av is not None and str(av).strip() not in ("", "NULL", "None"):
                        try:
                            s = str(av).strip()
                            for prefix, replacement in _CURRENCY_REMOVAL:
                                s = s.replace(prefix, replacement)
                            parsed_amt = float(s.replace(",", ""))
                            if old_amount is None or abs(float(old_amount) - parsed_amt) > 0.0001:
                                old_amount = parsed_amt
                                row_updated = True
                        except (ValueError, TypeError):
                            pass

                if date_col:
                    dv = dj.get(date_col)
                    if dv is not None and str(dv).strip() not in ("", "NULL", "None"):
                        parsed_dt = _parse_datetime(str(dv).strip(), date_format)
                        if parsed_dt is not None:
                            if old_txn_dt != parsed_dt:
                                old_txn_dt = parsed_dt
                                row_updated = True
                        elif old_txn_dt is not None:
                            old_txn_dt = str(dv).strip()
                            row_updated = True

                if ref_cols:
                    ref_dict = {}
                    for rc in ref_cols:
                        rv = dj.get(rc, "")
                        if rv and str(rv).strip() not in ("", "NULL", "None"):
                            ref_dict[rc] = str(rv).strip()
                    if ref_dict:
                        new_refs = _json_dumps(ref_dict)
                        if old_refs != new_refs:
                            old_refs = new_refs
                            row_updated = True

                # Checksum
                row_cs = hashlib.sha256(_json_dumps(dj).encode()).hexdigest()[:32]
                if old_cs != row_cs:
                    row_updated = True

                if row_updated:
                    new_json = _json_dumps(dj)
                    new_amount = float(old_amount) if old_amount is not None else None
                    new_txn_dt = old_txn_dt if old_txn_dt is not None else None
                    new_refs = old_refs if old_refs is not None else None
                    new_cs = row_cs
                    new_rc_val = new_rc if row_updated else old_rc
                    updates.append((new_json, new_amount, new_txn_dt, new_refs, new_cs, new_rc_val, str(row_id)))
            except Exception:
                continue

        # Bulk UPDATE via execute_batch for speed
        if updates:
            raw_conn = db.connection().connection
            cur = raw_conn.cursor()
            
            # Batch UPDATE in groups of 5000
            for i in range(0, len(updates), 5000):
                chunk = updates[i:i+5000]
                queries = []
                params = []
                for new_json, new_amount, new_txn_dt, new_refs, new_cs, new_rc_val, row_id in chunk:
                    queries.append("""
                        UPDATE raw_transaction_data SET
                            data_json = %s,
                            amount = %s,
                            txn_datetime = %s,
                            "references" = %s,
                            checksums = %s,
                            remaining_columns = %s
                        WHERE id = %s
                    """)
                    params.append((new_json, new_amount, new_txn_dt, new_refs, new_cs, new_rc_val, row_id))
                
                from psycopg2.extras import execute_batch
                execute_batch(cur, queries[0], params, page_size=len(chunk))
            
            raw_conn.commit()
            cur.close()
            updated_count = len(updates)

        return {"rows_converted": updated_count, "converted_columns": col_names, "total_row_count": total_row_count}

    finally:
        db.close()


# ── SP payload building (factor out duplicate code) ──

def _build_sp_detail(attrs):
    """Build attribute_details list for SP payload."""
    detail = []
    for attr in attrs:
        if not isinstance(attr, dict):
            continue
        dt_uuid = _validate_uuid(attr.get("datatype") or attr.get("dataType"))
        at_uuid = _validate_uuid(attr.get("attribute_type") or attr.get("attributeType"))
        action_key_val = attr.get("action_key", attr.get("actionKey", False))
        sp_datatype = at_uuid if at_uuid else dt_uuid
        detail.append({
            "column_name": attr.get("column_name"),
            "datatype": sp_datatype,
            "attribute_type": at_uuid,
            "standard_name": _validate_uuid(attr.get("standard_name") or attr.get("systemStandardNameId") or attr.get("system_standard_name_id")),
            "action_key": action_key_val,
            "date_format": attr.get("date_format") or attr.get("data_format"),
            "action_ignore": attr.get("action_ignore", attr.get("actionIgnore", False)),
            "display_order": attr.get("display_order", attr.get("displayOrder", 0)),
            "show_in_grid": attr.get("show_in_grid", attr.get("showInGrid", False)),
            "supplementary": attr.get("supplementary", False),
            "data_transformation_upper": attr.get("data_transformation_upper", attr.get("dataTransformationUpper", False)),
            "data_transformation_proper": attr.get("dataTransformationProper", False),
            "data_trasformation_mask": attr.get("data_trasformation_mask", attr.get("dataTransformationMask", False)),
        })
    return detail


# ── Column mapping builders ──

def _build_column_mapping_and_attrs(columns):
    """
    Build column_mapping and attributedetails from column configs.
    Uses pre-built col_cache internally.
    """
    key_date = ""
    key_amount = ""
    key_ref = []
    remaining = []
    attrs = []

    for col in columns:
        if not isinstance(col, dict):
            continue
        col_name = col.get("column_name") or col.get("sourceColumn") or col.get("destinationColumn") or ""
        attr_type = (col.get("attribute_type") or col.get("attributeType") or "").lower()
        datatype = (col.get("datatype") or col.get("dataType") or "").lower()
        attr_type_uuid = col.get("attribute_type") or col.get("attributeType") or ""
        datatype_uuid = col.get("datatype") or col.get("dataType") or ""
        action_key = col.get("action_key", col.get("actionKey", False))

        effective_type = ""
        if datatype_uuid and attr_type_uuid:
            try:
                if str(uuid_mod.UUID(str(datatype_uuid))) != str(uuid_mod.UUID(str(attr_type_uuid))):
                    effective_type = _datatype_name_cached(datatype_uuid) or datatype
                else:
                    effective_type = _datatype_name_cached(attr_type_uuid) or attr_type
            except (ValueError, AttributeError):
                effective_type = datatype or attr_type
        elif datatype:
            effective_type = datatype
        else:
            effective_type = attr_type

        attrs.append(col)

        if action_key:
            if _is_date_family(effective_type) or (action_key and col_name.lower() in _DATE_COL_EXACT):
                if not key_date:
                    key_date = col_name
            elif effective_type.lower() in _NUMERIC_TYPES or (action_key and col_name.lower() in _AMOUNT_COL_EXACT):
                if not key_amount:
                    key_amount = col_name
            else:
                if col_name and col_name not in key_ref:
                    key_ref.append(col_name)
        else:
            if col_name and col_name not in remaining:
                remaining.append(col_name)

    return {
        "KeyDate": key_date,
        "KeyAmount": key_amount,
        "KeyRef": key_ref,
        "Remaining": remaining,
    }, attrs


# ── DB-backed column mapping builders ──

def _get_attr_cols_from_db(upload_id, db):
    """
    Fetch columns from document_attributes where document_id = upload_id.
    Returns (list_of_rows, document_id).
    """
    upload_rec = db.query(UploadedFileDetails).filter(UploadedFileDetails.id == upload_id).first()
    if not upload_rec:
        return [], None

    document_id = upload_rec.document_id
    if not document_id:
        return [], None

    result = db.execute(text("""
        SELECT id, column_name, data_type, action_key, display_order
        FROM document_attributes
        WHERE document_id = :did
        ORDER BY display_order
    """), {"did": document_id})

    rows = []
    for r in result:
        rows.append({
            "column_name": r.column_name,
            "datatype": str(r.data_type) if r.data_type else "",
            "action_key": bool(r.action_key),
            "display_order": r.display_order or 0,
            "id": str(r.id) if r.id else "",
            "attribute_type": str(r.data_type) if r.data_type else "",
        })

    return rows, document_id


def _detected_dtype_names(upload_id, db):
    """{column_name: datatype name} from this upload's detected_columns (e.g. "text", "numeric", "date").

    Used only for document_attributes rows whose data_type is NULL (documents first set up
    with auto-detected columns). Without it, existing_upload=Y guessed types from column names
    and built different references / checksums than the first upload, so re-uploaded rows
    were not caught as duplicate_from_db.
    """
    rec = db.query(UploadedFileDetails).filter(UploadedFileDetails.id == upload_id).first()
    dc = rec.detected_columns if rec else None
    if isinstance(dc, str):
        try:
            dc = json.loads(dc)
        except (ValueError, TypeError):
            dc = None
    out = {}
    if isinstance(dc, list):
        for c in dc:
            if isinstance(c, dict) and c.get("column_name") and c.get("datatype"):
                out[str(c["column_name"]).strip()] = _dtype_name(c["datatype"])
    return out


def _build_col_cache_from_db(attr_rows, document_id, db, fallback_dtypes=None):
    """
    Build col_cache and col_info from document_attributes rows (DB-backed).
    Same output structure as _build_col_cache() but reads from DB instead of JSON configs.
    """
    if not attr_rows or not document_id:
        return {}, {"key_date": None, "key_amount": None, "ref_cols": [], "remaining_cols": []}

    col_cache = {}
    key_date = None
    key_amount = None
    ref_cols = []
    remaining_cols = []

    for row in attr_rows:
        col_name = row.get("column_name") or ""
        if not col_name:
            continue

        datatype_uuid = row.get("datatype") or ""
        action_key = bool(row.get("action_key", False))
        datatype_name = _datatype_name_cached(datatype_uuid) if datatype_uuid else (fallback_dtypes or {}).get(col_name, "")
        # Auto-detected type (no stored data_type): convert like the first upload did, where
        # _build_col_cache() had no attribute_type and so converted every detected column.
        from_detected = not datatype_uuid and bool(datatype_name)

        col_cache[col_name] = {
            "datatype_name": datatype_name,
            "data_transform": None,
            "needs_conversion": from_detected,
            "action_key": action_key,
        }

        if action_key:
            eff_dtype = (datatype_name or "").lower()
            if _is_date_family(eff_dtype):
                if not key_date:
                    key_date = col_name
            elif eff_dtype in _NUMERIC_TYPES:
                if not key_amount:
                    key_amount = col_name
            elif eff_dtype in _REF_TYPES or eff_dtype in ("text", "varchar", "string", "char"):
                cn_lower = col_name.lower()
                if any(w in cn_lower for w in _AMOUNT_WORDS) and not key_amount:
                    key_amount = col_name
                elif any(w in cn_lower for w in _DATE_COL_WORDS) and not key_date:
                    key_date = col_name
                elif col_name not in ref_cols:
                    ref_cols.append(col_name)
            else:
                cn_lower = col_name.lower()
                if any(w in cn_lower for w in _AMOUNT_WORDS):
                    if not key_amount:
                        key_amount = col_name
                elif any(w in cn_lower for w in _DATE_COL_WORDS):
                    if not key_date:
                        key_date = col_name
                elif any(w in cn_lower for w in _REF_WORDS):
                    if col_name not in ref_cols:
                        ref_cols.append(col_name)
        else:
            if col_name not in remaining_cols:
                remaining_cols.append(col_name)

    return col_cache, {
        "key_date": key_date,
        "key_amount": key_amount,
        "ref_cols": ref_cols,
        "remaining_cols": remaining_cols,
    }


def _build_column_mapping_and_attrs_from_db(attr_rows, document_id, db, fallback_dtypes=None):
    """
    Build column_mapping and attributedetails from document_attributes DB rows.
    Same return structure as _build_column_mapping_and_attrs().
    """
    if not attr_rows or not document_id:
        return {"KeyDate": "", "KeyAmount": "", "KeyRef": [], "Remaining": []}, []

    key_date = ""
    key_amount = ""
    key_ref = []
    remaining = []
    attrs = []

    for row in attr_rows:
        col_name = row.get("column_name") or ""
        if not col_name:
            continue

        datatype_uuid = row.get("datatype") or ""
        action_key = bool(row.get("action_key", False))
        datatype_name = _datatype_name_cached(datatype_uuid) if datatype_uuid else (fallback_dtypes or {}).get(col_name, "")

        attrs.append(row)

        if action_key:
            eff_dtype = (datatype_name or "").lower()
            if _is_date_family(eff_dtype) or col_name.lower() in _DATE_COL_EXACT:
                if not key_date:
                    key_date = col_name
            elif eff_dtype in _NUMERIC_TYPES or col_name.lower() in _AMOUNT_COL_EXACT:
                if not key_amount:
                    key_amount = col_name
            else:
                if col_name and col_name not in key_ref:
                    key_ref.append(col_name)
        else:
            if col_name and col_name not in remaining:
                remaining.append(col_name)

    return {
        "KeyDate": key_date,
        "KeyAmount": key_amount,
        "KeyRef": key_ref,
        "Remaining": remaining,
    }, attrs


def _first_date_format(columns):
    for col in columns:
        if isinstance(col, dict):
            fmt = col.get("date_format") or col.get("data_format")
            if fmt:
                return fmt
    return None


def _validate_uuid(val):
    if not val or val in ("", "null"):
        return None
    try:
        return str(uuid_mod.UUID(str(val)))
    except (ValueError, AttributeError):
        return None


def _pair_columns(src_cols, dst_cols):
    """Pair source and dest columns by index, merge into single array for SP."""
    paired = []
    for i in range(max(len(src_cols), len(dst_cols))):
        sc = src_cols[i] if i < len(src_cols) else {}
        dc = dst_cols[i] if i < len(dst_cols) else {}
        src_name = sc.get("column_name") or ""
        dst_name = (dc.get("destinationColumn") or dc.get("column_name") or "")
        merged = {}
        for k in set(list(sc.keys()) + list(dc.keys())):
            merged[k] = sc.get(k) if sc.get(k) is not None and sc.get(k) != "" else dc.get(k, "")
        sp_col = {
            "sourceColumn": src_name,
            "destinationColumn": dst_name,
            "systemStandardNameId": _validate_uuid(merged.get("systemStandardNameId") or merged.get("standard_name")),
            "dataType": _validate_uuid(merged.get("dataType") or merged.get("datatype")),
            "dateFormatId": _validate_uuid(merged.get("dateFormatId") or merged.get("date_format_id")),
            "displayOrder": merged.get("displayOrder", 0) or merged.get("display_order", 0),
            "showInGrid": merged.get("showInGrid", False) if "showInGrid" in merged else merged.get("show_in_grid", False),
            "supplementary": merged.get("supplementary", False),
            "actionKey": merged.get("actionKey", False) if "actionKey" in merged else merged.get("action_key", False),
            "actionIgnore": merged.get("actionIgnore", False) if "actionIgnore" in merged else merged.get("action_ignore", False),
            "mainDocumentId": _validate_uuid(merged.get("mainDocumentId") or merged.get("main_document_id")),
            "dataTransformationUpper": merged.get("dataTransformationUpper", False) if "dataTransformationUpper" in merged else merged.get("data_transformation_upper", False),
            "dataTransformationProper": merged.get("dataTransformationProper", False) if "dataTransformationProper" in merged else merged.get("data_transformation_proper", False),
            "dataTransformationMask": merged.get("dataTransformationMask", False) if "dataTransformationMask" in merged else merged.get("data_transformation_mask", False),
        }
        paired.append(sp_col)
    return paired


# ── Main endpoint ──

def _fetch_header_rows(db, upload_rec):
    """Fetch header_row for an upload's document."""
    hdr = None
    if upload_rec.document_id:
        doc = db.query(DocumentMaster).filter(DocumentMaster.id == upload_rec.document_id).first()
        if doc:
            hdr = doc.header_row
    return hdr


def convert_computed_column_data(
    source_upload_id: str = Form(...),
    dest_upload_ids: str = Form(...),
    recon_type_id: str = Form(...),
    source_columns: str = Form(None),
    dest_columns: str = Form(None),
    columns: str = Form(None),
    nrows: int = Form(5),
    user_id: str = Form(None),
    existing_upload: str = "N",
):
    """
    Step 4: ConvertComputedColumnData — Python-level datatype conversion + SP call.
    Supports multiple destinations: one SP call per source<->dest pair.
    """
    logger = logging.getLogger(__name__)

    # ── Validate existing_upload ──
    if str(existing_upload).upper() not in ("Y", "N"):
        return {"status_code": 400, "error": "existing_upload must be Y or N"}
    existing_upload = str(existing_upload).upper()

    # ── Parse inputs ──
    try:
        dest_ids = json.loads(dest_upload_ids) if isinstance(dest_upload_ids, str) and dest_upload_ids.strip() else []
        if not isinstance(dest_ids, list):
            dest_ids = [dest_ids]
    except json.JSONDecodeError:
        dest_ids = [d.strip() for d in dest_upload_ids.split(",") if d.strip()]

    try:
        src_column_configs = json.loads(source_columns) if isinstance(source_columns, str) else source_columns
    except json.JSONDecodeError:
        return {"status_code": 400, "error": "Invalid JSON format for source_columns parameter"}

    try:
        dst_column_configs = json.loads(dest_columns) if isinstance(dest_columns, str) else dest_columns
    except json.JSONDecodeError:
        return {"status_code": 400, "error": "Invalid JSON format for dest_columns parameter"}

    if not isinstance(src_column_configs, list):
        return {"status_code": 400, "error": "source_columns parameter must be a JSON array"}
    if not isinstance(dst_column_configs, list):
        return {"status_code": 400, "error": "dest_columns parameter must be a JSON array"}

    try:
        uuid_mod.UUID(recon_type_id)
    except (ValueError, AttributeError):
        return {"status_code": 400, "error": "Invalid recon_type_id format"}

    # ── Existing document, step 3 skipped: apply document_master header / footer ──
    from helpers.upload import apply_document_settings_if_step3_skipped
    for uid in [source_upload_id] + [str(d) for d in dest_ids]:
        try:
            apply_document_settings_if_step3_skipped(uid)
        except Exception:
            logger.warning(f"[convert_computed_column_data] step-3 fallback failed for {uid}", exc_info=True)

    # ── DB lookups + conversions ──
    db = SessionLocal()
    try:
        src_rec = db.query(UploadedFileDetails).filter(UploadedFileDetails.id == source_upload_id).first()
        if not src_rec:
            return {"status_code": 404, "error": f"Source upload not found: {source_upload_id}"}

        src_hdr = _fetch_header_rows(db, src_rec)

        if not dest_ids:
            dst_recs = []
            dst_hdrs = {}
        else:
            dst_recs = db.query(UploadedFileDetails).filter(UploadedFileDetails.id.in_(dest_ids)).all()
            missing = [str(d) for d in dest_ids if str(d) not in {str(r.id) for r in dst_recs}]
            if missing:
                return {"status_code": 404, "error": f"Dest upload not found: {', '.join(missing)}"}
            dst_hdrs = {str(r.id): _fetch_header_rows(db, r) for r in dst_recs}

        # ── Source-side conversion (pre-build col_cache once) ──
        if existing_upload == "Y":
            src_attr_rows, src_doc_id = _get_attr_cols_from_db(source_upload_id, db)
            src_fallback = _detected_dtype_names(source_upload_id, db)
            src_col_cache, src_col_info = _build_col_cache_from_db(src_attr_rows, src_doc_id, db, src_fallback)
            src_configs = []
        else:
            src_configs = src_column_configs if src_column_configs else []
            if not src_configs:
                src_rec = db.query(UploadedFileDetails).filter(UploadedFileDetails.id == source_upload_id).first()
                if src_rec and src_rec.detected_columns:
                    import json as _j
                    try:
                        dc = _j.loads(src_rec.detected_columns) if isinstance(src_rec.detected_columns, str) else src_rec.detected_columns
                        if isinstance(dc, list):
                            src_configs = [{"column_name": c.get("column_name", ""), "datatype": c.get("datatype", "text"), "action_key": bool(c.get("action_key", False))} for c in dc]
                    except Exception:
                        pass
            src_col_cache, src_col_info = _build_col_cache(src_configs)
        src_date_fmt = _first_date_format(src_configs)
        src_conversion = _convert_side_data(source_upload_id, src_col_cache, src_col_info, nrows)
        if existing_upload == "Y":
            src_column_mapping, src_attrs = _build_column_mapping_and_attrs_from_db(src_attr_rows, src_doc_id, db, src_fallback)
        else:
            src_column_mapping, src_attrs = _build_column_mapping_and_attrs(src_configs)

        # ── Dest-side conversion (pre-build col_cache per dest) ──
        dest_results = {}
        for dk in dest_ids:
            dk_str = str(dk)
            if existing_upload == "Y":
                dk_attr_rows, dk_doc_id = _get_attr_cols_from_db(dk, db)
                dk_fallback = _detected_dtype_names(dk, db)
                d_cache, d_info = _build_col_cache_from_db(dk_attr_rows, dk_doc_id, db, dk_fallback)
                cols_for_samples = dst_column_configs  # keep for _get_column_samples
            else:
                cols_for_samples = dst_column_configs if dst_column_configs else []
                if not cols_for_samples:
                    dk_rec = db.query(UploadedFileDetails).filter(UploadedFileDetails.id == dk).first()
                    if dk_rec and dk_rec.detected_columns:
                        import json as _j2
                        try:
                            dc2 = _j2.loads(dk_rec.detected_columns) if isinstance(dk_rec.detected_columns, str) else dk_rec.detected_columns
                            if isinstance(dc2, list):
                                cols_for_samples = [{"column_name": c.get("column_name", ""), "datatype": c.get("datatype", "text"), "action_key": bool(c.get("action_key", False))} for c in dc2]
                        except Exception:
                            pass
                d_cache, d_info = _build_col_cache(cols_for_samples)
            conversion = _convert_side_data(dk, d_cache, d_info, nrows)
            if existing_upload == "Y":
                mapping, attrs = _build_column_mapping_and_attrs_from_db(dk_attr_rows, dk_doc_id, db, dk_fallback)
            else:
                mapping, attrs = _build_column_mapping_and_attrs(cols_for_samples)
            dest_results[dk_str] = {
                "cols": cols_for_samples,
                "date_format": _first_date_format(cols_for_samples),
                "header_row": dst_hdrs.get(dk_str),
                "conversion": conversion,
                "column_mapping": mapping,
                "attrs": attrs,
            }

        # ── SP call(s) — skip if existing_upload=Y ──
        if existing_upload == "N":
            def _make_payload(src_uuid, dst_uuid, src_detail, src_mapping, src_fmt, dst_detail, dst_mapping, dst_fmt, src_hdr_val, dst_hdr_val, rt_id, uid):
                return {
                    "source_upload_id": src_uuid,
                    "dest_upload_id": dst_uuid,
                    "mapping_data": {
                        "source": {
                            "side": "source",
                            "column_mapping": {
                                "KeyDate": src_mapping["KeyDate"] or dst_mapping["KeyDate"] or "",
                                "KeyAmount": src_mapping["KeyAmount"] or dst_mapping["KeyAmount"] or "",
                                "KeyRef": src_mapping["KeyRef"] + [r for r in dst_mapping["KeyRef"] if r not in src_mapping["KeyRef"]],
                            },
                            "attribute_details": src_detail,
                            "source_date_format": src_fmt,
                        },
                        "destination": {
                            "side": "destination",
                            "column_mapping": {
                                "KeyDate": dst_mapping["KeyDate"] or "",
                                "KeyAmount": dst_mapping["KeyAmount"] or "",
                                "KeyRef": dst_mapping["KeyRef"],
                            },
                            "attribute_details": dst_detail,
                            "dest_date_format": dst_fmt,
                        }
                    },
                    "source_date_format": src_fmt,
                    "dest_date_format": dst_fmt,
                    "source_header_row_num": src_hdr_val,
                    "dest_header_row_num": dst_hdr_val,
                    "recon_type_id": rt_id,
                    "user_id": uid,
                }

            conn = engine.raw_connection()
            try:
                if dest_results:
                    # Shared detail builders (same column configs for all dests)
                    src_detail = _build_sp_detail(src_attrs)
                    for dk_str, info in dest_results.items():
                        dst_detail = _build_sp_detail(info["attrs"])
                        payload = _make_payload(
                            str(source_upload_id), dk_str, src_detail, src_column_mapping,
                            src_date_fmt, dst_detail, info["column_mapping"], info["date_format"],
                            src_hdr, info["header_row"], recon_type_id, user_id,
                        )
                        usp_upload_column_mapping_upsert(conn, payload)
                        print(f"[datatype] SP called: src={source_upload_id}, dst={dk_str}, KeyDate={src_column_mapping['KeyDate']}, KeyAmount={src_column_mapping['KeyAmount']}, KeyRef={src_column_mapping['KeyRef']}", flush=True)
                else:
                    # Source-only: duplicate src_detail since we need it in mapping_data
                    src_detail = _build_sp_detail(src_attrs)
                    payload = _make_payload(
                        str(source_upload_id), str(source_upload_id), src_detail,
                        src_column_mapping, src_date_fmt,
                        [], {"KeyDate": "", "KeyAmount": "", "KeyRef": [], "Remaining": []},
                        None, src_hdr, None, recon_type_id, user_id,
                    )
                    # Fix: remove destination section for source-only
                    payload["mapping_data"].pop("destination", None)
                    usp_upload_column_mapping_upsert(conn, payload)
                    print(f"[datatype] SP called (src-only): src={source_upload_id}, KeyDate={src_column_mapping['KeyDate']}, KeyAmount={src_column_mapping['KeyAmount']}, KeyRef={src_column_mapping['KeyRef']}", flush=True)

                conn.commit()
            except Exception as e:
                conn.rollback()
                raise e
            finally:
                conn.close()

        # ── Samples ──
        if existing_upload == "Y" and src_attr_rows:
            src_col_names = src_attr_rows
        else:
            src_col_names = src_column_configs or []
        src_samples = _get_column_samples(source_upload_id, src_col_names, nrows)

        dest_responses = {}
        for dk_str, info in dest_results.items():
            if existing_upload == "Y" and info["attrs"]:
                dest_col_names = info["attrs"]
            else:
                dest_col_names = info["cols"]
            samples = _get_column_samples(dk_str, dest_col_names, nrows)
            dest_responses[dk_str] = {
                "upload_id": dk_str,
                "side": "dest",
                "total_rows": info["conversion"]["total_row_count"],
                "rows_converted": info["conversion"]["rows_converted"],
                "column_mapping": info["column_mapping"],
                "attributedetails": info["attrs"],
                "samples": {"top": samples["top"], "bottom": samples["bottom"]},
            }

        return {
            "source": {
                "upload_id": str(source_upload_id),
                "side": "source",
                "total_rows": src_conversion["total_row_count"],
                "rows_converted": src_conversion["rows_converted"],
                "column_mapping": src_column_mapping,
                "attributedetails": src_attrs,
                "samples": {"top": src_samples["top"], "bottom": src_samples["bottom"]},
            },
            "dest": dest_responses,
        }

    except Exception as e:
        logger.error(f"[convert_computed_column_data] ERROR: {e}", exc_info=True)
        return {"status_code": 500, "error": str(e)}
    finally:
        db.close()


def _get_column_samples(upload_id, column_configs, nrows):
    """Read top and bottom nrows sample values from raw_transaction_data (data rows only)."""
    db = SessionLocal()
    try:
        # Single SQL query with window function to get top + bottom rows
        # Exclude header/metadata/footer rows — only convertable data rows
        result = db.execute(text("""
            SELECT data_json, row_num, rn_asc FROM (
                SELECT data_json, row_num,
                       ROW_NUMBER() OVER (ORDER BY row_num) as rn_asc,
                       ROW_NUMBER() OVER (ORDER BY row_num DESC) as rn_desc
                FROM raw_transaction_data
                WHERE upload_id = :uid AND remarks IN (NULL, 'new')
            ) sub
            WHERE rn_asc <= :nrows OR rn_desc <= :nrows
            ORDER BY row_num
        """), {"uid": upload_id, "nrows": nrows})
        sample_rows = result.fetchall()

        top_samples = {}
        bottom_samples = {}

        if not sample_rows:
            return {"top": top_samples, "bottom": bottom_samples}

        # When column_configs are DB attr rows (existing_upload=Y), the column names
        # in document_attributes may not match data_json keys (data hasn't been re-keyed yet).
        # Read actual keys from the first data row.
        first_dj = sample_rows[0][0]
        if isinstance(first_dj, str):
            first_dj = json.loads(first_dj)
        actual_keys = list(first_dj.keys()) if isinstance(first_dj, dict) else []

        for col_config in column_configs:
            if isinstance(col_config, dict):
                col_name = col_config.get("column_name") or col_config.get("destinationColumn", "") or col_config.get("sourceColumn", "")
            else:
                col_name = str(col_config) if col_config else ""
            if not col_name:
                continue
            # If column name not in actual data keys, skip (mismatch from re-keyed DB names)
            if actual_keys and col_name not in actual_keys:
                continue

            top_vals = []
            bottom_vals = []
            for data_json_raw, row_num, rn_asc in sample_rows:
                if isinstance(data_json_raw, str):
                    dj = json.loads(data_json_raw)
                elif isinstance(data_json_raw, dict):
                    dj = data_json_raw
                else:
                    continue
                val = dj.get(col_name)
                if val is not None and val != "":
                    if rn_asc <= nrows:
                        top_vals.append(val)
                    else:
                        bottom_vals.append(val)
                top_samples[col_name] = top_vals
                bottom_samples[col_name] = bottom_vals

        return {"top": top_samples, "bottom": bottom_samples}
    finally:
        db.close()
