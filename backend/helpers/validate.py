"""
Step 5: ValidateData
- Python does ALL validation: invalids (null action_key, invalid date/amount), checksum-based dups
- Sends remarks to SP for bulk update + auto-commit if all valid
"""

import io
import json
import logging
import os
import re
import time
import uuid as uuid_mod
from datetime import datetime
from typing import Optional

import openpyxl
from fastapi import Form
from fastapi.responses import JSONResponse
from sqlalchemy import func, text, or_, cast as sql_cast, Numeric as sql_Numeric

from database import engine, UploadedFileDetails, RawTransactionData, DocumentMaster, SessionLocal


# ── Helper predicates ──────────────────────────────────────────────────────────

DATE_LIKE_RE = re.compile(
    r'^(\d{4}[-/]\d{2}[-/]\d{2}|\d{2}[-/]\d{2}[-/]\d{4}|\d{2}[-/]\w{3}[-/]\d{4}'
    r'|\w{3}[-/]\d{2}[-/]\d{4}|\d{2}:\d{2}|\d{4}.*T\d{2}:\d{2})'
)
VALID_DATE_RE = re.compile(
    r'^\d{4}-\d{2}-\d{2} \d{2}:\d{2}(:\d{2})?$'
    r'|^\d{2}[-/]\d{2}[-/]\d{4} \d{2}:\d{2}(:\d{2})?$'
    r'|^\d{4}-\d{2}-\d{2}$'
    r'|^\d{2}[-/]\d{2}[-/]\d{4}$'
)
NUMERIC_RE = re.compile(r'^[+-]?(\d+\.?\d*|\.\d+)$')
DATE_COLS = ("date", "txn_date", "transaction_date", "posted_date")
AMOUNT_WORDS = ("amount", "amt", "balance", "debit", "credit", "value", "sum", "total")


def _is_excel_serial(s):
    """Check if s looks like an Excel date serial number (e.g. 46254, 46254.5)."""
    if not s or s.lower() in ("true", "false", "null", "none", "n/a", "na"):
        return False
    try:
        val = float(s)
        # Excel dates are roughly 40000-50000 (years 1909-2037) or 0-40000 for dates before 1900
        # But we only accept reasonable ranges: 1970-2099 -> ~25569-55614
        return 25000 <= val <= 60000
    except (ValueError, TypeError):
        return False


def _is_date_like(s):
    if not s or s.lower() in ("true", "false", "null", "none", "n/a", "na"):
        return False
    # Excel serial numbers are valid date representations in Excel files
    if _is_excel_serial(s):
        return True
    return bool(DATE_LIKE_RE.match(s))


_DATE_PART_FORMATS = ("%Y-%m-%d", "%d-%m-%Y", "%d/%m/%Y", "%m-%d-%Y", "%m/%d/%Y")
_TIME_PART_RE = re.compile(r'^([01]\d|2[0-3]):[0-5]\d(:[0-5]\d)?$')


def _is_real_calendar_date(s):
    """Shape already matched VALID_DATE_RE — check it is an actual date/time.
    nn/nn/yyyy is accepted as either dd/mm or mm/dd (file convention unknown here),
    so only values impossible under both (e.g. 32/13/2026, 31/02/2026) are rejected."""
    date_part, _, time_part = s.strip().partition(" ")
    if time_part and not _TIME_PART_RE.match(time_part):
        return False
    for fmt in _DATE_PART_FORMATS:
        try:
            datetime.strptime(date_part, fmt)
            return True
        except ValueError:
            continue
    return False


def _is_valid_date_string(s):
    if VALID_DATE_RE.match(s):
        return _is_real_calendar_date(s)
    try:
        datetime.fromisoformat(s.replace("Z", "+00:00"))
        return True
    except (ValueError, TypeError):
        return False


def _is_numeric_string(s):
    cleaned = re.sub(r'[$\u20ac\u00a3\u00a5RsRs.\sINR,]', '', s).strip()
    if not cleaned:
        return False
    return bool(NUMERIC_RE.match(cleaned))


# ── UUID → datatype name cache ──────────────────────────────────────────────────

_datatype_cache = None


def _get_datatype_cache(db):
    global _datatype_cache
    if _datatype_cache is None:
        try:
            rows = db.query(UploadedFileDetails.id, UploadedFileDetails.detected_columns).all()
            cache = {}
            uuids = set()
            for _, cols_raw in rows:
                if isinstance(cols_raw, str):
                    cols = json.loads(cols_raw)
                elif isinstance(cols_raw, list):
                    cols = cols_raw
                else:
                    continue
                for c in cols:
                    if isinstance(c, dict):
                        for key in ("datatype", "attribute_type", "attributeType"):
                            val = c.get(key)
                            if val:
                                if isinstance(val, str) and len(val) == 36 and val.count('-') == 4:
                                    uuids.add(str(val))
            # Batch lookup: single query for all UUIDs
            if uuids:
                raw = db.connection().execute(
                    sqlalchemy.text("SELECT id, description FROM parameter_master WHERE id = ANY(%s::uuid[])"),
                    {"uid": list(uuids)}
                )
                for uid, desc in raw.fetchall():
                    cache[str(uid)] = desc.lower()
            _datatype_cache = cache
        except Exception:
            _datatype_cache = {}
    return _datatype_cache


import sqlalchemy


def _resolve_datatype_name(db, uuid_str):
    if not uuid_str or len(uuid_str) != 36 or uuid_str.count('-') != 4:
        return (uuid_str or "").lower()
    cache = _get_datatype_cache(db)
    return cache.get(str(uuid_str), (uuid_str or "").lower())


def _col_is_date(c, db=None):
    dt_raw = (c.get("datatype") or "")
    at_raw = (c.get("attribute_type") or c.get("attributeType") or "")
    if db:
        dt = _resolve_datatype_name(db, dt_raw).lower()
        at = _resolve_datatype_name(db, at_raw).lower()
    else:
        dt = dt_raw.lower()
        at = at_raw.lower()
    return dt in ("date", "datetime", "timestamp", "excel_corruption_fix", "excel_serial", "combination_rule") or at in ("date", "datetime", "timestamp")


def _col_is_numeric(c, db=None):
    dt_raw = (c.get("datatype") or "")
    at_raw = (c.get("attribute_type") or c.get("attributeType") or "")
    if db:
        dt = _resolve_datatype_name(db, dt_raw).lower()
        at = _resolve_datatype_name(db, at_raw).lower()
    else:
        dt = dt_raw.lower()
        at = at_raw.lower()
    return dt in ("numeric", "currency", "money", "number", "float", "decimal") or at in ("numeric", "currency", "money", "number", "float", "decimal")


def _is_date_col_name(cn):
    cl = cn.lower()
    return cl in DATE_COLS or cl.endswith("_date") or cl.startswith("date_")


def _is_amount_col_name(cn):
    cl = cn.lower()
    return any(w in cl for w in AMOUNT_WORDS)


def _parse_data_json(raw):
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str):
        try:
            return json.loads(raw)
        except (json.JSONDecodeError, TypeError):
            return {}
    return {}


# Remarks written by validation (Python here, commit-data, and the upload / auto-commit SPs).
# Re-validation recomputes them, so they are reset to 'new' first. Structural remarks
# (metadata / header / header_row / footer_row) and anything else are never touched.
VALIDATION_REMARKS = (
    "null_date", "null_amount", "wrong_date_format", "wrong_amount_format",
    "duplicate_from_file", "duplicate_from_db", "Invalid",
)
STRUCTURAL_REMARKS = ("metadata", "header", "header_row", "footer_row", "empty_row")


def _mark_remarks(db, upload_id_str, remark_map):
    """Reset previous validation remarks, then mark this run's results — one transaction.

    1. Data rows (row_num >= 1) whose remark is NULL or a VALIDATION_REMARKS value → 'new'.
       Without this a row keeps the label from the first validation forever: a corrected
       row stayed invalid and a mislabelled one could never be relabelled.
    2. SET remarks = CASE WHEN id IN (...) THEN '<type>' ... for rows that are now 'new'.
    """
    logger = logging.getLogger(__name__)
    all_ids = set()
    valid_pairs = []
    for remark, ids in remark_map.items():
        clean_ids = ids - all_ids
        if clean_ids:
            valid_pairs.append((remark, clean_ids))
        all_ids |= ids

    reset_sql = (
        "UPDATE raw_transaction_data SET remarks = 'new' "
        "WHERE upload_id = %s AND row_num >= 1 "
        "AND (remarks IS NULL OR remarks = ANY(%s))"
    )

    mark_sql, params = None, []
    if valid_pairs:
        case_parts = []
        for remark, ids in valid_pairs:
            placeholders = ",".join(["%s"] * len(ids))
            case_parts.append(f"WHEN \"id\" IN ({placeholders}) THEN %s")
            params.extend(str(i) for i in ids)
            params.append(remark)
        params.append(upload_id_str)
        # NB: "remarks IN (NULL, 'new')" never matches NULL — use IS NULL explicitly.
        mark_sql = (
            f"UPDATE raw_transaction_data SET remarks = CASE {' '.join(case_parts)} "
            f"ELSE remarks END "
            f"WHERE upload_id = %s AND (remarks IS NULL OR remarks = 'new')"
        )

    raw_conn = engine.raw_connection()
    try:
        cur = raw_conn.cursor()
        cur.execute(reset_sql, (upload_id_str, list(VALIDATION_REMARKS)))
        reset_count = cur.rowcount
        marked = 0
        if mark_sql:
            cur.execute(mark_sql, params)
            marked = cur.rowcount
        raw_conn.commit()
        cur.close()
        logger.info("[validate_data] remarks for %s: reset %s, marked %s", upload_id_str, reset_count, marked)
    except Exception as e:
        raw_conn.rollback()
        logger.error("[validate_data] _mark_remarks failed for %s: %s", upload_id_str, e, exc_info=True)
        raise
    finally:
        raw_conn.close()


def _is_blank_cell(val):
    return val is None or str(val).strip() == ""


def _mark_non_data_rows(upload_id_str, side, db):
    """Mark rows below the header that are not transactions, so they are never validated as data.

    - 'empty_row': every cell is empty (Excel keeps formatted empty rows below the data).
    - 'header'   : a repeated column-name row, i.e. every non-empty cell equals its own column
                   name (e.g. "BU": "BU"), with at least 2 such cells. Happens when the stored
                   header row is 0, so Excel row 1 is kept as data.
    Only rows with no parsed amount and no parsed date are considered, and only rows whose
    remark is empty, 'new' or a previous validation result (header / metadata / footer rows
    are already marked and are left alone). Runs in the caller's session; committed with it.
    Returns (empty_row_ids, header_ids).
    """
    rows = db.query(
        RawTransactionData.id,
        RawTransactionData.data_json,
    ).filter(
        RawTransactionData.upload_id == upload_id_str,
        RawTransactionData.side == side,
        RawTransactionData.row_num >= 1,
        RawTransactionData.amount.is_(None),
        or_(RawTransactionData.txn_datetime.is_(None), func.trim(RawTransactionData.txn_datetime) == ""),
        or_(RawTransactionData.remarks.is_(None),
            RawTransactionData.remarks == "new",
            RawTransactionData.remarks.in_(VALIDATION_REMARKS)),
    ).all()

    empty_ids, header_ids = [], []
    for rid, data_json in rows:
        dj = _parse_data_json(data_json)
        cells = {k: v for k, v in dj.items() if not str(k).startswith("_")}
        if not cells:
            continue
        filled = {k: v for k, v in cells.items() if not _is_blank_cell(v)}
        if not filled:
            empty_ids.append(rid)
        elif len(filled) >= 2 and all(str(v).strip() == str(k).strip() for k, v in filled.items()):
            header_ids.append(rid)

    for remark, ids in (("empty_row", empty_ids), ("header", header_ids)):
        if ids:
            db.execute(
                text("UPDATE raw_transaction_data SET remarks = :r WHERE id = ANY(:ids)"),
                {"r": remark, "ids": [int(i) for i in ids]},
            )
    if empty_ids or header_ids:
        logging.getLogger(__name__).info(
            "[validate_data] non-data rows for %s: empty_row=%d header=%d",
            upload_id_str, len(empty_ids), len(header_ids),
        )
    return empty_ids, header_ids


# ── Detection ─────────────────────────────────────────────────────────────────

def _detect_invalids(upload_id, side, db):
    """Detect rows with invalid data in a single SQL pass + Python eval."""
    rows = db.query(
        RawTransactionData.id,
        RawTransactionData.data_json,
        RawTransactionData.amount,
        RawTransactionData.txn_datetime,
    ).filter(
        RawTransactionData.upload_id == upload_id,
        RawTransactionData.side == side,
        RawTransactionData.row_num >= 1,
    ).all()

    null_amount_ids = set()
    null_date_ids = set()
    wrong_date_format_ids = set()
    wrong_amount_format_ids = set()

    # Action-key column name lists for null tracking (defined before config build)
    _ak_date_cols = set()
    _ak_amount_cols = set()

    # Pre-build column configs once
    upload_rec = db.query(UploadedFileDetails).filter(
        UploadedFileDetails.id == upload_id
    ).first()
    col_cfgs = {}
    if upload_rec and upload_rec.detected_columns:
        cols = upload_rec.detected_columns if isinstance(upload_rec.detected_columns, list) else []
        for c in cols:
            if isinstance(c, dict):
                cn = c.get("column_name") or c.get("sourceColumn") or c.get("destinationColumn", "")
                if cn:
                    ak = c.get("action_key", False) or c.get("actionKey", False)
                    col_cfgs[cn] = {
                        "action_key": ak,
                        "is_date": ak and _col_is_date(c, db),
                        "is_numeric": ak and _col_is_numeric(c, db),
                    }
                    if ak and _col_is_date(c, db):
                        _ak_date_cols.add(cn)
                    elif ak and _col_is_numeric(c, db):
                        _ak_amount_cols.add(cn)
    elif upload_rec and upload_rec.document_id:
        # Fallback: check document_column_mapping for column type info
        try:
            cm_rows = db.execute(
                sqlalchemy.text(
                    "SELECT mapping_data FROM document_column_mapping "
                    "WHERE source_upload_id = :uid OR dest_upload_id = :uid"
                ),
                {"uid": str(upload_id)},
            )
            for cm_row in cm_rows:
                md = cm_row[0]
                if isinstance(md, str):
                    md = json.loads(md)
                if isinstance(md, dict):
                    for side_key in ("source", "destination"):
                        src = md.get(side_key, {})
                        cm = src.get("column_mapping", {})
                        if not cm or not isinstance(cm, dict):
                            continue
                        mapping_data = src.get("mapping_data", [])
                        if isinstance(mapping_data, list):
                            for mc in mapping_data:
                                if isinstance(mc, dict):
                                    cn = mc.get("column_name", "")
                                    ak = mc.get("action_key", mc.get("actionKey", False))
                                    if cn:
                                        col_cfgs[cn] = {
                                            "action_key": ak,
                                            "is_date": ak and _col_is_date(mc, db),
                                            "is_numeric": ak and _col_is_numeric(mc, db),
                                        }
                                        if ak and _col_is_date(mc, db):
                                            _ak_date_cols.add(cn)
                                        elif ak and _col_is_numeric(mc, db):
                                            _ak_amount_cols.add(cn)
        except Exception:
            pass

    has_cfg = bool(col_cfgs)

    for row in rows:
        dj = _parse_data_json(row.data_json)
        has_action_key = False
        seen_non_null_ak = False
        seen_null_date_ak = False
        seen_null_amount_ak = False
        date_val = None
        amount_val = None
        # Step 4 already parsed the key date / amount into typed columns. When those are filled,
        # the raw cell text (e.g. an Excel serial 46024) no longer makes the row invalid.
        txn_dt_set = row.txn_datetime is not None and str(row.txn_datetime).strip() != ""
        amount_set = row.amount is not None

        if has_cfg:
            for cn, val in dj.items():
                if cn.startswith('_'):
                    continue
                if val is None or str(val).strip() in ("", "NULL", "None"):
                    if col_cfgs.get(cn, {}).get("action_key"):
                        has_action_key = True
                        # Track if this is a date/amount action_key column that's null
                        if cn in _ak_date_cols:
                            seen_null_date_ak = True
                        elif cn in _ak_amount_cols:
                            seen_null_amount_ak = True
                    continue

                sv = str(val).strip()
                has_action_key = True
                seen_non_null_ak = True

                if cn in col_cfgs:
                    cfg = col_cfgs[cn]
                    if cfg["action_key"]:
                        if cfg["is_date"] and sv:
                            if not txn_dt_set and (not _is_date_like(sv) or not _is_valid_date_string(sv)):
                                wrong_date_format_ids.add(row.id)
                        elif cfg["is_numeric"] and sv and not amount_set and not _is_numeric_string(sv):
                            wrong_amount_format_ids.add(row.id)
                    else:
                        # Non-action-key column — skip for post-loop null checks
                        pass
                else:
                    if _is_date_col_name(cn):
                        date_val = sv
                    elif _is_amount_col_name(cn):
                        amount_val = sv
        else:
            for cn, val in dj.items():
                if cn.startswith('_') or val is None or str(val).strip() in ("", "NULL", "None"):
                    continue
                has_action_key = True
                seen_non_null_ak = True
                sv = str(val).strip()
                if _is_date_col_name(cn):
                    date_val = sv
                elif _is_amount_col_name(cn):
                    amount_val = sv

        # Post-loop checks — action_key date/amount nulls
        if seen_null_date_ak and not txn_dt_set:
            null_date_ids.add(row.id)
        elif seen_null_amount_ak and not amount_set:
            null_amount_ids.add(row.id)

        # Post-loop checks for non-action-key fallback columns
        if amount_val is not None and not amount_set and not _is_numeric_string(amount_val):
            wrong_amount_format_ids.add(row.id)
        elif not amount_set and amount_val is None and not seen_null_amount_ak:
            null_amount_ids.add(row.id)

        if date_val is not None and not txn_dt_set:
            if not _is_date_like(date_val) or not _is_valid_date_string(date_val):
                wrong_date_format_ids.add(row.id)
            else:
                null_date_ids.add(row.id)
        elif not txn_dt_set and date_val is None and not seen_null_date_ak and row.id not in null_amount_ids:
            null_date_ids.add(row.id)

        # If we have action_key columns but none were set (all null) and txn_dt not set
        if has_action_key and not seen_non_null_ak and not txn_dt_set:
            if seen_null_date_ak:
                null_date_ids.add(row.id)
            else:
                wrong_date_format_ids.add(row.id)

    return {
        "null_amount": null_amount_ids,
        "null_date": null_date_ids,
        "wrong_date_format": wrong_date_format_ids,
        "wrong_amount_format": wrong_amount_format_ids,
    }


def _detect_duplicate_in_file(upload_id, side, db):
    """Detect rows within the same upload that are exact duplicates (same checksums)."""
    # ORDER BY row_num: the first occurrence in the FILE stays valid and later copies are the
    # duplicates. Without it Postgres returns rows in physical order, which changes after
    # updates — re-validation could then flag the original row instead of the copy.
    # Structural rows (title/blank rows above the header, header, footer) are not data.
    rows = db.query(
        RawTransactionData.id,
        RawTransactionData.checksums,
    ).filter(
        RawTransactionData.upload_id == upload_id,
        RawTransactionData.side == side,
        RawTransactionData.row_num >= 1,
        or_(RawTransactionData.remarks.is_(None),
            RawTransactionData.remarks.notin_(STRUCTURAL_REMARKS)),
    ).order_by(RawTransactionData.row_num).all()

    seen = {}
    dup_ids = set()
    for row in rows:
        cs = row.checksums
        if cs and cs in seen:
            dup_ids.add(row.id)
        elif cs:
            seen[cs] = row.id

    return dup_ids


def _detect_duplicate_from_db(upload_id, side, db):
    """Rows whose checksum was already committed for the same document (document_id) — in
    unreconcile, reconcile or exclude transactions — by an earlier upload. A document must
    never hold the same record twice; other documents of the company are not checked.

    Previously this never found anything: query(...).all() returns Row tuples and
    str(row) is "('<checksum>',)", which never equals a checksum. It also looked only in
    unreconcile_transactions for source files and only in reconcile_transactions for
    destination files.

    Rows committed from this same upload (same file_id, e.g. its valid rows committed before a
    re-validation) are not counted, so an in-file duplicate stays duplicate_from_file.
    """
    logger = logging.getLogger(__name__)
    try:
        upload = db.query(UploadedFileDetails).filter(UploadedFileDetails.id == upload_id).first()
        if not upload or not upload.document_id:
            return set()

        raw_rows = db.query(RawTransactionData.id, RawTransactionData.checksums).filter(
            RawTransactionData.upload_id == upload_id,
            RawTransactionData.side == side,
            RawTransactionData.row_num >= 1,
            or_(RawTransactionData.remarks.is_(None),
                RawTransactionData.remarks.notin_(STRUCTURAL_REMARKS)),
        ).all()
        by_cs = {}
        for rid, cs in raw_rows:
            if cs and str(cs).strip():
                by_cs.setdefault(str(cs).strip(), []).append(rid)
        if not by_cs:
            return set()

        found = set()
        checksums = list(by_cs)
        params = {"did": str(upload.document_id), "fid": str(upload.total_file_id or "")}
        for i in range(0, len(checksums), 5000):
            params["cs"] = checksums[i:i + 5000]
            res = db.execute(text(
                "SELECT checksum FROM unreconcile_transactions "
                " WHERE document_id = CAST(:did AS uuid) AND checksum = ANY(:cs) AND COALESCE(file_id, '') <> :fid "
                "UNION SELECT checksum FROM reconcile_transactions "
                " WHERE document_id = CAST(:did AS uuid) AND checksum = ANY(:cs) AND COALESCE(file_id, '') <> :fid "
                "UNION SELECT checksum FROM exclude_transactions "
                " WHERE document_id = CAST(:did AS uuid) AND checksum = ANY(:cs) AND COALESCE(file_id, '') <> :fid"
            ), params)
            found.update(r[0] for r in res)

        dup_ids = {rid for cs in found for rid in by_cs.get(cs, [])}
        logger.info("[validate_data] duplicate_from_db: %d rows for upload %s", len(dup_ids), upload_id)
        return dup_ids
    except Exception as e:
        db.rollback()
        logger.error("[validate_data] duplicate_from_db check failed for %s: %s", upload_id, e, exc_info=True)
        return set()


# ── S3 invalids export ────────────────────────────────────────────────────────

NON_DATA_REMARKS = {"header", "new", "footer_row", "metadata", "header_row", "empty_row"}
DUPLICATE_REMARKS = {"duplicate_from_file", "duplicate_from_db"}
XLSX_CONTENT_TYPE = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"


def _resolve_export_headers(upload_rec, rows):
    """Column order: detected_columns first, then any extra keys found in data_json."""
    headers = []
    if upload_rec and isinstance(upload_rec.detected_columns, list):
        for c in upload_rec.detected_columns:
            cn = None
            if isinstance(c, dict):
                cn = c.get("column_name") or c.get("sourceColumn") or c.get("destinationColumn")
            elif isinstance(c, str):
                cn = c
            if cn and cn not in headers:
                headers.append(cn)
    for row in rows:
        for k in _parse_data_json(row.data_json).keys():
            if k not in headers:
                headers.append(k)
    return headers


def _excel_safe(val):
    if val is None:
        return ""
    if isinstance(val, (dict, list)):
        return json.dumps(val, default=str)
    return val


def _upload_invalids_excel_to_s3(upload_id, db):
    """Export invalid + duplicate rows of an upload to an Excel file and push it to
    S3 under recon_uploads/<s3_id>. Rows are picked by their final `remarks` value
    (so footer/header/metadata rows are never exported).

    Returns the S3 file id, or None if there is nothing to export or upload failed.
    """
    logger = logging.getLogger(__name__)

    rows = db.query(RawTransactionData).filter(
        RawTransactionData.upload_id == upload_id,
        RawTransactionData.row_num >= 1,
        RawTransactionData.remarks.isnot(None),
        RawTransactionData.remarks.notin_(NON_DATA_REMARKS),
    ).order_by(RawTransactionData.row_num).all()

    if not rows:
        return None

    upload_rec = db.query(UploadedFileDetails).filter(
        UploadedFileDetails.id == upload_id
    ).first()
    headers = _resolve_export_headers(upload_rec, rows)
    columns = ["row_num"] + headers + ["remarks"]

    invalid_rows = [r for r in rows if r.remarks not in DUPLICATE_REMARKS]
    duplicate_rows = [r for r in rows if r.remarks in DUPLICATE_REMARKS]

    wb = openpyxl.Workbook()
    wb.remove(wb.active)
    for title, sheet_rows in (("Invalid Records", invalid_rows), ("Duplicate Records", duplicate_rows)):
        if not sheet_rows:
            continue
        ws = wb.create_sheet(title)
        ws.append(columns)
        for row in sheet_rows:
            dj = _parse_data_json(row.data_json)
            ws.append([row.row_num] + [_excel_safe(dj.get(h)) for h in headers] + [row.remarks])

    base_name = os.path.splitext(upload_rec.file_name)[0] if upload_rec and upload_rec.file_name else str(upload_id)
    s3_file_id = _put_workbook_to_s3(wb, f"{base_name}_invalid_records.xlsx", upload_id, "invalids")
    if s3_file_id:
        logger.info("[validate_data] exported %d invalid + %d duplicate rows to recon_uploads/%s",
                    len(invalid_rows), len(duplicate_rows), s3_file_id)
    return s3_file_id


def _put_workbook_to_s3(wb, download_name, upload_id, what):
    """Upload an openpyxl workbook to S3 at recon_uploads/<new id>; returns the id or None."""
    logger = logging.getLogger(__name__)
    s3_access_key = os.getenv("S3_ACCESS_KEY")
    s3_secret_key = os.getenv("S3_SECRET_KEY")
    if not s3_access_key or not s3_secret_key:
        logger.warning("[validate_data] S3 credentials missing; skipping %s export for %s", what, upload_id)
        return None
    # openpyxl writes each sheet through a temp file; on Windows another process (antivirus,
    # indexer) can briefly lock it and save() fails with PermissionError — retry a few times.
    for attempt in range(3):
        buf = io.BytesIO()
        try:
            wb.save(buf)
            break
        except PermissionError:
            if attempt == 2:
                raise
            time.sleep(0.5 * (attempt + 1))
    buf.seek(0)
    s3_file_id = str(uuid_mod.uuid4())
    try:
        import boto3
        s3_client = boto3.client(
            "s3",
            aws_access_key_id=s3_access_key,
            aws_secret_access_key=s3_secret_key,
            region_name=os.getenv("S3_REGION", "ap-south-1"),
        )
        s3_client.upload_fileobj(
            Fileobj=buf,
            Bucket=os.getenv("S3_BUCKET", "recon.uat"),
            Key=f"recon_uploads/{s3_file_id}",
            ExtraArgs={
                "ContentType": XLSX_CONTENT_TYPE,
                "ContentDisposition": f'attachment; filename="{download_name.replace(chr(34), "")}"',
            },
        )
    except Exception as s3_err:
        logger.error("[validate_data] %s Excel upload to S3 failed for %s: %s", what, upload_id, s3_err, exc_info=True)
        return None
    return s3_file_id


def _upload_valid_excel_to_s3(upload_id, db):
    """Export the valid data rows (no validation remark) of an upload to Excel on S3.

    Used when a file has invalid or duplicate rows: the original upload is then not the
    valid file, so valid_file_id needs its own export (it stayed NULL before).
    """
    rows = db.query(RawTransactionData).filter(
        RawTransactionData.upload_id == upload_id,
        RawTransactionData.row_num >= 1,
        or_(RawTransactionData.remarks.is_(None), RawTransactionData.remarks == "new"),
    ).order_by(RawTransactionData.row_num).all()
    if not rows:
        return None
    upload_rec = db.query(UploadedFileDetails).filter(UploadedFileDetails.id == upload_id).first()
    headers = _resolve_export_headers(upload_rec, rows)
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Valid Records"
    ws.append(headers)
    for row in rows:
        dj = _parse_data_json(row.data_json)
        ws.append([_excel_safe(dj.get(h)) for h in headers])
    base_name = os.path.splitext(upload_rec.file_name)[0] if upload_rec and upload_rec.file_name else str(upload_id)
    s3_file_id = _put_workbook_to_s3(wb, f"{base_name}_valid_records.xlsx", upload_id, "valid rows")
    if s3_file_id:
        logging.getLogger(__name__).info("[validate_data] exported %d valid rows to recon_uploads/%s", len(rows), s3_file_id)
    return s3_file_id


# ── Helper: update uploaded_file_details via DB SP ───────────────────────────

def _as_date(v):
    return v.date() if isinstance(v, datetime) else v


def _update_uploaded_file_details_via_sp(upload_id_str, valid_count, invalid_count, amount_sum,
                                          from_date=None, to_date=None, invalid_file_id=None,
                                          valid_file_id=None, total_count=None):
    """Write validation results to uploaded_file_details via usp_uploaded_file_details_update.

    Called after every validation, including the auto-commit path. The SP COALESCEs every
    param (NULL keeps the old value). total_count = all data rows (valid + invalid +
    duplicates) is passed as p_total_row_count (db/usp_uploaded_file_details_update_
    2026-11-27_total_row_count.sql); without it the SP would store valid + invalid only.

    Fallback: if the SP call fails (e.g. the deployed SP still has the uuid/varchar
    COALESCE bug on valid_file_id / invalid_file_id, fixed in
    db/usp_uploaded_file_details_update_2026-11-27.sql), the same values are written with a
    direct UPDATE so counts are never lost.
    """
    logger = logging.getLogger(__name__)
    valid_count = int(valid_count or 0)
    invalid_count = int(invalid_count or 0)
    total_count = int(total_count) if total_count is not None else valid_count + invalid_count
    amount_val = amount_sum if amount_sum is not None else 0
    from_d, to_d = _as_date(from_date), _as_date(to_date)

    db = SessionLocal()
    try:
        uf = db.query(UploadedFileDetails).filter(UploadedFileDetails.id == upload_id_str).first()
        doc_id = str(uf.document_id) if uf and uf.document_id else None
    finally:
        db.close()
    if not doc_id:
        logger.warning("[validate_data] Cannot update uploaded_file_details: document_id is NULL for upload %s", upload_id_str)
        return

    conn = engine.raw_connection()
    try:
        cur = conn.cursor()
        try:
            cur.execute(
                "CALL public.usp_uploaded_file_details_update("
                "%s::uuid, %s::uuid, %s, %s, %s::uuid, %s::uuid, %s::date, %s::date, %s::numeric, %s)",
                (upload_id_str, doc_id, valid_count, invalid_count,
                 valid_file_id, invalid_file_id, from_d, to_d, amount_val, total_count),
            )
            conn.commit()
            logger.info("[validate_data] usp_uploaded_file_details_update OK for %s (valid=%s invalid=%s total=%s)",
                        upload_id_str, valid_count, invalid_count, total_count)
            return
        except Exception as sp_err:
            conn.rollback()
            logger.error("[validate_data] usp_uploaded_file_details_update failed for %s, "
                         "falling back to direct UPDATE: %s", upload_id_str, sp_err)

        cur.execute(
            """UPDATE uploaded_file_details
               SET valid_row_count = %s,
                   invalid_row_count = %s,
                   total_row_count = %s,
                   total_amount = %s,
                   from_date = COALESCE(%s, from_date),
                   to_date = COALESCE(%s, to_date),
                   valid_file_id = COALESCE(%s, valid_file_id),
                   invalid_file_id = COALESCE(%s, invalid_file_id),
                   updated_date = NOW()
               WHERE id = %s AND document_id = %s::uuid""",
            (valid_count, invalid_count, total_count, amount_val,
             from_d, to_d, valid_file_id, invalid_file_id, upload_id_str, doc_id),
        )
        conn.commit()
    except Exception as upd_err:
        logger.error("[validate_data] uploaded_file_details update failed for %s: %s", upload_id_str, upd_err)
        try:
            conn.rollback()
        except Exception:
            pass
    finally:
        conn.close()


# ── Main endpoint ──────────────────────────────────────────────────────────────

def validate_data(
    upload_id: str = Form(...),
    user_id: str = Form(None),
):
    """
    Step 5: ValidateData — Python detection + SP remarking + auto-commit.
    """
    logger = logging.getLogger(__name__)
    logger.info(f"[validate_data] START upload_id={upload_id}")

    db = SessionLocal()
    try:
        upload_id_str = upload_id.strip("-").strip()

        upload_rec = db.query(UploadedFileDetails).filter(
            UploadedFileDetails.id == upload_id_str
        ).first()
        if not upload_rec:
            return {"status_code": 400, "error": f"No upload found for upload_id={upload_id}"}

        side = upload_rec.side if hasattr(upload_rec, "side") and upload_rec.side else "source"

        # ── Exclude header/footer rows from invalid detection ──
        # footer_row / header_row are stored on document_master, not uploaded_file_details
        hr = 0
        fr = 0
        if upload_rec.document_id:
            doc_rec = db.query(DocumentMaster).filter(DocumentMaster.id == upload_rec.document_id).first()
            if doc_rec:
                hr = doc_rec.header_row or 0
                fr = doc_rec.footer_row or 0
        total_in_file = upload_rec.total_row_count or 0

        # Reset any previous footer_row remarks so re-validation is clean
        db.execute(
            text("UPDATE raw_transaction_data SET remarks = NULL WHERE upload_id = :uid AND remarks = 'footer_row'"),
            {"uid": upload_id_str},
        )

        exclude_footer_ids = set()
        if fr > 0:
            # Get the last N row_nums (same logic as upload.py _mark_rows_and_rekey)
            rows = db.query(RawTransactionData).filter(
                RawTransactionData.upload_id == upload_id_str,
            ).order_by(RawTransactionData.row_num).all()
            row_num_to_id = {r.row_num: r.id for r in rows}
            row_nums_sorted = sorted(row_num_to_id.keys(), reverse=True)
            for rn in row_nums_sorted[:fr]:
                exclude_footer_ids.add(row_num_to_id[rn])

            if exclude_footer_ids:
                placeholders = ",".join(str(i) for i in exclude_footer_ids)
                db.execute(
                    text(f"UPDATE raw_transaction_data SET remarks = 'footer_row' WHERE id IN ({placeholders})"),
                )

        # Blank rows and a repeated column-name row are not transactions: mark them before
        # detection so they are neither invalid nor duplicates (and do not block auto-commit).
        _mark_non_data_rows(upload_id_str, side, db)

        # ── Python-side detection ──
        invalid_map = _detect_invalids(upload_id_str, side, db)
        null_amount_ids = invalid_map["null_amount"]
        null_date_ids = invalid_map["null_date"]
        wrong_date_format_ids = invalid_map["wrong_date_format"]
        wrong_amount_format_ids = invalid_map["wrong_amount_format"]

        dup_in_file_ids = _detect_duplicate_in_file(upload_id_str, side, db)
        dup_from_db_ids = _detect_duplicate_from_db(upload_id_str, side, db)

        # ── Pre-mark in DB (single SQL UPDATE) ──
        # Header/metadata row (row_num=0) — mark as header only if not already metadata
        header_row_rec = db.query(RawTransactionData).filter(
            RawTransactionData.upload_id == upload_id_str,
            RawTransactionData.row_num == 0,
        ).first()
        if header_row_rec and header_row_rec.remarks in (None, "new", "header_row"):
            header_row_rec.remarks = "header"

        # Commit the session's footer/header changes first: _mark_remarks writes on its own
        # connection and would otherwise block on this session's uncommitted row locks.
        db.commit()

        _mark_remarks(db, upload_id_str, {
            "duplicate_from_db": dup_from_db_ids,
            "duplicate_from_file": dup_in_file_ids - dup_from_db_ids - exclude_footer_ids,
            "wrong_date_format": wrong_date_format_ids - dup_in_file_ids - dup_from_db_ids - exclude_footer_ids,
            "wrong_amount_format": wrong_amount_format_ids - dup_in_file_ids - dup_from_db_ids - exclude_footer_ids - wrong_date_format_ids,
            "null_date": null_date_ids - dup_in_file_ids - dup_from_db_ids - exclude_footer_ids - wrong_date_format_ids,
            "null_amount": null_amount_ids - dup_in_file_ids - dup_from_db_ids - exclude_footer_ids - wrong_date_format_ids - wrong_amount_format_ids,
        })

        db.commit()

        # ── Count remarks ──
        remarks_query = db.query(
            RawTransactionData.remarks,
            func.count(RawTransactionData.id).label("count"),
        ).filter(
            RawTransactionData.upload_id == upload_id_str,
            RawTransactionData.remarks.isnot(None),
        ).group_by(RawTransactionData.remarks).all()


        exclude_remarks = {"header", "new", "footer_row", "metadata", "empty_row"}
        duplicate_remarks = {"duplicate_from_file", "duplicate_from_db"}

        # invalid_record_details: ALL marked rows except header/new/footer/metadata
        invalid_record_details = {
            r[0]: r[1] for r in remarks_query if r[0] and r[0] not in exclude_remarks
        }

        # invalid_count: sum of truly invalid rows (NOT duplicates — those are separate)
        invalid_count = sum(
            count for remark, count in invalid_record_details.items()
            if remark not in duplicate_remarks
        )

        # Duplicate count: separate from invalid, included in invalid_record_details for visibility
        dup_count = sum(
            count for remark, count in invalid_record_details.items()
            if remark in duplicate_remarks
        )

        # ── Data-row total (before auto-commit deletes the valid rows) ──
        # Counted from raw_transaction_data, NOT uploaded_file_details.total_row_count: the SP
        # overwrites that column with valid+invalid (duplicates excluded) after each run, so
        # using it made valid_count shrink on every re-validation.
        data_row_count = db.query(func.count(RawTransactionData.id)).filter(
            RawTransactionData.upload_id == upload_id_str,
            RawTransactionData.row_num >= 1,
            or_(RawTransactionData.remarks.is_(None),
                RawTransactionData.remarks.notin_(STRUCTURAL_REMARKS)),
        ).scalar() or 0

        # ── Amount / date range of VALID rows ──
        # Must run BEFORE the auto-commit SP: fn_upload_run_validation moves valid rows into
        # unreconcile_transactions and DELETES them from raw_transaction_data.
        # Uses the typed columns (amount numeric, txn_datetime ISO text) — the same values the
        # SP commits; rows where either is NULL are already marked 'Invalid' by the SP.
        amount_sum = 0.0
        computed_from_date = None
        computed_to_date = None
        try:
            agg = db.execute(
                text(
                    "SELECT COALESCE(SUM(amount), 0), "
                    "MIN(txn_datetime::timestamp), MAX(txn_datetime::timestamp) "
                    "FROM raw_transaction_data "
                    "WHERE upload_id = :uid AND side = :side AND row_num >= 1 "
                    "AND (remarks IS NULL OR remarks = 'new') "
                    "AND (txn_datetime IS NULL OR txn_datetime ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}')"
                ),
                {"uid": upload_id_str, "side": side},
            ).fetchone()
            if agg:
                amount_sum = float(agg[0] or 0)
                computed_from_date = agg[1]
                computed_to_date = agg[2]
        except Exception as e:
            db.rollback()
            logger.warning("[validate_data] amount/date aggregation failed: %s", e)
        logger.info(
            "[validate_data] valid rows amount_sum=%s from=%s to=%s for %s",
            amount_sum, computed_from_date, computed_to_date, upload_id_str,
        )

        # ── Auto-commit via SP if no invalids ──
        if invalid_count == 0:
            try:
                raw_conn = engine.raw_connection()
                try:
                    raw_conn.cursor().execute(
                        "SELECT * FROM public.fn_upload_run_validation(%s, %s, %s)",
                        (upload_id_str, side, str(user_id) if user_id else None),
                    )
                    raw_conn.commit()
                except Exception as auto_err:
                    raw_conn.rollback()
                    logger.error(
                        "[validate_data] SP auto-commit failed: %s", auto_err,
                        exc_info=True,
                    )
                finally:
                    raw_conn.close()
            except Exception:
                pass

            # Auto-committed: take amount / date range from the committed transactions (the
            # same source commit-data and commit-all-data use), so all three paths agree.
            try:
                from helpers.endpoints import _upload_counts_after_commit
                conn_c = engine.raw_connection()
                try:
                    c = _upload_counts_after_commit(conn_c.cursor(), upload_id_str,
                                                    upload_rec.document_id, upload_rec.total_file_id)
                finally:
                    conn_c.close()
                if c["valid"]:
                    amount_sum = c["amount"]
                    computed_from_date = c["from_date"] or computed_from_date
                    computed_to_date = c["to_date"] or computed_to_date
            except Exception as tot_err:
                logger.warning("[validate_data] committed totals lookup failed: %s", tot_err)

        # ── Export invalid + duplicate rows to Excel on S3 (recon_uploads/<s3_id>) ──
        s3_id = None
        if invalid_count > 0 or dup_count > 0:
            try:
                s3_id = _upload_invalids_excel_to_s3(upload_id_str, db)
            except Exception as exp_err:
                logger.error("[validate_data] invalids export failed: %s", exp_err, exc_info=True)

        effective_total = data_row_count
        valid_count = effective_total - invalid_count - dup_count

        resp = {
            "upload_id": upload_id_str,
            "side": side,
            "invalid_count": invalid_count,
            "valid_count": valid_count,
            "invalid_record_details": invalid_record_details,
            "total_count": effective_total,
            "duplicate_count": dup_count,
            "amount_sum": amount_sum,
            "from_date": computed_from_date,
            "to_date": computed_to_date,
        }
        if dup_count > 0:
            resp["duplicate_record_details"] = {
                k: v for k, v in invalid_record_details.items()
                if k in duplicate_remarks
            }
        resp["s3_id"] = s3_id
        if s3_id:
            resp["invalid_s3_file_id"] = s3_id  # backward-compatible alias

        # Clean file (no invalids, no duplicates): the original upload IS the valid file,
        # so point valid_file_id at its S3 object (stored in total_file_id at upload time).
        valid_file_id = None
        if invalid_count == 0 and dup_count == 0:
            valid_file_id = upload_rec.total_file_id or None
        elif valid_count > 0:
            # Invalid / duplicate rows present: export the valid rows as their own file.
            try:
                valid_file_id = _upload_valid_excel_to_s3(upload_id_str, db)
            except Exception as exp_err:
                logger.error("[validate_data] valid rows export failed: %s", exp_err, exc_info=True)
        resp["valid_file_id"] = valid_file_id

        # ── Update uploaded_file_details via SP (after validation commit) ──
        try:
            _update_uploaded_file_details_via_sp(upload_id_str, valid_count, invalid_count, amount_sum,
                                                  computed_from_date, computed_to_date,
                                                  invalid_file_id=s3_id,
                                                  valid_file_id=valid_file_id,
                                                  total_count=effective_total)
        except Exception as upd_err:
            logger.warning("[validate_data] usp_uploaded_file_details_update failed: %s", upd_err)

        return resp

    except Exception as e:
        import traceback
        logger.error("[validate_data] ERROR: %s\n%s", e, traceback.format_exc(), exc_info=True)
        return {"status_code": 500, "error": str(e)}
    finally:
        db.close()
