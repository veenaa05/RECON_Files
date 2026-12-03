"""
Upload and document header/footer functions.
Step 2: save_recon_type_document_details — ONE SP call
Step 3: save_document_header_footer_file_training — ONE SP call
"""

from io import BytesIO
import csv
import hashlib
import json
import os
import re
import time
import uuid as uuid_mod
from datetime import datetime, date, time as dt_time
from decimal import Decimal
from typing import Any, List, Optional

import pandas as pd
from fastapi import UploadFile, File, Form, BackgroundTasks
from fastapi.responses import JSONResponse
from psycopg2.extras import execute_values

from helpers.upload_sp import (
    usp_upload_step2_details_upsert,
    usp_upload_file_configuration_upsert,
)
from database import engine, SessionLocal, UploadedFileDetails

import logging
logger = logging.getLogger(__name__)


# Lazy reverse lookup: description → datatype UUID
_cached_desc_to_uuid = None


def _get_param_uuid_by_description(desc):
    """Reverse lookup: map a datatype description (e.g. 'Date') → UUID, using _get_param_dropdown cache."""
    global _cached_desc_to_uuid
    if _cached_desc_to_uuid is None:
        from helpers.datatype import _get_param_dropdown as _dp
        _mapping = _dp()
        # _mapping is {uuid_hex: description} → invert to {description: uuid}
        _cached_desc_to_uuid = {}
        for hex_uuid, description in _mapping.items():
            try:
                uuid_str = str(__import__('uuid').UUID(hex_uuid))
                _cached_desc_to_uuid[description] = uuid_str
            except Exception:
                pass
    if desc:
        return _cached_desc_to_uuid.get(desc)
    return None


class S3Service:
    """Uploads files to S3 using boto3."""

    def __init__(self, access_key, secret_key, region, bucket_name):
        self.access_key = access_key
        self.secret_key = secret_key
        self.region = region
        self.bucket_name = bucket_name

    def upload_file(self, file_obj, filename=None):
        import boto3
        import uuid as uuid_mod

        allowed_extensions = {".pdf", ".doc", ".docx", ".xls", ".xlsx", ".csv", ".txt", ".lin", ".xml", ".html", ".htm"}
        name = filename or getattr(file_obj, "filename", "")
        extension = os.path.splitext(name)[1].lower() if name else ""
        if extension and extension not in allowed_extensions:
            return None

        s3_file_id = str(uuid_mod.uuid4())
        s3_client = boto3.client(
            "s3",
            aws_access_key_id=self.access_key,
            aws_secret_access_key=self.secret_key,
            region_name=self.region,
        )

        try:
            content_type = getattr(file_obj, "content_type", "application/octet-stream") or "application/octet-stream"
            s3_client.upload_fileobj(
                Fileobj=file_obj,
                Bucket=self.bucket_name,
                Key=s3_file_id,
                ExtraArgs={"ContentType": content_type}
            )
            return s3_file_id
        except Exception:
            return None


def _get_s3_config():
    return {
        "bucket": os.getenv("S3_BUCKET"),
        "region": os.getenv("S3_REGION", "ap-south-1"),
        "access_key": os.getenv("S3_ACCESS_KEY"),
        "secret_key": os.getenv("S3_SECRET_KEY"),
    }


def _compute_checksum(data: bytes) -> str:
    return hashlib.md5(data).hexdigest()[:20]


def _is_valid_uuid(val):
    try:
        uuid_mod.UUID(str(val))
        return True
    except (ValueError, AttributeError):
        return False


def _get_excel_sheets(file_path, file_type_ext, sheet_name=None):
    if file_type_ext not in (".xlsx", ".xls"):
        return []
    try:
        if file_type_ext == ".xlsx":
            import openpyxl
            wb = openpyxl.load_workbook(file_path, read_only=True, data_only=True)
            if sheet_name:
                if sheet_name in wb.sheetnames:
                    sheets = [sheet_name]
                else:
                    sheets = []
            else:
                sheets = wb.sheetnames
            wb.close()
            return sheets
        else:
            import xlrd
            wb = xlrd.open_workbook(file_path)
            all_sheets = [ws.name for ws in wb.sheets()]
            if sheet_name:
                sheets = [s for s in all_sheets if s == sheet_name]
            else:
                sheets = all_sheets
            return sheets
    except Exception:
        return []


def _get_excel_sheets_from_content(file_content, file_type_ext, sheet_name=None):
    if file_type_ext not in (".xlsx", ".xls"):
        return []
    try:
        buf = BytesIO(file_content)
        if file_type_ext == ".xlsx":
            import openpyxl
            wb = openpyxl.load_workbook(buf, read_only=True, data_only=True)
            if sheet_name:
                if sheet_name in wb.sheetnames:
                    sheets = [sheet_name]
                else:
                    # Fall back to all sheet names if specified sheet not found
                    sheets = wb.sheetnames if wb.sheetnames else []
            else:
                sheets = wb.sheetnames
            wb.close()
            return sheets
        else:
            import xlrd
            wb = xlrd.open_workbook(buf)
            all_sheets = [ws.name for ws in wb.sheets()]
            if sheet_name:
                sheets = [s for s in all_sheets if s == sheet_name]
                if not sheets:
                    sheets = all_sheets
            else:
                sheets = all_sheets
            return sheets
    except Exception:
        return []


def _normalize_dest_array(val, expected_len):
    if not val:
        return []
    if isinstance(val, str):
        try:
            parsed = json.loads(val)
            if isinstance(parsed, list):
                val = parsed
        except (json.JSONDecodeError, ValueError):
            pass
    if not isinstance(val, list):
        val = [val]
    # Unwrap JSON strings that FastAPI may have wrapped as list elements
    unwrapped = []
    for item in val:
        if isinstance(item, str):
            try:
                parsed = json.loads(item)
                if isinstance(parsed, list):
                    unwrapped.extend(parsed)
                else:
                    unwrapped.append(item)
            except (json.JSONDecodeError, ValueError):
                unwrapped.append(item)
        else:
            unwrapped.append(item)
    val = unwrapped
    if len(val) == 1 and isinstance(val[0], str) and ',' in val[0]:
        val = [n.strip() for n in val[0].split(',') if n.strip()]
    return val[:expected_len] if len(val) > expected_len else val


def _normalize_dest_array_for_names(val, dest_files):
    result = _normalize_dest_array(val, len(dest_files)) if val else []
    if not result:
        result = [f.filename for f in dest_files]
    return result


def _build_preview_rows(upload_id, side, num_rows, db_session, doc_id):
    total_count = db_session.query(func.count(RawTransactionData.id)).filter(
        RawTransactionData.upload_id == upload_id,
        RawTransactionData.side == side,
        RawTransactionData.row_num >= 1,
    ).scalar() or 0

    header_row = db_session.query(RawTransactionData).filter(
        RawTransactionData.upload_id == upload_id,
        RawTransactionData.side == side,
        RawTransactionData.row_num == 0,
    ).first()

    headers = []
    if header_row:
        dj = header_row.data_json if isinstance(header_row.data_json, dict) else json.loads(header_row.data_json) if isinstance(header_row.data_json, str) else {}
        headers = dj.get("_headers", [])

    if not headers:
        return []

    top_rows = db_session.query(RawTransactionData).filter(
        RawTransactionData.upload_id == upload_id,
        RawTransactionData.side == side,
        RawTransactionData.row_num >= 1,
        RawTransactionData.row_num <= num_rows,
    ).order_by(RawTransactionData.row_num).all()

    bottom_rows = []
    if total_count > num_rows:
        bottom_rows = db_session.query(RawTransactionData).filter(
            RawTransactionData.upload_id == upload_id,
            RawTransactionData.side == side,
            RawTransactionData.row_num >= total_count - num_rows + 1,
        ).order_by(RawTransactionData.row_num).all()

    def _to_row_vals(r):
        dj = r.data_json if isinstance(r.data_json, dict) else json.loads(r.data_json) if isinstance(r.data_json, str) else {}
        return [str(dj.get(col, "")) if dj.get(col) not in (None, "", "NULL") else "" for col in headers]

    preview_rows = [list(headers)]
    for r in top_rows:
        preview_rows.append(_to_row_vals(r))

    if bottom_rows:
        footer_label = ["... (footer rows) ..."] * 1
        preview_rows.extend(footer_label)
        for r in bottom_rows:
            preview_rows.append(_to_row_vals(r))

    return preview_rows


def _infer_datatypes_from_rows(rows_data):
    """Infer column headers and datatypes from raw row data (openpyxl/xlrd output).
    Uses the first non-empty row as headers (col 0). Returns (count, headers, datatypes, []).
    """
    if not rows_data:
        return 0, [], {}, []

    # Find the first row with at least some non-empty values in cols 1+ (skip col 0 artifacts)
    headers_row_idx = None
    for idx, row in enumerate(rows_data):
        non_empty_in_data_cols = sum(1 for val in row[1:] if val != "")
        if non_empty_in_data_cols > 0:
            headers_row_idx = idx
            break

    if headers_row_idx is None:
        headers_row_idx = 0  # fallback: use first row

    headers = [str(rows_data[headers_row_idx][i]) if i < len(rows_data[headers_row_idx]) and rows_data[headers_row_idx][i] != "" else f"Unnamed: {i}"
               for i in range(max(len(r) for r in rows_data))]

    # Use rows AFTER the header row for datatype inference
    data_rows = rows_data[headers_row_idx + 1:]
    max_cols = max((len(r) for r in [rows_data[headers_row_idx]] + data_rows), default=0)

    datatypes = {}
    date_formats = [
        "%d/%m/%Y", "%d-%m/%Y", "%d/%m/%Y %H:%M:%S", "%d/%m/%Y %H:%M",
        "%d-%m-%Y", "%d-%m-%Y %H:%M:%S", "%d-%m-%Y %H:%M",
        "%Y/%m/%d", "%Y-%m-%d", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M",
        "%m/%d/%Y", "%m-%d-%Y", "%m/%d/%Y %H:%M:%S", "%m-%d-%Y %H:%M:%S",
        "%d %b %Y", "%d %b %Y %H:%M:%S", "%d %B %Y", "%d %B %Y %H:%M:%S",
        "%d-%b-%Y", "%d/%b/%Y", "%d %b %Y", "%d %B %Y",
        "%d/%m/%y", "%d-%m-%y", "%y/%m/%d", "%y-%m-%d",
    ]

    for i, col in enumerate(headers):
        col_data = [str(r[i]) if i < len(r) else "" for r in data_rows[:1000]]
        valid_count = 0
        numeric_count = 0
        date_count = 0
        for val in col_data:
            if not val or val.lower() in ("nan", "none", "null", ""):
                continue
            valid_count += 1
            try:
                float(val.replace(",", ""))
                numeric_count += 1
                continue
            except (ValueError, TypeError):
                pass
            for fmt in date_formats:
                try:
                    datetime.strptime(val, fmt)
                    date_count += 1
                    break
                except (ValueError, TypeError):
                    pass
        if valid_count == 0:
            datatypes[col] = "text"
        elif numeric_count > 0 and numeric_count / valid_count > 0.9:
            datatypes[col] = "numeric"
        elif date_count > 0 and date_count / valid_count > 0.3:
            datatypes[col] = "date"
        else:
            datatypes[col] = "text"

    total_rows = len(rows_data) - headers_row_idx  # rows from header row onward
    return total_rows, headers, datatypes, []


def _parse_file_to_rows(file_content, file_type_ext, file_password=None):
    """Parse file from BytesIO memory and return (count, headers, datatypes, sheet_names)."""
    from io import BytesIO
    buf = BytesIO(file_content)

    if file_type_ext in (".csv", ".txt", ".lin"):
        full_df = pd.read_csv(buf, sep=",", encoding="utf-8", encoding_errors="ignore", skip_blank_lines=True, on_bad_lines="skip")
        headers = list(full_df.columns)
        datatypes = {}
        date_formats = [
            "%d/%m/%Y", "%d-%m/%Y", "%d/%m/%Y %H:%M:%S", "%d/%m/%Y %H:%M",
            "%d-%m-%Y", "%d-%m-%Y %H:%M:%S", "%d-%m-%Y %H:%M",
            "%Y/%m/%d", "%Y-%m-%d", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M",
            "%m/%d/%Y", "%m-%d-%Y", "%m/%d/%Y %H:%M:%S", "%m-%d-%Y %H:%M:%S",
            "%d %b %Y", "%d %b %Y %H:%M:%S", "%d %B %Y", "%d %B %Y %H:%M:%S",
            "%d-%b-%Y", "%d/%b/%Y", "%d %b %Y", "%d %B %Y",
            "%d/%m/%y", "%d-%m-%y", "%y/%m/%d", "%y-%m-%d",
        ]
        for col in full_df.columns:
            col_data = full_df[col].dropna().head(1000)
            if col_data.empty:
                datatypes[col] = "text"
                continue
            col_data_str = col_data.astype(str)
            total = len(col_data_str)
            valid_count = 0
            numeric_count = 0
            date_count = 0
            for val in col_data_str:
                val = val.strip()
                if not val or val.lower() in ("nan", "none", "null", ""):
                    continue
                valid_count += 1
                try:
                    float(val.replace(",", ""))
                    numeric_count += 1
                    continue
                except (ValueError, TypeError):
                    pass
                for fmt in date_formats:
                    try:
                        datetime.strptime(val, fmt)
                        date_count += 1
                        break
                    except (ValueError, TypeError):
                        pass
            if valid_count == 0:
                datatypes[col] = "text"
            elif numeric_count > 0 and numeric_count / valid_count > 0.9:
                datatypes[col] = "numeric"
            elif date_count > 0 and date_count / valid_count > 0.3:
                datatypes[col] = "date"
            else:
                datatypes[col] = "text"
        return len(full_df), headers, datatypes, []

    elif file_type_ext == ".xlsx":
        buf.seek(0)
        import openpyxl
        wb = openpyxl.load_workbook(buf, read_only=True, data_only=True)
        ws = wb.active
        rows_data = []
        for row in ws.iter_rows(values_only=True):
            rows_data.append([val if val is not None else "" for val in row])
        wb.close()
        return _infer_datatypes_from_rows(rows_data)

    elif file_type_ext == ".xls":
        buf.seek(0)
        import xlrd
        wb = xlrd.open_workbook(buf)
        ws = wb.sheet_by_index(0)
        rows_data = []
        for row_idx in range(ws.nrows):
            row_data = []
            for col_idx in range(ws.ncols):
                cell = ws.cell(row_idx, col_idx)
                if cell.ctype == xlrd.XL_CELL_DATE:
                    row_data.append(str(cell.value))
                elif cell.ctype == xlrd.XL_CELL_NUMBER:
                    if cell.value == int(cell.value):
                        row_data.append(str(int(cell.value)))
                    else:
                        row_data.append(str(cell.value))
                else:
                    row_data.append(str(cell.value))
            rows_data.append(row_data)
        wb.close()
        return _infer_datatypes_from_rows(rows_data)

    elif file_type_ext == ".pdf":
        import pdfplumber
        buf.seek(0)
        frames = []
        with pdfplumber.open(buf) as pdf:
            for page in pdf.pages:
                tables = page.extract_tables()
                for table in tables:
                    frames.append(pd.DataFrame(table[1:], columns=table[0]))
        full_df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
        headers = list(full_df.columns) if not full_df.empty else []
        if headers:
            headers = [h if h is not None else "" for h in headers]
        datatypes = {}
        return len(full_df), headers, datatypes, []

    return 0, [], {}, []


def _openpyxl_to_raw_rows(rows_data, headers, datatypes):
    """Convert openpyxl/xlrd row data to raw_rows DB entries.
    row_num=0 = metadata, row_num=N = Excel row N (1-indexed, consistent with Excel).
    """
    raw_rows = [
        {"row_num": 0, "remarks": "new", "data_json": {"_headers": headers, "_datatypes": datatypes}}
    ]
    for row_idx, row in enumerate(rows_data):
        row_data = {}
        for i in range(len(headers)):
            val = row[i] if i < len(row) else ""
            # Convert datetime objects to strings for JSON serialization
            if isinstance(val, (datetime, date, dt_time)):
                val = val.isoformat()
            elif isinstance(val, Decimal):
                val = str(val)
            elif val is None:
                val = ""
            row_data[headers[i]] = val
        row_checksum = hashlib.md5(json.dumps(row_data, sort_keys=True, default=str).encode()).hexdigest()
        raw_rows.append({
            "row_num": row_idx + 1,
            "remarks": "new",
            "data_json": row_data,
            "row_checksum": row_checksum,
        })
    return raw_rows


def _parse_file_to_raw_data(file_content, file_type_ext, file_password=None, sheet_name=None):
    """Parse file content and return (count, headers, datatypes, raw_rows).
    Uses openpyxl/xlrd directly for Excel files so row numbers match the Excel layout
    (consistent with read_sheets preview).
    """
    from io import BytesIO
    buf = BytesIO(file_content)

    if file_type_ext in (".csv", ".txt", ".lin"):
        full_df = pd.read_csv(buf, sep=",", encoding="utf-8", encoding_errors="ignore", skip_blank_lines=True, on_bad_lines="skip")
        headers = list(full_df.columns)
        datatypes = {}
        date_formats = [
            "%d/%m/%Y", "%d-%m/%Y", "%d/%m/%Y %H:%M:%S", "%d/%m/%Y %H:%M",
            "%d-%m-%Y", "%d-%m-%Y %H:%M:%S", "%d-%m-%Y %H:%M",
            "%Y/%m/%d", "%Y-%m-%d", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M",
            "%m/%d/%Y", "%m-%d-%Y", "%m/%d/%Y %H:%M:%S", "%m-%d-%Y %H:%M:%S",
            "%d %b %Y", "%d %b %Y %H:%M:%S", "%d %B %Y", "%d %B %Y %H:%M:%S",
            "%d-%b-%Y", "%d/%b/%Y", "%d %b %Y", "%d %B %Y",
            "%d/%m/%y", "%d-%m-%y", "%y/%m/%d", "%y-%m-%d",
        ]
        for col in full_df.columns:
            col_data = full_df[col].dropna().head(1000)
            if col_data.empty:
                datatypes[col] = "text"
                continue
            col_data_str = col_data.astype(str)
            total = len(col_data_str)
            valid_count = 0
            numeric_count = 0
            date_count = 0
            for val in col_data_str:
                val = val.strip()
                if not val or val.lower() in ("nan", "none", "null", ""):
                    continue
                valid_count += 1
                try:
                    float(val.replace(",", ""))
                    numeric_count += 1
                    continue
                except (ValueError, TypeError):
                    pass
                for fmt in date_formats:
                    try:
                        datetime.strptime(val, fmt)
                        date_count += 1
                        break
                    except (ValueError, TypeError):
                        pass
            if valid_count == 0:
                datatypes[col] = "text"
            elif numeric_count > 0 and numeric_count / valid_count > 0.9:
                datatypes[col] = "numeric"
            elif date_count > 0 and date_count / valid_count > 0.3:
                datatypes[col] = "date"
            else:
                datatypes[col] = "text"
        count = len(full_df)
        raw_rows = _openpyxl_to_raw_rows(
            full_df.fillna("").astype(str).values.tolist(), headers, datatypes
        )
        return count, headers, datatypes, raw_rows

    elif file_type_ext == ".xlsx":
        buf.seek(0)
        import openpyxl
        wb = openpyxl.load_workbook(buf, read_only=True, data_only=True)
        if sheet_name:
            if sheet_name not in wb.sheetnames:
                # Fall back to active sheet if specified sheet not found
                # (common when re-uploading to an existing document with different sheet name)
                ws = wb.active
            else:
                ws = wb[sheet_name]
        else:
            ws = wb.active

        rows_data = []
        for row in ws.iter_rows(values_only=True):
            rows_data.append([val if val is not None else "" for val in row])
        wb.close()

        # Detect headers: find first row with non-empty values in data columns (skip col 0 artifacts)
        headers_row_idx = None
        for idx, row in enumerate(rows_data):
            non_empty_in_data_cols = sum(1 for val in row[1:] if val != "")
            if non_empty_in_data_cols > 0:
                headers_row_idx = idx
                break
        if headers_row_idx is None:
            headers_row_idx = 0

        headers = [str(rows_data[headers_row_idx][i]) if i < len(rows_data[headers_row_idx]) and rows_data[headers_row_idx][i] != "" else f"Unnamed: {i}"
                   for i in range(max((len(r) for r in rows_data), default=1))]

        # Datatypes from rows AFTER the header row
        data_rows_for_inference = rows_data[headers_row_idx + 1:]
        datatypes = {}
        date_formats = [
            "%d/%m/%Y", "%d-%m/%Y", "%d/%m/%Y %H:%M:%S", "%d/%m/%Y %H:%M",
            "%d-%m-%Y", "%d-%m-%Y %H:%M:%S", "%d-%m-%Y %H:%M",
            "%Y/%m/%d", "%Y-%m-%d", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M",
            "%m/%d/%Y", "%m-%d-%Y", "%m/%d/%Y %H:%M:%S", "%m-%d-%Y %H:%M:%S",
            "%d %b %Y", "%d %b %Y %H:%M:%S", "%d %B %Y", "%d %B %Y %H:%M:%S",
            "%d-%b-%Y", "%d/%b/%Y", "%d %b %Y", "%d %B %Y",
            "%d/%m/%y", "%d-%m-%y", "%y/%m/%d", "%y-%m-%d",
        ]
        for i, col in enumerate(headers):
            col_data = [str(rows_data[headers_row_idx + 1 + r][i]) if i < len(rows_data[headers_row_idx + 1 + r]) and r < len(data_rows_for_inference) else ""
                        for r in range(min(len(data_rows_for_inference), 1000))]
            valid_count = 0
            numeric_count = 0
            date_count = 0
            for val in col_data:
                if not val or val.lower() in ("nan", "none", "null", ""):
                    continue
                valid_count += 1
                try:
                    float(val.replace(",", ""))
                    numeric_count += 1
                    continue
                except (ValueError, TypeError):
                    pass
                for fmt in date_formats:
                    try:
                        datetime.strptime(val, fmt)
                        date_count += 1
                        break
                    except (ValueError, TypeError):
                        pass
            if valid_count == 0:
                datatypes[col] = "text"
            elif numeric_count > 0 and numeric_count / valid_count > 0.9:
                datatypes[col] = "numeric"
            elif date_count > 0 and date_count / valid_count > 0.3:
                datatypes[col] = "date"
            else:
                datatypes[col] = "text"

        # Use ALL rows (including the header row) for raw_rows.
        # row_num=0 = metadata, row_num=1 = Excel row 1, row_num=2 = Excel row 2, etc.
        count = len(rows_data)
        raw_rows = _openpyxl_to_raw_rows(rows_data, headers, datatypes)
        return count, headers, datatypes, raw_rows

    elif file_type_ext == ".xls":
        buf.seek(0)
        import xlrd
        wb = xlrd.open_workbook(buf)
        if sheet_name:
            try:
                ws = wb.sheet_by_name(sheet_name)
            except xlrd.XLRDError:
                ws = wb.sheet_by_index(0)
        else:
            ws = wb.sheet_by_index(0)

        rows_data = []
        for row_idx in range(ws.nrows):
            row_data = []
            for col_idx in range(ws.ncols):
                cell = ws.cell(row_idx, col_idx)
                if cell.ctype == xlrd.XL_CELL_DATE:
                    row_data.append(str(cell.value))
                elif cell.ctype == xlrd.XL_CELL_NUMBER:
                    if cell.value == int(cell.value):
                        row_data.append(str(int(cell.value)))
                    else:
                        row_data.append(str(cell.value))
                else:
                    row_data.append(str(cell.value))
            rows_data.append(row_data)
        wb.close()

        # Detect headers
        headers_row_idx = None
        for idx, row in enumerate(rows_data):
            non_empty_in_data_cols = sum(1 for val in row[1:] if val != "")
            if non_empty_in_data_cols > 0:
                headers_row_idx = idx
                break
        if headers_row_idx is None:
            headers_row_idx = 0

        headers = [str(rows_data[headers_row_idx][i]) if i < len(rows_data[headers_row_idx]) and rows_data[headers_row_idx][i] != "" else f"Unnamed: {i}"
                   for i in range(max((len(r) for r in rows_data), default=1))]

        data_rows_for_inference = rows_data[headers_row_idx + 1:]
        datatypes = {}
        date_formats = [
            "%d/%m/%Y", "%d-%m/%Y", "%d/%m/%Y %H:%M:%S", "%d/%m/%Y %H:%M",
            "%d-%m-%Y", "%d-%m-%Y %H:%M:%S", "%d-%m-%Y %H:%M",
            "%Y/%m/%d", "%Y-%m-%d", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M",
            "%m/%d/%Y", "%m-%d-%Y", "%m/%d/%Y %H:%M:%S", "%m-%d-%Y %H:%M:%S",
            "%d %b %Y", "%d %b %Y %H:%M:%S", "%d %B %Y", "%d %B %Y %H:%M:%S",
            "%d-%b-%Y", "%d/%b/%Y", "%d %b %Y", "%d %B %Y",
            "%d/%m/%y", "%d-%m-%y", "%y/%m/%d", "%y-%m-%d",
        ]
        for i, col in enumerate(headers):
            col_data = [str(rows_data[headers_row_idx + 1 + r][i]) if i < len(rows_data[headers_row_idx + 1 + r]) and r < len(data_rows_for_inference) else ""
                        for r in range(min(len(data_rows_for_inference), 1000))]
            valid_count = 0
            numeric_count = 0
            date_count = 0
            for val in col_data:
                if not val or val.lower() in ("nan", "none", "null", ""):
                    continue
                valid_count += 1
                try:
                    float(val.replace(",", ""))
                    numeric_count += 1
                    continue
                except (ValueError, TypeError):
                    pass
                for fmt in date_formats:
                    try:
                        datetime.strptime(val, fmt)
                        date_count += 1
                        break
                    except (ValueError, TypeError):
                        pass
            if valid_count == 0:
                datatypes[col] = "text"
            elif numeric_count > 0 and numeric_count / valid_count > 0.9:
                datatypes[col] = "numeric"
            elif date_count > 0 and date_count / valid_count > 0.3:
                datatypes[col] = "date"
            else:
                datatypes[col] = "text"

        count = len(rows_data)
        raw_rows = _openpyxl_to_raw_rows(rows_data, headers, datatypes)
        return count, headers, datatypes, raw_rows

    elif file_type_ext == ".pdf":
        import pdfplumber
        buf.seek(0)
        frames = []
        with pdfplumber.open(buf) as pdf:
            for page in pdf.pages:
                tables = page.extract_tables()
                for table in tables:
                    frames.append(pd.DataFrame(table[1:], columns=table[0]))
        full_df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
        headers = list(full_df.columns) if not full_df.empty else []
        if headers:
            headers = [h if h is not None else "" for h in headers]
        datatypes = {}
        count = len(full_df)
        raw_rows = _openpyxl_to_raw_rows(
            full_df.fillna("").astype(str).values.tolist(), headers, datatypes
        )
        return count, headers, datatypes, raw_rows

    else:
        return 0, [], {}, []


def _document_settings(document_id):
    """Stored sheet / header_row / footer_row of an existing document_master row, or None.

    Used when a file is uploaded to an existing document (document_id passed), so the
    user does not have to pick the sheet, header and footer again.
    """
    if not document_id or not _is_valid_uuid(document_id):
        return None
    conn = engine.raw_connection()
    try:
        cur = conn.cursor()
        cur.execute("SELECT sheet, header_row, footer_row FROM document_master WHERE id = %s::uuid",
                    (str(uuid_mod.UUID(str(document_id))),))
        row = cur.fetchone()
        cur.close()
        if not row:
            return None
        return {"sheet": row[0] or None, "header_row": row[1], "footer_row": row[2]}
    except Exception as e:
        logging.getLogger(__name__).warning(f"[document_settings] lookup failed for {document_id}: {e}")
        return None
    finally:
        conn.close()


def save_recon_type_document_details(
    background_tasks: BackgroundTasks = None,
    source_document_id: Optional[str] = Form(None),
    company_id: str = Form(...),
    user_id: str = Form(None),
    source_document_name: Optional[str] = Form(None),
    source_file_description: Optional[str] = Form(None),
    source_file_password: Optional[str] = Form(None),
    source_file: Optional[UploadFile] = File(None),
    dest_document_ids: Optional[list] = Form(None),
    dest_document_names: Optional[list] = Form(None),
    dest_file_descriptions: Optional[list] = Form(None),
    dest_file_passwords: Optional[list] = Form(None),
    dest_mids: Optional[list] = Form(None),
    dest_files: Optional[List[UploadFile]] = None,
    gl_code: Optional[str] = Form(None),
    category_id: Optional[str] = Form(None),
    reconciliation_group_id: Optional[str] = Form(None),
    nrows: int = Form(default=5),
    source_sheet_name: Optional[str] = Form(None),
    dest_sheet_names: Optional[str] = Form(None),
):
    """
    Step 2: SaveReconType_DocumentDetails
    ONE SP call to usp_upload_step2_details_upsert that handles everything internally.
    """
    import logging
    t0 = time.time()
    logger = logging.getLogger(__name__)
    logger.info(f"[save_recon_type_document_details] START company_id={company_id}")

    if not dest_files:
        dest_files = []
    elif isinstance(dest_files, list):
        dest_files = [f for f in dest_files if f and getattr(f, 'filename', None)]

    if not source_file and (not dest_files or len(dest_files) == 0):
        return {"status_code": 400, "error": "At least one file (source or destination) must be uploaded"}

    if gl_code and len(gl_code) > 20:
        gl_code = gl_code[:20]


    try:
        gl_code_id_val = None
        if gl_code and gl_code != "":
            try:
                gl_code_id_val = str(uuid_mod.UUID(gl_code))
            except (ValueError, AttributeError):
                gl_code_id_val = None


        company_uuid = None
        if company_id and str(company_id).strip():
            if _is_valid_uuid(company_id):
                company_uuid = str(uuid_mod.UUID(company_id))
            else:
                try:
                    hash_int = int.from_bytes(hashlib.sha256(company_id.encode()).digest(), 'big')
                    company_uuid = str(uuid_mod.UUID(int=hash_int % (1 << 128)))
                except Exception:
                    company_uuid = None
        if not company_uuid:
            company_uuid = str(uuid_mod.uuid4())

        user_uuid = None
        if user_id and _is_valid_uuid(user_id):
            user_uuid = str(uuid_mod.UUID(user_id))

        category_uuid = None
        if category_id and _is_valid_uuid(category_id):
            category_uuid = str(uuid_mod.UUID(category_id))

        group_uuid = None
        if reconciliation_group_id and _is_valid_uuid(reconciliation_group_id):
            group_uuid = str(uuid_mod.UUID(reconciliation_group_id))

        # ── S3 setup (skip if no credentials) ──
        s3_bucket = os.getenv("S3_BUCKET", "recon.uat")
        s3_region = os.getenv("S3_REGION", "ap-south-1")
        s3_access_key = os.getenv("S3_ACCESS_KEY")
        s3_secret_key = os.getenv("S3_SECRET_KEY")

        s3_available = bool(s3_access_key and s3_secret_key)
        s3_client = None
        if s3_available:
            import boto3
            s3_client = boto3.client(
                "s3",
                aws_access_key_id=s3_access_key,
                aws_secret_access_key=s3_secret_key,
                region_name=s3_region,
            )

        # ── Build source file info ──
        source_files = []
        source_document_uuid = None
        dest_file_count = len(dest_files) if dest_files else 0
        # Existing document: sheet / header / footer come from document_master unless passed.
        source_settings = _document_settings(source_document_id) if source_document_id else None
        if source_settings and not (source_sheet_name or "").strip():
            source_sheet_name = source_settings["sheet"]
        dest_settings = {}
        if source_file:
            src_content = source_file.file.read()
            src_checksum = _compute_checksum(src_content)

            s3_file_id = str(uuid_mod.uuid4())
            if s3_available:
                try:
                    s3_client.upload_fileobj(
                        Fileobj=BytesIO(src_content),
                        Bucket=s3_bucket,
                        Key=f"recon_uploads/{s3_file_id}",
                        ExtraArgs={"ContentType": source_file.content_type or "application/octet-stream"}
                    )
                except Exception as s3_err:
                    pass

            file_type_ext = os.path.splitext(source_file.filename)[1].lower()
            sheet_names = _get_excel_sheets_from_content(src_content, file_type_ext, source_sheet_name)

            count, headers, datatypes, raw_rows = _parse_file_to_raw_data(src_content, file_type_ext, source_file_password, source_sheet_name)

            src_doc_id = str(uuid_mod.UUID(source_document_id)) if source_document_id and _is_valid_uuid(source_document_id) else str(uuid_mod.uuid4())

            row_checksums = [json.dumps(r, sort_keys=True) for r in raw_rows] if raw_rows else []

            source_files.append({
                "document_id": src_doc_id,
                "document_name": source_document_name or source_file.filename,
                "file_name": source_file.filename,
                "file_type_ext": file_type_ext,
                "description": source_file_description or "",
                "password": source_file_password,
                "checksum": src_checksum,
                "file_checksum": src_checksum,
                "s3_file_id": s3_file_id,
                "raw_data": raw_rows,
                "total_rows": count,
                "headers": headers,
                "datatypes": datatypes,
                "sheet_names": sheet_names,
                "recon_flag": True,
            })
            source_document_uuid = src_doc_id

        # If source_document_uuid not set (dest-only upload), fall back to form param
        if not source_document_uuid and source_document_id and _is_valid_uuid(source_document_id):
            source_document_uuid = str(uuid_mod.UUID(source_document_id))

        # ── Build dest file info ──
        dest_names = []
        dest_descriptions = []
        dest_passwords = []
        dest_mids_list = []
        dest_files_info = []

        if dest_files and len(dest_files) > 0:
            dest_descriptions = _normalize_dest_array(dest_file_descriptions, len(dest_files))
            dest_passwords = _normalize_dest_array(dest_file_passwords, len(dest_files))
            dest_mids_list = _normalize_dest_array(dest_mids, len(dest_files))
            dest_names = _normalize_dest_array_for_names(dest_document_names, dest_files)
            dest_document_ids_list = _normalize_dest_array(dest_document_ids, len(dest_files))
            
            # Parse dest_sheet_names into a list
            dest_sheet_names_list = []
            if dest_sheet_names:
                try:
                    parsed = json.loads(dest_sheet_names)
                    if isinstance(parsed, list):
                        dest_sheet_names_list = parsed
                    else:
                        dest_sheet_names_list = [dest_sheet_names]
                except (json.JSONDecodeError, ValueError):
                    if ',' in dest_sheet_names:
                        dest_sheet_names_list = [n.strip() for n in dest_sheet_names.split(',') if n.strip()]
                    else:
                        dest_sheet_names_list = [dest_sheet_names]
            else:
                dest_sheet_names_list = [None] * len(dest_files)

            for i, dest_file in enumerate(dest_files):
                file_content = dest_file.file.read()
                file_type_ext = os.path.splitext(dest_file.filename)[1].lower()
                dst_checksum = _compute_checksum(file_content)
                dest_sheet = dest_sheet_names_list[i] if i < len(dest_sheet_names_list) else None
                dest_doc_in = dest_document_ids_list[i] if dest_document_ids_list and i < len(dest_document_ids_list) else None
                d_settings = _document_settings(dest_doc_in) if dest_doc_in else None
                if d_settings:
                    dest_settings[str(uuid_mod.UUID(str(dest_doc_in)))] = d_settings
                    if not (dest_sheet or "").strip():
                        dest_sheet = d_settings["sheet"]

                s3_file_id = str(uuid_mod.uuid4())
                try:
                    s3_client.upload_fileobj(
                        Fileobj=BytesIO(file_content),
                        Bucket=s3_bucket,
                        Key=f"recon_uploads/{s3_file_id}",
                        ExtraArgs={"ContentType": dest_file.content_type or "application/octet-stream"}
                    )
                except Exception as s3_err:
                    logger.warning(f"[upload] S3 upload failed: {s3_err}, continuing without S3")

                sheet_names = _get_excel_sheets_from_content(file_content, file_type_ext, dest_sheet)

                count, headers, datatypes, raw_rows = _parse_file_to_raw_data(file_content, file_type_ext, dest_passwords[i] if i < len(dest_passwords) else None, dest_sheet)

                dest_files_info.append({
                    "document_id": str(uuid_mod.UUID(dest_document_ids_list[i])) if dest_document_ids_list and i < len(dest_document_ids_list) and _is_valid_uuid(dest_document_ids_list[i]) else str(uuid_mod.uuid4()),
                    "document_name": dest_names[i] if i < len(dest_names) else dest_file.filename,
                    "file_name": dest_file.filename,
                    "file_type_ext": file_type_ext,
                    "description": dest_descriptions[i] if i < len(dest_descriptions) else "",
                    "password": dest_passwords[i] if i < len(dest_passwords) else None,
                    "mid": dest_mids_list[i] if i < len(dest_mids_list) else None,
                    "checksum": dst_checksum,
                    "file_checksum": dst_checksum,
                    "s3_file_id": s3_file_id,
                    "raw_data": raw_rows,
                    "total_rows": count,
                    "headers": headers,
                    "datatypes": datatypes,
                    "sheet_names": sheet_names,
                    "recon_flag": True,
                })

        # ── Build detected_columns for each upload (column name + datatype + action_key) ──
        def _is_date_col_name(cn):
            return cn.lower() in ("date", "txn_date", "transaction_date", "posted_date") or cn.lower().endswith("_date") or cn.lower().startswith("date_")
        def _is_amount_col_name(cn):
            return any(w in cn.lower() for w in ("amount", "amt", "balance", "debit", "credit", "value", "sum", "total"))
        def _is_ref_col_name(cn):
            return not _is_date_col_name(cn) and not _is_amount_col_name(cn) and not cn.lower() in ("txn_id", "time", "currency", "txn_type", "terminal_id", "batch_no", "auth_code", "mid", "bank_ref_id", "settlement_batch", "arn")

        def _build_detected_columns(headers, datatypes):
            cols = []
            for i, h in enumerate(headers):
                dtype = datatypes.get(h, "text")
                ak = _is_ref_col_name(h) or _is_date_col_name(h) or _is_amount_col_name(h)
                cols.append({
                    "column_name": h,
                    "datatype": dtype,
                    "display_order": i + 1,
                    "action_key": ak,
                })
            return cols

        source_detected = _build_detected_columns(
            source_files[0]["headers"], source_files[0]["datatypes"]
        ) if source_files else []
        dest_detected = [
            _build_detected_columns(f["headers"], f["datatypes"]) for f in dest_files_info
        ] if dest_files_info else []

        # ── ONE SP CALL for the entire Step 2 flow ──
        recon_names = dest_names if dest_names else ([source_document_name] if source_document_name else [])
        payload = {
            "company_id": company_uuid,
            "user_id": user_uuid,
            "gl_code": gl_code,
            "category_id": category_uuid,
            "group_id": group_uuid,
            "nrows": nrows,
            "recon_names": recon_names,
            "batch_no": f"BN-{datetime.now().strftime('%Y%m%d-%H%M%S')}-{uuid_mod.uuid4().hex[:6].upper()}",
            "source_document_uuid": source_document_uuid,
            "source_document_name": source_document_name,
            "source_files": source_files,
            "dest_document_ids": [f["document_id"] for f in dest_files_info],
            "dest_document_names": dest_names,
            "dest_files": dest_files_info,
            "source_detected_columns": source_detected,
            "dest_detected_columns": dest_detected,
        }

        conn = engine.raw_connection()
        try:
            result = usp_upload_step2_details_upsert(conn, payload)
            conn.commit()
            if isinstance(result, dict):
                # Stored settings of existing documents, so the UI can pre-fill / skip the
                # sheet, header and footer selection. Step 3 and get-header-details also fall
                # back to these when the values are not sent.
                if source_settings:
                    result["source_document_settings"] = source_settings
                if dest_settings:
                    result["dest_document_settings"] = dest_settings
            return result
        except Exception as e:
            conn.rollback()
            raise e
        finally:
            conn.close()

    except Exception as e:
        elapsed = time.time() - t0
        logger.error(f"[save_recon_type_document_details] ERROR ({elapsed:.2f}s): {e}", exc_info=True)
        error_msg = str(e)
        # Clean up psycopg2/PG error formatting
        if "CONTEXT:" in error_msg:
            error_msg = error_msg.split("CONTEXT:")[0].strip()
        error_msg = error_msg.replace("\\n", " ").replace("\n", " ").strip()
        # Deduplicate checksum error to a clean message
        if "Duplicate file checksum detected for document" in error_msg:
            import re
            m = re.search(r"Duplicate file checksum detected for document (.+?)(?:\n|$)", error_msg, re.MULTILINE)
            if m:
                error_msg = f"Duplicate file for {m.group(1).strip()}"
        return {"status_code": 400, "error": error_msg}


def save_document_header_footer_file_training(
    background_tasks: BackgroundTasks = None,
    document_id: str = Form(...),
    user_id: str = Form(None),
    header_row: Optional[int] = Form(None),
    footer_row: Optional[int] = Form(None),
    sheet: Optional[str] = Form(None),
):
    """
    Step 3: ONE SP call to usp_upload_file_configuration_upsert.
    Looks up upload_id and detected_columns from DB since form only provides document_id.
    """
    import logging
    t0 = time.time()
    logger = logging.getLogger(__name__)
    logger.info(f"[save_document_header_footer_file_training] START document_id={document_id}")

    try:
        user_uuid = uuid_mod.UUID(user_id) if user_id and _is_valid_uuid(user_id) else None
        doc_uuid = uuid_mod.UUID(document_id)

        # Existing document: anything not sent comes from document_master.
        stored = _document_settings(document_id)
        if stored:
            if header_row is None and stored["header_row"]:
                header_row = stored["header_row"]
            if footer_row is None and stored["footer_row"] is not None:
                footer_row = stored["footer_row"]
            if not (sheet or "").strip() and stored["sheet"]:
                sheet = stored["sheet"]

        if header_row is not None and header_row < 1:
            return {"status_code": 400, "error": "Header row number must be >= 1"}
        if footer_row is not None and footer_row < 0:
            return {"status_code": 400, "error": "Footer row number must be >= 0"}

        # Look up upload_id and detected_columns for this document
        db = SessionLocal()
        try:
            upload_rec = db.query(UploadedFileDetails).filter(
                UploadedFileDetails.document_id == doc_uuid
            ).order_by(UploadedFileDetails.created_date.desc()).first()

            if not upload_rec:
                return {"status_code": 404, "error": "No upload found for this document"}

            upload_id = upload_rec.id
            detected_cols = upload_rec.detected_columns
        finally:
            db.close()

        try:
            conn = engine.raw_connection()
            try:
                # header_row is 1-indexed (user-entered Excel row number).
                # row_num=0 is metadata, row_num=1 = Excel row 1, row_num=N = Excel row N.
                # The _mark_rows_and_rekey function expects the direct row_num, so pass it through.
                internal_header_row = header_row if header_row is not None else 0

                usp_upload_file_configuration_upsert(
                    conn, doc_uuid, upload_id, internal_header_row, footer_row, sheet, detected_cols, user_uuid
                )
                conn.commit()

                _mark_rows_and_rekey(doc_uuid, upload_id, internal_header_row, footer_row)

                conn.commit()
                # header_row is already 1-indexed (matches Excel row numbers), no conversion needed
                user_header_row = internal_header_row
                user_footer_row = footer_row if footer_row is None or footer_row == 0 else footer_row

                logger.info(f"[save_document_header_footer_file_training] DONE ({time.time()-t0:.2f}s)")
                return {
                    "document_id": document_id,
                    "header_row": user_header_row,
                    "footer_row": user_footer_row,
                    "sheet": sheet,
                    "message": "Document updated successfully",
                }
            finally:
                conn.close()
        except Exception:
            raise

    except Exception as e:
        elapsed = time.time() - t0
        logger.error(f"[save_document_header_footer_file_training] ERROR ({elapsed:.2f}s): {e}", exc_info=True)
        if "not found" in str(e).lower():
            return {"status_code": 404, "error": str(e)}
        return {"status_code": 500, "error": str(e)}


def apply_document_settings_if_step3_skipped(upload_id):
    """Fallback for an existing document when step 3 was not called for this upload.

    Step 3 marks the header / metadata / footer rows and re-keys data_json by the header row.
    When the UI skips it for an existing upload, the stored header_row / footer_row of
    document_master are applied here the same way (the sheet was already taken from
    document_master in step 2). Does nothing when the document has no stored header row, or
    when the upload's header row is already marked 'header' and re-keyed (step 3 ran).
    Returns True when the fallback was applied.
    """
    conn = engine.raw_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT u.document_id, dm.header_row, dm.footer_row FROM uploaded_file_details u "
            "JOIN document_master dm ON dm.id = u.document_id WHERE u.id = %s::uuid",
            (str(upload_id),),
        )
        row = cur.fetchone()
        if not row or not row[1] or int(row[1]) < 1:
            return False
        doc_id, header_row, footer_row = row[0], int(row[1]), int(row[2] or 0)
        cur.execute(
            "SELECT remarks, data_json FROM raw_transaction_data WHERE upload_id = %s::uuid AND row_num = %s LIMIT 1",
            (str(upload_id), header_row),
        )
        hdr = cur.fetchone()
        cur.close()
    finally:
        conn.close()
    if not hdr:
        return False
    dj = hdr[1]
    if isinstance(dj, str):
        try:
            dj = json.loads(dj)
        except (ValueError, TypeError):
            dj = {}
    rekeyed = isinstance(dj, dict) and bool(dj) and all(str(k) == str(v) for k, v in dj.items() if not str(k).startswith("_"))
    if hdr[0] == "header" and rekeyed:
        return False
    logger.info(f"[step3-fallback] upload {upload_id}: step 3 not applied, using document_master "
                f"header_row={header_row} footer_row={footer_row}")
    _mark_rows_and_rekey(uuid_mod.UUID(str(doc_id)), str(upload_id), header_row, footer_row)
    return True


def _mark_rows_and_rekey(doc_uuid, upload_id, header_row, footer_row):
    """Mark remarks in raw_transaction_data and re-key data_json using header row values."""
    raw_conn = engine.raw_connection()
    try:
        cursor = raw_conn.cursor()

        # Fetch doc header_row/footer_row
        cursor.execute(
            "SELECT header_row, footer_row FROM document_master WHERE id = %s",
            (doc_uuid,),
        )
        doc_row = cursor.fetchone()
        if not doc_row:
            return

        old_header_row = doc_row[0] if doc_row[0] is not None else 0
        old_footer_row = doc_row[1] if doc_row[1] is not None else 0

        header_row = header_row if header_row is not None else 0
        footer_row = footer_row if footer_row is not None else 0

        # Build the sets of row_ids to mark
        metadata_ids = []
        header_ids = []
        footer_ids = []
        reset_new_ids = []

        # Fetch all row_ids for this upload ordered by row_num
        cursor.execute(
            "SELECT id, row_num FROM raw_transaction_data WHERE upload_id = %s ORDER BY row_num",
            (upload_id,),
        )
        all_rows = cursor.fetchall()
        row_num_to_id = {}
        for rid, rnum in all_rows:
            row_num_to_id[rnum] = rid

        total_rows = len(all_rows)

        # Determine old metadata, header, footer row_ids (for reset)
        old_metadata_ids = set()
        old_header_id = None
        old_footer_ids = set()

        if old_header_row > 0:
            for rn in range(0, old_header_row):
                if rn in row_num_to_id:
                    old_metadata_ids.add(str(row_num_to_id[rn]))
            if old_header_row in row_num_to_id:
                old_header_id = str(row_num_to_id[old_header_row])

        if old_footer_row > 0:
            for rn in range(max(0, total_rows - old_footer_row), total_rows):
                if rn in row_num_to_id:
                    old_footer_ids.add(str(row_num_to_id[rn]))

        # Determine new metadata, header, footer row_ids
        if header_row > 0:
            for rn in range(0, header_row):
                if rn in row_num_to_id:
                    metadata_ids.append(str(row_num_to_id[rn]))
            if header_row in row_num_to_id:
                header_ids.append(str(row_num_to_id[header_row]))
        else:
            if 0 in row_num_to_id:
                metadata_ids.append(str(row_num_to_id[0]))

        if footer_row > 0:
            # Use actual last row_num values, not total_rows index
            row_nums_sorted = sorted(row_num_to_id.keys(), reverse=True)
            for rn in row_nums_sorted[:footer_row]:
                footer_ids.append(str(row_num_to_id[rn]))

        # Reset old marked rows back to new (NULL)
        reset_ids = []
        if old_header_row > 0 or old_footer_row > 0:
            old_header_ids_set = {old_header_id} if old_header_id else set()
            all_old = old_metadata_ids | old_header_ids_set | old_footer_ids
            new_set = set(metadata_ids) | set(header_ids) | set(footer_ids)
            reset_ids = sorted(all_old - new_set)

        if reset_ids:
            placeholders = ",".join(["%s"] * len(reset_ids))
            cursor.execute(
                f"UPDATE raw_transaction_data SET remarks = NULL WHERE id IN ({placeholders})",
                reset_ids,
            )

        # Mark new metadata rows
        if metadata_ids:
            placeholders = ",".join(["%s"] * len(metadata_ids))
            cursor.execute(
                f"UPDATE raw_transaction_data SET remarks = 'metadata' WHERE id IN ({placeholders})",
                metadata_ids,
            )

        # Mark new header row
        if header_ids:
            placeholders = ",".join(["%s"] * len(header_ids))
            cursor.execute(
                f"UPDATE raw_transaction_data SET remarks = 'header' WHERE id IN ({placeholders})",
                header_ids,
            )

        # Mark new footer rows
        if footer_ids:
            placeholders = ",".join(["%s"] * len(footer_ids))
            cursor.execute(
                f"UPDATE raw_transaction_data SET remarks = 'footer_row' WHERE id IN ({placeholders})",
                footer_ids,
            )

        # Re-key data_json if header_row > 0
        if header_row > 0 and header_row in row_num_to_id:
            new_columns, key_mapping = _rekey_data_json(cursor, upload_id, header_row)
            if key_mapping:
                # Also update detected_columns in uploaded_file_details
                cursor.execute(
                    "SELECT detected_columns FROM uploaded_file_details WHERE id = %s",
                    (upload_id,),
                )
                dc_row = cursor.fetchone()
                if dc_row and dc_row[0]:
                    old_dc = dc_row[0]
                    if isinstance(old_dc, str):
                        import json as _jc
                        try:
                            dc = _jc.loads(old_dc)
                        except (_jc.JSONDecodeError, TypeError):
                            dc = None
                    elif isinstance(old_dc, list):
                        dc = list(old_dc)
                    else:
                        dc = None
                    if dc and isinstance(dc, list):
                        new_dc = []
                        for col in dc:
                            if isinstance(col, dict):
                                old_name = col.get("column_name") or col.get("sourceColumn") or col.get("destinationColumn", "")
                                new_name = key_mapping.get(old_name, old_name)
                                if new_name != old_name:
                                    col2 = dict(col)
                                    col2["column_name"] = new_name
                                    if "sourceColumn" in col2:
                                        col2["sourceColumn"] = new_name
                                    if "destinationColumn" in col2:
                                        col2["destinationColumn"] = new_name
                                    new_dc.append(col2)
                                else:
                                    new_dc.append(col)
                            else:
                                new_dc.append(col)
                        dc_str = json.dumps(new_dc)
                        cursor.execute(
                            "UPDATE uploaded_file_details SET detected_columns = %s WHERE id = %s",
                            (dc_str, upload_id),
                        )
                        logger.info(f"[rekey] Updated detected_columns for upload {upload_id}: {len(new_dc)} columns")
                        # Also sync document_attributes with the new column info
                        _sync_document_attrs_synced(upload_id, new_columns, key_mapping)

        # Sync document_attributes from detected_columns (always, not just on rekey)
        try:
            cursor.execute(
                "SELECT detected_columns FROM uploaded_file_details WHERE id = %s",
                (upload_id,),
            )
            dc_row = cursor.fetchone()
            if dc_row and dc_row[0]:
                import json as _jx
                try:
                    dc_sync = _jx.loads(dc_row[0]) if isinstance(dc_row[0], str) else dc_row[0]
                    if isinstance(dc_sync, list) and dc_sync:
                        _sync_document_attributes_from_detected(cursor, upload_id, dc_sync)
                except Exception:
                    pass
        except Exception:
            pass

        raw_conn.commit()
        cursor.close()

    except Exception:
        raw_conn.rollback()
        raise
    finally:
        raw_conn.close()


def _configured_attrs_of_existing_doc(cursor, doc_id, upload_id):
    """{column_name: action_key} of columns already configured on an existing document.

    A document is "existing" when it has an upload other than this one. A column is
    "configured" when a previous step 4 stored its data_type. Step 3 must not overwrite
    those columns: step 4 with existing_upload=Y builds references and checksums from
    them, and a changed set breaks duplicate_from_db detection for re-uploads.
    Returns {} for a new document, so its first-time flow is unchanged.
    """
    cursor.execute(
        "SELECT 1 FROM uploaded_file_details WHERE document_id = %s AND id <> %s LIMIT 1",
        (doc_id, upload_id),
    )
    if not cursor.fetchone():
        return {}
    cursor.execute(
        "SELECT column_name, action_key FROM document_attributes "
        "WHERE document_id = %s AND data_type IS NOT NULL",
        (doc_id,),
    )
    return {r[0]: bool(r[1]) for r in cursor.fetchall()}


def _sync_document_attrs_synced(upload_id, dc, key_mapping):
    """Sync document_attributes from detected_columns using a separate connection."""
    try:
        logger.debug(f"[rekey] _sync_document_attrs_synced START")
    except Exception:
        pass
    try:
        import psycopg2 as _psycopg2
        import urllib.parse
        parsed = urllib.parse.urlparse(os.environ.get("DATABASE_URL", ""))
        sync_conn = _psycopg2.connect(
            host=parsed.hostname, port=parsed.port,
            dbname=parsed.path.lstrip("/"),
            user=parsed.username, password=parsed.password,
        )
        sync_conn.autocommit = True
        logger.debug(f"[rekey] sync_conn created (plain psycopg2)")
        try:
            cursor = sync_conn.cursor()
            logger.debug(f"[rekey] cursor created")
            cursor.execute(
                "SELECT document_id FROM uploaded_file_details WHERE id = %s",
                (upload_id,),
            )
            doc_row = cursor.fetchone()
            if not doc_row:
                return
            doc_id = doc_row[0]

            if not isinstance(dc, list):
                return

            # Get existing attribute ids
            cursor.execute(
                "SELECT id, column_name FROM document_attributes WHERE document_id = %s ORDER BY display_order",
                (doc_id,),
            )
            existing_rows = cursor.fetchall()
            existing_map = {r[1]: r[0] for r in existing_rows}
            configured = _configured_attrs_of_existing_doc(cursor, doc_id, upload_id)

            DATE_WORDS = ("date", "txn_date", "transaction_date", "posted_date")
            AMOUNT_WORDS = ("amount", "amt", "balance", "debit", "credit", "value", "sum", "total")

            date_col_seen = False
            amount_col_seen = False
            col_action_keys = {}
            for i, col in enumerate(dc):
                if isinstance(col, dict):
                    col_name = col.get("column_name") or col.get("sourceColumn") or col.get("destinationColumn", "")
                    col_type = col.get("datatype", "text") or ""
                    explicit_ak = col.get("action_key", False)
                else:
                    col_name = str(col)
                    col_type = ""
                    explicit_ak = None

                if not col_name:
                    continue
                col_name = str(col_name).strip()
                cn_lower = col_name.lower()
                if col_name in configured:
                    # Existing document: keep the action_key step 4 stored.
                    explicit_ak = configured[col_name]

                if explicit_ak is not None:
                    col_action_keys[col_name] = bool(explicit_ak)
                    if col_action_keys[col_name]:
                        if any(w in cn_lower for w in DATE_WORDS):
                            date_col_seen = True
                        if any(w in cn_lower for w in AMOUNT_WORDS):
                            amount_col_seen = True

            logger.debug(f"[rekey] Second pass start, col_action_keys={col_action_keys}")
            for i, col in enumerate(dc):
                if isinstance(col, dict):
                    col_name = col.get("column_name") or col.get("sourceColumn") or col.get("destinationColumn", "")
                    col_type = col.get("datatype", "text") or ""
                else:
                    col_name = str(col)
                    col_type = ""

                if not col_name:
                    continue
                col_name = str(col_name).strip()

                if not col_type or col_type == "":
                    cn_lower = col_name.lower()
                    if any(w in cn_lower for w in DATE_WORDS):
                        col_type = "date"
                    elif any(w in cn_lower for w in AMOUNT_WORDS):
                        col_type = "currency"
                    else:
                        col_type = "text"

                if col_name not in col_action_keys:
                    cn_lower = col_name.lower()
                    is_date_ak = any(w in cn_lower for w in DATE_WORDS) and not date_col_seen
                    is_amount_ak = any(w in cn_lower for w in AMOUNT_WORDS) and not amount_col_seen
                    col_action_keys[col_name] = is_date_ak or is_amount_ak
                    logger.debug(f"[rekey] col={col_name} cn_lower={cn_lower} date_ak={is_date_ak} amount_ak={is_amount_ak} -> ak={col_action_keys[col_name]}")
                    if is_date_ak:
                        date_col_seen = True
                    if is_amount_ak:
                        amount_col_seen = True

                existing_id = existing_map.get(col_name)
                if existing_id:
                    cursor.execute("""
                        UPDATE document_attributes
                        SET column_name = %s, action_key = %s, display_order = %s
                        WHERE id = %s
                    """, (col_name, col_action_keys.get(col_name, False), i + 1, existing_id))
                else:
                    cursor.execute("""
                        INSERT INTO document_attributes (id, document_id, column_name, action_key, display_order)
                        VALUES (gen_random_uuid(), %s, %s, %s, %s)
                    """, (doc_id, col_name, col_action_keys.get(col_name, False), i + 1))
                    ak_val = col_action_keys.get(col_name, False)
                    logger.debug(f"[rekey] INSERT attr: {col_name} ak={ak_val}")

            # Delete attributes that no longer exist
            existing_names = {col_name for col_name in col_action_keys}
            if existing_names:
                placeholders = ",".join(["%s"] * len(existing_names))
                cursor.execute(
                    f"DELETE FROM document_attributes WHERE document_id = %s AND column_name NOT IN ({placeholders})",
                    [doc_id] + list(existing_names),
                )

        finally:
            sync_conn.close()
    except Exception as e:
        logger.debug(f"[rekey] ERROR: {e}")
        logger.warning(f"[rekey] Failed to sync document_attributes for upload {upload_id}", exc_info=True)


def _sync_document_attributes_from_detected(cursor, upload_id, dc):
    """Sync document_attributes rows from detected_columns (already in memory)."""
    cursor.execute(
        "SELECT document_id FROM uploaded_file_details WHERE id = %s",
        (upload_id,),
    )
    doc_row = cursor.fetchone()
    logger.debug(f"[rekey] doc_query: doc_row={doc_row is not None}")
    if not doc_row:
        return
    doc_id = doc_row[0]

    if not isinstance(dc, list):
        logger.debug(f"[rekey] dc is not list")
        return

    try:
        logger.debug(f"[rekey] _sync called, upload={upload_id}, dc={len(dc)} cols")
        # Get existing attribute ids
        cursor.execute(
            "SELECT id, column_name FROM document_attributes WHERE document_id = %s ORDER BY display_order",
            (doc_id,),
        )
        existing_rows = cursor.fetchall()
        existing_map = {r[1]: r[0] for r in existing_rows}
        logger.debug(f"[rekey] existing_attrs={len(existing_rows)}")
        configured = _configured_attrs_of_existing_doc(cursor, doc_id, upload_id)

        DATE_WORDS = ("date", "txn_date", "transaction_date", "posted_date")
        AMOUNT_WORDS = ("amount", "amt", "balance", "debit", "credit", "value", "sum", "total")

        # Determine action_key (only first date and first amount)
        date_col_seen = False
        amount_col_seen = False
        col_action_keys = {}
        for i, col in enumerate(dc):
            if not isinstance(col, dict):
                continue
            col_name = col.get("column_name") or col.get("sourceColumn") or col.get("destinationColumn", "")
            if not col_name:
                continue
            col_name = str(col_name).strip()
            cn_lower = col_name.lower()
            ak = col.get("action_key", False)
            if col_name in configured:
                # Existing document: keep the action_key step 4 stored.
                ak = configured[col_name]
            if ak is not None:
                col_action_keys[col_name] = bool(ak)
                if col_action_keys[col_name]:
                    if any(w in cn_lower for w in DATE_WORDS):
                        date_col_seen = True
                    if any(w in cn_lower for w in AMOUNT_WORDS):
                        amount_col_seen = True

        # Second pass: infer action_key for unset columns
        for i, col in enumerate(dc):
            if not isinstance(col, dict):
                continue
            col_name = col.get("column_name") or col.get("sourceColumn") or col.get("destinationColumn", "")
            if not col_name:
                continue
            col_name = str(col_name).strip()
            col_type = col.get("datatype", "text")

            if not col_type or col_type == "":
                cn_lower = col_name.lower()
                if any(w in cn_lower for w in DATE_WORDS):
                    col_type = "date"
                elif any(w in cn_lower for w in AMOUNT_WORDS):
                    col_type = "currency"
                else:
                    col_type = "text"

            if col_name not in col_action_keys:
                cn_lower = col_name.lower()
                is_date_ak = any(w in cn_lower for w in DATE_WORDS) and not date_col_seen
                is_amount_ak = any(w in cn_lower for w in AMOUNT_WORDS) and not amount_col_seen
                col_action_keys[col_name] = is_date_ak or is_amount_ak
                if is_date_ak:
                    date_col_seen = True
                if is_amount_ak:
                    amount_col_seen = True

            existing_id = existing_map.get(col_name)
            # Look up the data_type UUID from parameter_master by description (reverse of _get_param_dropdown)
            type_uuid = _get_param_uuid_by_description(col_type)

            if existing_id and col_name in configured:
                # Existing document: keep the stored data_type and action_key.
                cursor.execute(
                    "UPDATE document_attributes SET display_order = %s WHERE id = %s",
                    (i + 1, existing_id),
                )
            elif existing_id:
                cursor.execute("""
                    UPDATE document_attributes
                    SET column_name = %s, data_type = %s, action_key = %s, display_order = %s
                    WHERE id = %s
                """, (col_name, type_uuid, col_action_keys.get(col_name, False), i + 1, existing_id))
            else:
                cursor.execute("""
                    INSERT INTO document_attributes (id, document_id, column_name, data_type, action_key, display_order)
                    VALUES (gen_random_uuid(), %s, %s, %s, %s, %s)
                """, (doc_id, col_name, type_uuid, col_action_keys.get(col_name, False), i + 1))

        # Delete attributes that no longer exist
        existing_names = {col_name for col_name in col_action_keys}

        logger.debug(f"[rekey] Done, inserted/updated {len(col_action_keys)} rows, existing_names={existing_names}")
        if existing_names:
            placeholders = ",".join(["%s"] * len(existing_names))
            cursor.execute(
                f"DELETE FROM document_attributes WHERE document_id = %s AND column_name NOT IN ({placeholders})",
                [doc_id] + list(existing_names),
            )

    except Exception:
        logger.error(f"[rekey] Failed to sync document_attributes for upload {upload_id}", exc_info=True)


def _rekey_data_json(cursor, upload_id, header_row_num):
    """Read header row's data_json, build key mapping, re-key all data rows below it.
    
    Returns the list of new column names (the values from the header row that are valid).
    """
    # Fetch header row's data_json
    cursor.execute(
        "SELECT id, data_json FROM raw_transaction_data WHERE upload_id = %s AND row_num = %s",
        (upload_id, header_row_num),
    )
    header_row = cursor.fetchone()
    if not header_row:
        return [], {}

    import json as _json

    header_dj = header_row[1]
    if isinstance(header_dj, str):
        try:
            header_dj = _json.loads(header_dj)
        except (_json.JSONDecodeError, TypeError):
            return [], {}

    if not isinstance(header_dj, dict):
        return [], {}

    # Build mapping: strip whitespace from keys and values, skip empty
    key_mapping = {}
    for old_key, val in header_dj.items():
        cleaned_key = str(old_key).strip()
        cleaned_val = str(val).strip() if val else ""
        if cleaned_key and cleaned_val:
            key_mapping[cleaned_key] = cleaned_val

    if not key_mapping:
        return [], {}

    # Update the header row's own data_json by re-keying it too
    new_header_dj = {}
    for old_key, val in header_dj.items():
        new_key = key_mapping.get(old_key, old_key)
        new_header_dj[str(new_key)] = val if val is not None else ""

    new_header_str = _json.dumps(new_header_dj)
    old_header_str = _json.dumps(header_dj) if isinstance(header_dj, dict) else str(header_dj)
    if new_header_str != old_header_str:
        cursor.execute(
            "UPDATE raw_transaction_data SET data_json = %s WHERE id = %s",
            (new_header_str, header_row[0]),
        )

    # Fetch all data rows below header_row
    cursor.execute(
        "SELECT id, data_json FROM raw_transaction_data WHERE upload_id = %s AND row_num > %s",
        (upload_id, header_row_num),
    )
    data_rows = cursor.fetchall()

    if not data_rows:
        return [], {}

    updates = []
    for row_id, dj_raw in data_rows:
        try:
            if isinstance(dj_raw, str):
                dj = _json.loads(dj_raw)
            elif isinstance(dj_raw, dict):
                dj = dict(dj_raw)
            else:
                continue

            new_dj = {}
            for old_key, val in dj.items():
                new_key = key_mapping.get(old_key, old_key)
                if val is not None:
                    new_dj[str(new_key)] = val
                else:
                    new_dj[str(new_key)] = ""

            new_dj_str = _json.dumps(new_dj)
            old_dj_str = _json.dumps(dj) if isinstance(dj_raw, dict) else dj_raw
            if new_dj_str != old_dj_str:
                updates.append((new_dj_str, row_id))
        except Exception:
            continue

    if updates:
        from psycopg2.extras import execute_batch
        update_sql = "UPDATE raw_transaction_data SET data_json = %s::jsonb WHERE id = %s"
        update_params = [(new_dj_str, str(row_id)) for new_dj_str, row_id in updates]
        execute_batch(cursor, update_sql, update_params, page_size=500)

    # Return list of new column names (the values from the header row) and the key mapping
    return list(key_mapping.values()), key_mapping

