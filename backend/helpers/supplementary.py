"""
Save supplementary/stitching file handler.
Step 2.5: Upload supplementary files → raw_transaction_data → optional stitching.

Complete self-contained module — no external dependencies beyond stdlib + FastAPI.
"""

import json
import hashlib
import logging
import os
import uuid as uuid_mod
from datetime import datetime
from io import BytesIO
from typing import List, Optional, Any

import pandas as pd
from fastapi import UploadFile
from fastapi.responses import JSONResponse

from database import engine
from psycopg2.extras import Json

logger = logging.getLogger(__name__)


# ──────────────────────────────────────────────────────────────────────────────
# Helpers
# ──────────────────────────────────────────────────────────────────────────────

def _compute_checksum(data: bytes) -> str:
    return hashlib.md5(data).hexdigest()[:20]


def _is_valid_uuid(val):
    try:
        uuid_mod.UUID(str(val))
        return True
    except (ValueError, AttributeError):
        return False


def _normalize_list(value, default=None):
    if default and not value:
        return default
    if isinstance(value, str):
        return [value]
    if isinstance(value, list):
        return value
    return list(value) if value else default


def _parse_file_to_raw_data(file_content, file_type_ext, file_password=None):
    """Parse file content and return (count, headers, datatypes, raw_rows)."""
    buf = BytesIO(file_content)

    if file_type_ext in (".csv", ".txt", ".lin"):
        full_df = pd.read_csv(buf, sep=",", encoding="utf-8", encoding_errors="ignore", skip_blank_lines=True, on_bad_lines="skip")
    elif file_type_ext == ".xlsx":
        buf.seek(0)
        full_df = pd.read_excel(buf, engine="openpyxl", dtype=object)
    elif file_type_ext == ".xls":
        buf.seek(0)
        full_df = pd.read_excel(buf, engine="xlrd", dtype=object)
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
    else:
        return 0, [], {}, []

    count = len(full_df)
    headers = list(full_df.columns)
    datatypes = {}
    for col in full_df.columns:
        col_data = full_df[col].dropna().astype(str).head(1000)
        if col_data.empty:
            datatypes[col] = "text"
            continue
        numeric_count = 0
        date_count = 0
        date_formats = [
            "%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%dT%H:%M:%S",
            "%d-%m-%Y %H:%M:%S", "%d/%m/%Y %H:%M:%S", "%m-%d-%Y %H:%M:%S",
            "%d-%m-%Y %H:%M", "%d/%m/%Y %H:%M",
            "%Y-%m-%d", "%d-%m-%Y", "%d/%m/%Y", "%m-%d-%Y", "%m/%d/%Y",
            "%d-%b-%Y", "%d %b %Y", "%d %B %Y", "%b-%Y", "%B-%Y",
            "%d-%B-%Y", "%d %B %Y", "%d-%b-%Y", "%d %b %Y",
            "%Y-%b-%d", "%Y %b %d", "%Y-%B-%d", "%Y %B %d",
        ]
        for val in col_data:
            val = str(val).strip()
            if not val:
                continue
            try:
                float(val)
                numeric_count += 1
            except (ValueError, TypeError):
                pass
            for fmt in date_formats:
                try:
                    datetime.strptime(val, fmt)
                    date_count += 1
                    break
                except (ValueError, TypeError):
                    pass
        total = len(col_data)
        if numeric_count > 0 and numeric_count / total > 0.9:
            datatypes[col] = "numeric"
        elif date_count > 0 and date_count / total > 0.3:
            datatypes[col] = "date"
        else:
            datatypes[col] = "text"

    # Build raw_rows: row_num=0 is header, row_num>=1 are data
    raw_rows = [
        {"row_num": 0, "remarks": "new", "data_json": {"_headers": headers, "_datatypes": datatypes}}
    ]
    full_df = full_df.fillna("").astype(str)
    for row_idx, row in enumerate(full_df.itertuples(index=False, name=None)):
        row_data = dict(zip(headers, row))
        row_checksum = hashlib.md5(json.dumps(row_data, sort_keys=True).encode()).hexdigest()
        raw_rows.append({
            "row_num": row_idx + 1,
            "remarks": "new",
            "data_json": row_data,
            "row_checksum": row_checksum,
        })

    return count, headers, datatypes, raw_rows


# ──────────────────────────────────────────────────────────────────────────────
# DB / SP wrappers
# ──────────────────────────────────────────────────────────────────────────────

def _get_document_column_names(connection, document_id):
    """Fetch all column_name values from document_attributes for a given document_id."""
    cursor = connection.cursor()
    cursor.execute(
        "SELECT column_name FROM document_attributes WHERE document_id = %s::uuid",
        (str(document_id),),
    )
    rows = cursor.fetchall()
    cursor.close()
    return {r[0] for r in rows}


def _validate_supplementary_columns(connection, document_id, headers):
    """Validate that all file headers exist in document_attributes for the document.

    Raises ValueError with a detail message if any header doesn't match.
    Returns None if all valid.
    """
    allowed = _get_document_column_names(connection, document_id)
    if not allowed:
        raise ValueError(f"No attributes found for document_id={document_id}. Cannot validate supplementary file.")
    allowed_stripped = {h.strip().lower() for h in allowed}
    headers_stripped = {h.strip().lower() for h in headers}
    missing = [h for h in allowed if h.strip().lower() not in headers_stripped]
    if missing:
        raise ValueError(
            f"Column(s) not found in document attributes for {document_id}: {', '.join(missing)}. "
            f"Expected attributes: {', '.join(sorted(allowed))}"
        )


def fn_insert_supplementary_data(connection, files_data, user_id, company_id):
    """SP: inserts uploaded_file_details + raw_transaction_data for supplementary files.

    files_data: list of dicts, each with:
      document_id (uuid string), file_name, file_format, total_rows,
      detected_columns (list of dicts), raw_data (list of {row_num, remarks, data_json, row_checksum})

    Returns: {"file_results": [...], "batch_no": "BN-..."}
    """
    cursor = connection.cursor()

    batch_no = f"BN-{datetime.now().strftime('%Y%m%d-%H%M%S')}-{uuid_mod.uuid4().hex[:6].upper()}"

    company_uuid = None
    if company_id:
        try:
            company_uuid = str(uuid_mod.UUID(str(company_id)))
        except (ValueError, AttributeError):
            company_uuid = None

    user_uuid = None
    if user_id:
        try:
            user_uuid = str(uuid_mod.UUID(str(user_id)))
        except (ValueError, AttributeError):
            user_uuid = None

    print(f"\n=== [fn_insert_supplementary_data] SP CALL ===")
    print(f"  batch_no: {batch_no}")
    print(f"  company_uuid: {company_uuid}")
    print(f"  user_uuid: {user_uuid}")
    print(f"  files_data count: {len(files_data)}")
    if files_data:
        for i, fd in enumerate(files_data):
            print(f"  file[{i}]: name={fd.get('file_name')}, rows={fd.get('total_rows')}, raw_data items={len(fd.get('raw_data', []))}")

    files_json = Json(files_data) if files_data else Json([])

    query = """SELECT * FROM public.fn_insert_supplementary_data(%s::uuid, %s::uuid, %s, (SELECT array_agg(x.elem) FROM jsonb_array_elements(%s::jsonb) x(elem)))"""

    print(f"\n  Query SQL:")
    print(f"    {query[:200]}...")
    print(f"  files_json type: {type(files_json)}")
    
    cursor.execute(query, (
        company_uuid,
        user_uuid,
        batch_no,
        files_json,
    ))
    row = cursor.fetchone()
    cursor.close()
    connection.commit()

    print(f"\n  SP result:")
    print(f"    row: {row}")
    if row and row[0]:
        print(f"    row[0] type: {type(row[0])}")
        if isinstance(row[0], dict):
            print(f"    row[0] keys: {list(row[0].keys())}")
            print(f"    row[0]['file_results']: {row[0].get('file_results')}")

    if row and row[0]:
        val = row[0]
        if isinstance(val, str):
            return json.loads(val)
        if isinstance(val, dict):
            return val
        try:
            return json.loads(str(val))
        except (json.JSONDecodeError, TypeError):
            return {"file_results": "[]", "batch_no": batch_no}
    return {"file_results": "[]", "batch_no": batch_no}


def _supplementary_totals(connection, upload_id, document_id):
    """Total amount / from date / to date of a supplementary upload, written to uploaded_file_details.

    The supplementary document's own attributes say which columns hold the date and the amount:
    the action-key column with a date datatype and the one with a number datatype (falling back to
    any date / number column). Values are parsed like Step 4 does (Excel serials, currency signs).
    Returns {"total_amount", "from_date", "to_date"}.
    """
    from helpers.datatype import _datatype_name_cached, _canonical_dtype, _to_datetime, _CURRENCY_REMOVAL

    cur = connection.cursor()
    try:
        cur.execute(
            "SELECT column_name, data_type, COALESCE(action_key, false) FROM document_attributes "
            "WHERE document_id = %s::uuid ORDER BY display_order",
            (str(document_id),),
        )
        attrs = [(c, _canonical_dtype(_datatype_name_cached(str(dt)) if dt else ""), ak) for c, dt, ak in cur.fetchall()]

        def _pick(kinds):
            for want_ak in (True, False):
                for col, kind, ak in attrs:
                    if kind in kinds and (ak or not want_ak):
                        return col
            return None

        date_col = _pick({"date", "datetime", "excel_serial_fix"})
        amount_col = _pick({"numeric"})

        cur.execute(
            "SELECT data_json FROM raw_transaction_data WHERE upload_id = %s::uuid AND row_num >= 1 "
            "AND (remarks IS NULL OR remarks NOT IN ('metadata', 'header', 'header_row', 'footer_row'))",
            (str(upload_id),),
        )
        total, dates, n_amounts = 0.0, [], 0
        for (dj,) in cur.fetchall():
            if isinstance(dj, str):
                try:
                    dj = json.loads(dj)
                except (json.JSONDecodeError, TypeError):
                    continue
            if not isinstance(dj, dict):
                continue
            if amount_col:
                av = dj.get(amount_col)
                if av is not None and str(av).strip() not in ("", "NULL", "None", "nan"):
                    sv = str(av).strip()
                    for prefix, repl in _CURRENCY_REMOVAL:
                        sv = sv.replace(prefix, repl)
                    try:
                        total += float(sv.replace(",", ""))
                        n_amounts += 1
                    except ValueError:
                        pass
            if date_col:
                dv = dj.get(date_col)
                if dv is not None and str(dv).strip() not in ("", "NULL", "None", "nan", "NaT"):
                    d = _to_datetime(str(dv).strip())
                    if d:
                        dates.append(d)

        result = {
            "total_amount": round(total, 4) if n_amounts else None,
            "from_date": min(dates) if dates else None,
            "to_date": max(dates) if dates else None,
        }
        cur.execute(
            "UPDATE uploaded_file_details SET total_amount = COALESCE(%s, total_amount), "
            "from_date = COALESCE(%s, from_date), to_date = COALESCE(%s, to_date), updated_date = NOW() "
            "WHERE id = %s::uuid",
            (result["total_amount"], result["from_date"], result["to_date"], str(upload_id)),
        )
        connection.commit()
        logger.info(f"[supplementary] totals for upload {upload_id}: date_col={date_col} amount_col={amount_col} {result}")
        return result
    except Exception as e:
        connection.rollback()
        logger.error(f"[supplementary] totals failed for upload {upload_id}: {e}", exc_info=True)
        return {}
    finally:
        cur.close()


def fn_perform_stitching(connection, main_document_id, supp_document_id, upload_id):
    """fn_perform_stitching: stitches supplementary data into unreconcile_transactions.

    Uses fn_perform_stitching (returns SETOF unreconcile_transactions).
    Returns the stitched rows as a dict.
    """
    # ── Purge header/footer rows before stitching so they cannot reach unreconcile_transactions ──
    try:
        cur_purge = connection.cursor()
        cur_purge.execute(
            "DELETE FROM raw_transaction_data WHERE upload_id = %s AND (row_num = 0 OR remarks = 'footer_row')",
            (str(upload_id),),
        )
        connection.commit()
        cur_purge.close()
    except Exception:
        try:
            connection.rollback()
        except Exception:
            pass

    cursor = connection.cursor()
    cursor.execute(
        "SELECT * FROM fn_perform_stitching(%s::uuid, %s::uuid, %s::uuid)",
        (str(main_document_id), str(supp_document_id), str(upload_id)),
    )
    col_names = [desc[0] for desc in cursor.description] if cursor.description else []
    rows = cursor.fetchall()
    cursor.close()
    connection.commit()

    if not rows:
        return {"main_document_id": str(main_document_id), "supplementary_document_id": str(supp_document_id), "upload_id": str(upload_id), "stitched_rows": []}

    stitched = [dict(zip(col_names, row)) for row in rows]

    return {
        "main_document_id": str(main_document_id),
        "supplementary_document_id": str(supp_document_id),
        "upload_id": str(upload_id),
        "stitched_rows": stitched,
        "count": len(stitched),
    }


# ──────────────────────────────────────────────────────────────────────────────
# Main handler
# ──────────────────────────────────────────────────────────────────────────────

def save_supplementary_file_handler(
    supplementary_document_ids: Optional[list] = None,
    main_document_ids: Optional[list] = None,
    company_id: str = "",
    user_id: Optional[str] = None,
    supplementary_files: Optional[List[UploadFile]] = None,
):
    """Upload supplementary/stitching files and optionally call fn_perform_stitching.

    Workflow:
      1. Upload files → uploaded_file_details + raw_transaction_data (side='supplementary')
      2. If main_document_ids provided, call fn_perform_stitching for each
         main × supp combination
      3. Return stitch_results

    Returns:
      {"stitch_results": [...]} if main_document_ids given
      {"file_results": [...], "batch_no": "..."} otherwise
    """
    if supplementary_files is None:
        supplementary_files = []
    if not supplementary_document_ids:
        supplementary_document_ids = []
    if not main_document_ids:
        main_document_ids = []

    supp_ids = _normalize_list(supplementary_document_ids, [])
    main_ids = _normalize_list(main_document_ids, [])

    print(f"\n=== [SUP] HANDLER INPUT ===")
    print(f"  supplementary_document_ids: {supplementary_document_ids}")
    print(f"  main_document_ids: {main_document_ids}")
    print(f"  company_id: {company_id}")
    print(f"  user_id: {user_id}")
    print(f"  supplementary_files count: {len(supplementary_files) if supplementary_files else 0}")
    if supplementary_files:
        for f in supplementary_files:
            print(f"    file: {getattr(f, 'filename', '?')}")

    file_results = _save_supplementary_file(supp_ids, supplementary_files, user_id, company_id)
    if isinstance(file_results, JSONResponse):
        print(f"  [SUP] Upload returned error: {file_results.body}")
        return file_results

    print(f"\n=== [SUP] AFTER UPLOAD ===")
    print(f"  file_results type: {type(file_results)}")
    print(f"  file_results keys: {list(file_results.keys()) if isinstance(file_results, dict) else 'N/A'}")
    if isinstance(file_results, dict):
        print(f"  file_results['file_results']: {file_results.get('file_results')}")
        print(f"  file_results['batch_no']: {file_results.get('batch_no')}")

    # If no main document, return upload result
    if not main_ids:
        return file_results

    # Perform stitching
    stitch_results = []
    if file_results.get("file_results") and supp_ids:
        print(f"\n=== [SUP] STARTING STITCHING ===")
        print(f"  file_results is truthy: True")
        print(f"  supp_ids: {supp_ids}")

        # Build a mapping of document_id -> upload_id from file_results
        file_results_raw = file_results.get("file_results")
        if isinstance(file_results_raw, str):
            try:
                file_results_raw = json.loads(file_results_raw)
            except (json.JSONDecodeError, TypeError):
                file_results_raw = []
        if not isinstance(file_results_raw, list):
            file_results_raw = []

        doc_to_upload_id = {}
        for fr in file_results_raw:
            if isinstance(fr, dict):
                doc_id = str(fr.get("document_id", ""))
                up_id = str(fr.get("id", "")) or str(fr.get("upload_id", ""))
                if doc_id and up_id:
                    doc_to_upload_id[doc_id] = up_id

        conn = engine.raw_connection()
        try:
            for main_doc_id in main_ids:
                for supp_doc_id in supp_ids:
                    supp_upload_id = doc_to_upload_id.get(str(supp_doc_id), "")
                    print(f"\n  Calling fn_perform_stitching:")
                    print(f"    main_document_id: {main_doc_id}")
                    print(f"    supp_document_id: {supp_doc_id}")
                    print(f"    upload_id: {supp_upload_id}")
                    try:
                        stitch_result = fn_perform_stitching(
                            conn, main_doc_id, supp_doc_id, supp_upload_id
                        )
                        print(f"    fn_perform_stitching returned:")
                        print(f"      keys: {list(stitch_result.keys())}")
                        print(f"      count: {stitch_result.get('count')}")
                        print(f"      stitched_rows: {stitch_result.get('stitched_rows')}")
                        stitch_results.append(stitch_result)
                    except Exception as e:
                        print(f"    fn_perform_stitching EXCEPTION: {e}")
                        import traceback
                        traceback.print_exc()
                        stitch_results.append({
                            "main_document_id": str(main_doc_id),
                            "supplementary_document_id": str(supp_doc_id),
                            "error": str(e),
                        })
        finally:
            conn.close()
    else:
        print(f"\n=== [SUP] SKIPPING STITCHING ===")
        print(f"  file_results.get('file_results'): {file_results.get('file_results') if isinstance(file_results, dict) else 'N/A'}")
        print(f"  supp_ids: {supp_ids}")
        fr = file_results.get('file_results') if isinstance(file_results, dict) else None
        print(f"  condition (file_results.get('file_results') and supp_ids): {bool(fr and supp_ids)}")

    print(f"\n=== [SUP] FINAL RESULT ===")
    print(f"  stitch_results: {stitch_results}")

    return {"stitch_results": stitch_results}


def _save_supplementary_file(supplementary_document_ids, supplementary_files, user_id=None, company_id=None):
    """Upload stitching/supplementary files and insert into uploaded_file_details + raw_transaction_data.

    Each file is paired by index with a document_id.
    Validates columns against document_attributes before inserting.

    Returns: {"file_results": [...], "batch_no": "..."}
    """
    print(f"\n=== [_save_supplementary_file] ===")
    print(f"  document_ids: {supplementary_document_ids}")
    print(f"  file count: {len(supplementary_files) if supplementary_files else 0}")

    if not supplementary_files or all(not getattr(f, 'filename', None) for f in supplementary_files):
        return JSONResponse(status_code=400, content={"error": "At least one supplementary file must be uploaded"})
    if not supplementary_document_ids:
        return JSONResponse(status_code=400, content={"error": "supplementary_document_ids is required"})

    if isinstance(supplementary_document_ids, str):
        supplementary_document_ids = [supplementary_document_ids]
    if not isinstance(supplementary_document_ids, list):
        supplementary_document_ids = list(supplementary_document_ids)

    file_list = [f for f in supplementary_files if f and getattr(f, 'filename', None)] if supplementary_files else []

    if len(file_list) != len(supplementary_document_ids):
        return JSONResponse(
            status_code=400,
            content={"error": f"Number of files ({len(file_list)}) must match number of document_ids ({len(supplementary_document_ids)})"},
        )

    for doc_id in supplementary_document_ids:
        if not _is_valid_uuid(doc_id):
            return JSONResponse(status_code=400, content={"error": f"Invalid document_id format: {doc_id}"})

    # Compute checksums and check for duplicates before inserting
    try:
        conn = engine.raw_connection()
        try:
            # Compute checksums first
            file_checksums = []
            file_contents = []
            for upload_file in file_list:
                content = upload_file.file.read()
                upload_file.file.seek(0)
                file_checksums.append(_compute_checksum(content))
                file_contents.append(content)

            # Batch duplicate check
            if supplementary_document_ids:
                cur = conn.cursor()
                try:
                    placeholders = ",".join(["%s"] * len(supplementary_document_ids))
                    checksum_placeholders = ",".join(["%s"] * len(file_checksums))
                    cur.execute(
                        f"SELECT document_id, file_name, checksum FROM uploaded_file_details WHERE document_id IN ({placeholders}) AND side = 'supplementary' AND file_status = 'pending' AND checksum IN ({checksum_placeholders})",
                        supplementary_document_ids + file_checksums,
                    )
                    dup_rows = cur.fetchall()
                finally:
                    cur.close()

                # Build quick lookup of existing (doc_id, checksum) pairs
                existing_dups = {(str(r[0]), r[2]) for r in dup_rows}

                for doc_id, (upload_file, file_checksum) in zip(supplementary_document_ids, zip(file_list, file_checksums)):
                    filename = upload_file.filename or "unknown"

                    if (doc_id, file_checksum) in existing_dups:
                        # Find the existing file_name
                        existing_name = next((r[1] for r in dup_rows if str(r[0]) == doc_id and r[2] == file_checksum), "unknown")
                        return JSONResponse(
                            status_code=400,
                            content={
                                "error": f"Duplicate file: {filename}",
                                "duplicate_of": existing_name,
                                "file_checksum": file_checksum,
                            },
                        )
        finally:
            conn.close()
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)})

    # S3 setup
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

    # Parse each file, upload to S3, validate columns, collect raw_data
    files_payload = []
    try:
        conn = engine.raw_connection()
        try:
            for idx, upload_file in enumerate(file_list):
                doc_id = supplementary_document_ids[idx]
                filename = upload_file.filename or "unknown"
                content = upload_file.file.read()
                file_ext = os.path.splitext(filename)[1].lower()

                count, headers, datatypes, raw_rows = _parse_file_to_raw_data(content, file_ext)

                print(f"\n  [_save] Parsed file:")
                print(f"    file_name: {filename}")
                print(f"    headers: {headers[:5]}... (total {len(headers)})")
                print(f"    count: {count}")
                print(f"    raw_rows: {len(raw_rows)} items (first: row_num={raw_rows[0].get('row_num') if raw_rows else 'N/A'})")

                if count == 0 and not headers:
                    raise ValueError(f"No data extracted from file: {filename} (unsupported format or empty file)")

                s3_file_id = str(uuid_mod.uuid4())
                if s3_available and s3_client:
                    try:
                        s3_client.upload_fileobj(
                            Fileobj=BytesIO(content),
                            Bucket=s3_bucket,
                            Key=f"recon_uploads/{s3_file_id}",
                            ExtraArgs={"ContentType": upload_file.content_type or "application/octet-stream"}
                        )
                    except Exception:
                        pass

                _validate_supplementary_columns(conn, doc_id, headers)

                file_checksum = _compute_checksum(content)

                files_payload.append({
                    "document_id": str(uuid_mod.UUID(doc_id)),
                    "file_name": filename,
                    "file_format": file_ext or os.path.splitext(filename)[1],
                    "total_rows": count,
                    "total_file_id": s3_file_id,
                    "checksum": file_checksum,
                    "file_id": s3_file_id,
                    "file_checksum": file_checksum,
                    "detected_columns": [{"column_name": h, "datatype": datatypes.get(h, "text"), "display_order": i + 1, "action_key": False} for i, h in enumerate(headers)],
                    "raw_data": raw_rows,
                })
                print(f"    files_payload[{len(files_payload)-1}] built OK")
        finally:
            conn.close()
    except Exception as e:
        print(f"\n  [_save] EXCEPTION during parse: {e}")
        if isinstance(e, ValueError):
            return JSONResponse(status_code=400, content={"error": str(e)})
        return JSONResponse(status_code=400, content={"error": str(e)})

    if not files_payload:
        return JSONResponse(status_code=400, content={"error": "No valid files to process"})

    # Batch insert via SP
    try:
        conn = engine.raw_connection()
        try:
            result = fn_insert_supplementary_data(conn, files_payload, user_id, company_id)
            # Total amount / from date / to date were never filled for supplementary uploads.
            frs = result.get("file_results") if isinstance(result, dict) else None
            if isinstance(frs, str):
                try:
                    frs = json.loads(frs)
                except (json.JSONDecodeError, TypeError):
                    frs = []
            for fr in frs or []:
                if isinstance(fr, dict) and (fr.get("id") or fr.get("upload_id")) and fr.get("document_id"):
                    totals = _supplementary_totals(conn, fr.get("id") or fr.get("upload_id"), fr["document_id"])
                    for k, v in totals.items():
                        fr[k] = v.isoformat() if hasattr(v, "isoformat") else v
            if isinstance(result, dict) and frs is not None:
                result["file_results"] = frs
        finally:
            conn.close()
        return result
    except Exception as e:
        logger.error(f"[save_supplementary_file] ERROR: {e}", exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)})
