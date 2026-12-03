"""
Stored procedure wrappers — one SP per step.
No raw SQL in helpers. All DB ops through SPs.
"""

import json
import os
import uuid as uuid_mod
from datetime import datetime, date, time
from decimal import Decimal
from psycopg2.extras import Json
import psycopg2.extensions
from database import SessionLocal, UploadedFileDetails


# ─────────────────────────────────────────────────────────────────────────────
# JSON-safe helpers: convert DB row values to JSON-compatible types
# ─────────────────────────────────────────────────────────────────────────────

def _json_safe_value(val):
    """Convert a DB value to a JSON-serializable type."""
    if val is None:
        return None
    if isinstance(val, (datetime, date, time)):
        return val.isoformat()
    if isinstance(val, Decimal):
        return float(val)
    if isinstance(val, uuid_mod.UUID):
        return str(val)
    return val


def _json_safe_row_dict(cursor_desc, row):
    """Convert a DB row to a dict with JSON-safe values."""
    return {desc[0]: _json_safe_value(val) for desc, val in zip(cursor_desc, row)}


# Register UUID adapter so psycopg2 sends UUID values correctly
def adapt_uuid(uuid_val):
    if uuid_val is None:
        return None
    return psycopg2.extensions.new_type(
        psycopg2.extensions.UUID.ARRAY.cursor().description,
        lambda value, cur: value,
        str(uuid_val),
    )


def _register_uuid_adapter():
    """Register UUID adapter globally so str(uuid) is sent as UUID type."""
    try:
        psycopg2.extensions.register_adapter(uuid_mod.UUID, lambda u: u)
    except Exception:
        pass


# ============================================================
# ============================================================
# STEP 2: SaveReconType_DocumentDetails
# ============================================================
def _pg_array(items, is_uuid=False):
    """Convert Python list to PostgreSQL array literal: {val1,val2,val3}"""
    if not items:
        return None  # NULL = empty array in PG
    vals = []
    for item in items:
        if item is None or item == '':
            vals.append('NULL')
        elif is_uuid:
            vals.append(f'"{item}"')
        else:
            s = str(item).replace('\\', '\\\\').replace('"', '\\"')
            vals.append(f'"{s}"')
    return '{' + ','.join(vals) + '}'


def _build_jsonb_array(items):
    """Build a jsonb[] array string for PostgreSQL: {json1,json2,...}"""
    if not items:
        return None
    # Each element is: '{"key":"value"}'::jsonb
    jsonb_items = []
    for item in items:
        if isinstance(item, dict):
            s = json.dumps(item, separators=(',', ':'), default=str)
            # Escape single quotes for PG string literal
            s = s.replace("'", "''")
            jsonb_items.append(f"'{s}'::jsonb")
        else:
            jsonb_items.append(f"'{str(item)}'::jsonb")
    return "{%s}" % ",".join(jsonb_items)





SOURCE_TYPE_UUID = uuid_mod.UUID("ff8c117b-7a47-41ce-884b-86adec9f017f")
DEST_TYPE_UUID = uuid_mod.UUID("48610366-aff1-446d-b6a8-54487c44e310")


def _build_sp2_params_single_flag(side, files, company_id, user_id, batch_no, gl_code, category_id, group_id, recon_names=None, source_document_id=None, force_recon_flag=None):
    """Build the 24 param tuple for usp_upload_step2_details_upsert for one side.
    
    SP signature:
    p_document_ids uuid[], p_company_id uuid, p_document_names text[], p_gl_code_id uuid,
    p_recon_category_id uuid, p_side text, p_file_names text[], p_file_ids text[],
    p_file_formats text[], p_file_descriptions text[], p_file_passwords text[],
    p_checksums text[], p_batch_no text, p_gl_code text, p_mids text[],
    p_raw_data jsonb[], p_reconciliation_group_id uuid, p_reconciliation_names text[],
    p_created_by uuid, p_updated_by uuid, p_recon_flag boolean,
    p_source_document_id uuid, p_file_checksums text[], p_document_type_id uuid
    """

    p_document_ids = [f['document_id'] for f in files]
    p_document_names = [f.get('document_name') or f.get('file_name', '') for f in files]
    p_file_names = [f.get('file_name') or f['filename'] for f in files]
    p_file_ids = [f.get('s3_file_id', '') for f in files]
    p_file_formats = [f.get('file_type_ext', '') or os.path.splitext(f.get('file_name') or f['filename'])[1] for f in files]
    p_file_descriptions = [f.get('file_description') or f.get('description', '') for f in files]
    p_file_passwords = [f.get('file_password') or f.get('password', '') for f in files]
    p_checksums = [f['checksum'] for f in files]
    p_file_checksums = [f.get('file_checksum', f['checksum']) for f in files]

    # mids only apply to dest files; pad to match total file count
    all_mids_raw = [f.get('mid', '') for f in files]
    p_mids = []
    for m in all_mids_raw:
        try:
            uuid_mod.UUID(str(m))
            p_mids.append(str(m))
        except (ValueError, AttributeError):
            p_mids.append('')

    # Param 18: raw_data jsonb[] — wrap each dict with Json() so psycopg2 serialises as jsonb[]
    p_raw_data = [Json(f['raw_data']) for f in files]

    # Validate UUID params
    gl_code_id = None
    if gl_code:
        try:
            gl_code_id = str(uuid_mod.UUID(str(gl_code)))
        except (ValueError, AttributeError):
            gl_code_id = None

    category_uuid = None
    if category_id:
        try:
            category_uuid = str(uuid_mod.UUID(str(category_id)))
        except (ValueError, AttributeError):
            category_uuid = None

    group_uuid = None
    if group_id:
        try:
            group_uuid = str(uuid_mod.UUID(str(group_id)))
        except (ValueError, AttributeError):
            group_uuid = None

    user_uuid = None
    if user_id:
        try:
            user_uuid = str(uuid_mod.UUID(str(user_id)))
        except (ValueError, AttributeError):
            user_uuid = None

    source_doc_id_uuid = None
    if source_document_id:
        try:
            source_doc_id_uuid = str(uuid_mod.UUID(str(source_document_id)))
        except (ValueError, AttributeError):
            source_doc_id_uuid = None

    # Convert company_id to UUID if valid
    company_uuid = None
    if company_id:
        try:
            company_uuid = str(uuid_mod.UUID(str(company_id)))
        except (ValueError, AttributeError):
            company_uuid = None

    # No prepend — p_document_ids[i] maps 1:1 to files[i]. Source↔dest linking
    # uses param 23 (p_source_document_id) in reconciliation_master.
    # Param 24 (p_document_type_id) is set by SP based on p_side.

    # For single-file upload (no dest), recon_flag is True; otherwise use the first file's flag
    recon_flag = force_recon_flag if force_recon_flag is not None else (files[0].get('recon_flag', False) if files else False)

    return (
        _pg_array(p_document_ids, is_uuid=True),   # 01  p_document_ids uuid[]
        company_uuid,                                # 02  p_company_id uuid
        _pg_array(p_document_names),                 # 03  p_document_names text[]
        gl_code_id,                                  # 04  p_gl_code_id uuid
        category_uuid,                               # 05  p_recon_category_id uuid
        side,                                        # 06  p_side text
        _pg_array(p_file_names),                     # 07  p_file_names text[]
        _pg_array(p_file_ids),                       # 08  p_file_ids text[]
        _pg_array(p_file_formats),                   # 09  p_file_formats text[]
        _pg_array(p_file_descriptions),              # 10  p_file_descriptions text[]
        _pg_array(p_file_passwords),                 # 11  p_file_passwords text[]
        _pg_array(p_checksums),                      # 12  p_checksums text[]
        batch_no,                                    # 13  p_batch_no text
        str(gl_code_id) if gl_code_id else (gl_code or ''),  # 14  p_gl_code text
        _pg_array(p_mids),                           # 15  p_mids text[]
        p_raw_data,                                  # 16  p_raw_data jsonb[] (SQL literal)
        group_uuid,                                  # 17  p_reconciliation_group_id uuid
        _pg_array(recon_names or []),                  # 18  p_reconciliation_names text[]
        user_uuid,                                   # 19  p_created_by uuid
        user_uuid,                                   # 20  p_updated_by uuid
        recon_flag,                                  # 21  p_recon_flag boolean
        source_doc_id_uuid,                          # 22  p_source_document_id uuid
        _pg_array(p_file_checksums),                 # 23  p_file_checksums text[]
        SOURCE_TYPE_UUID if side.lower() == 'source' else DEST_TYPE_UUID,  # 24  p_document_type_id uuid
    )

def _excel_col_letter(i):
    """0 -> A, 25 -> Z, 26 -> AA."""
    out = ""
    i += 1
    while i:
        i, r = divmod(i - 1, 26)
        out = chr(65 + r) + out
    return out


def _letter_keyed_rows(cursor, rows):
    """Re-key each preview row's data_json by Excel column letter (A, B, C ...), in the
    file's column order (taken from the upload's row-0 `_headers`).

    The stored keys are whatever the parser picked as column names — Excel row 1 when it
    holds a title (e.g. "OSOURCE", "Unnamed: 1") or an auto-detected header — and the UI
    showed them as an extra "row 0". With letters the preview is the plain Excel grid; the
    user picks the header row in step 3, which renames the columns. Storage is unchanged.
    """
    if not rows:
        return rows
    order = {}
    for uid in {str(r.get("upload_id")) for r in rows if isinstance(r, dict)}:
        cursor.execute(
            "SELECT data_json -> '_headers' FROM raw_transaction_data WHERE upload_id = %s AND row_num = 0 LIMIT 1",
            (uid,),
        )
        h = cursor.fetchone()
        hdrs = h[0] if h else None
        if isinstance(hdrs, str):
            try:
                hdrs = json.loads(hdrs)
            except (ValueError, TypeError):
                hdrs = None
        order[uid] = list(hdrs) if isinstance(hdrs, list) else []
    out = []
    for r in rows:
        dj = r.get("data_json") if isinstance(r, dict) else None
        if isinstance(dj, str):
            try:
                dj = json.loads(dj)
            except (ValueError, TypeError):
                pass
        if not isinstance(dj, dict):
            out.append(r)
            continue
        cols = [c for c in order.get(str(r.get("upload_id")), []) if c in dj]
        cols += [c for c in dj if c not in cols]
        r = dict(r)
        r["data_json"] = {_excel_col_letter(i): dj[c] for i, c in enumerate(cols)}
        out.append(r)
    return out


def _order_upload_ids_like_documents(connection, result, ordered_doc_ids):
    """Put result["upload_ids"] in the same order as document_ids (source first, then dests).

    fn_get_upload_summary returns upload_ids in no fixed order, so callers that take
    upload_ids[0] as the source sometimes got a destination upload. Same ids, only reordered.
    """
    ids = result.get("upload_ids")
    if not isinstance(ids, list) or len(ids) < 2 or not ordered_doc_ids:
        return
    try:
        cur = connection.cursor()
        try:
            cur.execute(
                "SELECT id::text, document_id::text FROM uploaded_file_details WHERE id::text = ANY(%s)",
                ([str(i) for i in ids],),
            )
            doc_of = dict(cur.fetchall())
        finally:
            cur.close()
        pos = {str(d): n for n, d in enumerate(ordered_doc_ids)}
        result["upload_ids"] = sorted(ids, key=lambda u: pos.get(doc_of.get(str(u)), len(pos)))
    except Exception:
        import logging
        logging.getLogger(__name__).warning("[step2] could not order upload_ids; returned as the DB gave them", exc_info=True)


def usp_upload_step2_details_upsert(connection, payload):
    """ONE SP call per side: handles doc master, upload file, raw data, recon master, link uploads.
    
    SP signature (24 params):
    p_document_ids uuid[], p_company_id uuid, p_document_names text[], p_gl_code_id uuid,
    p_recon_category_id uuid, p_side text, p_file_names text[], p_file_ids text[],
    p_file_formats text[], p_file_descriptions text[], p_file_passwords text[],
    p_checksums text[], p_batch_no text, p_gl_code text, p_mids text[],
    p_raw_data jsonb[], p_reconciliation_group_id uuid, p_reconciliation_names text[],
    p_created_by uuid, p_updated_by uuid, p_recon_flag boolean,
    p_source_document_id uuid, p_file_checksums text[], p_document_type_id uuid
    """
    cursor = connection.cursor()
    try:
        source_files = payload.get('source_files', [])
        dest_files = payload.get('dest_files', [])
        
        company_id = payload.get('company_id', None)
        if company_id:
            try:
                company_id = str(uuid_mod.UUID(str(company_id)))
            except (ValueError, AttributeError):
                company_id = None
        user_id = payload.get('user_id')
        batch_no = payload.get('batch_no', '')
        gl_code = payload.get('gl_code')
        category_id = payload.get('category_id')
        group_id = payload.get('group_id')
        source_doc_id = payload.get('source_document_uuid')


        # Call SP for source files (save source data; skip reconciliation_master link when dest exists)
        source_document_uuid = None
        if source_files:
            src_recon_flag = None  # use default (True) for source-only mode
            src_source_doc_id = payload.get('source_document_uuid')
            if dest_files:
                src_recon_flag = False  # don't create reconciliation_master row
                src_source_doc_id = None  # no source→dest link from source side
            params_src = _build_sp2_params_single_flag(
                'source', source_files, company_id, user_id, batch_no,
                gl_code, category_id, group_id, payload.get('recon_names'),
                source_document_id=src_source_doc_id,
                force_recon_flag=src_recon_flag,
            )
            query = """CALL public.usp_upload_step2_details_upsert(
                %s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb[],%s,%s,%s,%s,%s,%s,%s,%s
            )"""
            cursor.execute(query, params_src)

        # Call SP once for dest files (handles src→dest linking in reconciliation_master)
        if dest_files:
            
            params_dst = _build_sp2_params_single_flag(
                'dest', dest_files, company_id, user_id, batch_no,
                gl_code, category_id, group_id, payload.get('recon_names'),
                source_document_id=payload.get('source_document_uuid')
            )
            query = """CALL public.usp_upload_step2_details_upsert(
                %s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb[],%s,%s,%s,%s,%s,%s,%s,%s
            )"""
            cursor.execute(query, params_dst)

        # Commit after SP calls
        connection.commit()

        # Save detected_columns from SP response
        batch_no = payload.get('batch_no')
        source_detected = payload.get('source_detected_columns', [])
        dest_detected = payload.get('dest_detected_columns', [])
        if (source_detected or dest_detected) and batch_no:
            cursor3 = connection.cursor()
            try:
                # Save source detected_columns
                if source_detected and source_files:
                    src_doc_id_for_update = source_files[0]['document_id']
                    cursor3.execute(
                        "UPDATE uploaded_file_details SET detected_columns = %s WHERE batch_no = %s AND side = 'source' AND document_id = %s",
                        (json.dumps(source_detected), batch_no, str(src_doc_id_for_update)),
                    )
                # Save dest detected_columns
                if dest_detected and dest_files:
                    from psycopg2.extras import execute_batch
                    dest_updates = []
                    for i, f in enumerate(dest_files):
                        if i < len(dest_detected):
                            dest_updates.append((json.dumps(dest_detected[i]), batch_no, str(f['document_id'])))
                    if dest_updates:
                        execute_batch(
                            cursor3,
                            "UPDATE uploaded_file_details SET detected_columns = %s WHERE batch_no = %s AND side = 'dest' AND document_id = %s",
                            dest_updates,
                            page_size=100
                        )
                connection.commit()
            finally:
                cursor3.close()

        # Commit before calling summary function so data is visible
        connection.commit()
        batch_no = payload.get('batch_no')
        nrows = payload.get('nrows', 10)
        if batch_no:
            cursor2 = connection.cursor()
            try:
                cursor2.execute("SELECT public.fn_get_upload_summary(%s, %s)", (batch_no, nrows))
                row = cursor2.fetchone()
                if row and row[0]:
                    result = row[0]
                    if isinstance(result, str):
                        result = json.loads(result)
                    if isinstance(result, dict):
                        # Filter out header metadata rows (row_num=0 with _headers key) from top/bottom arrays
                        # The DB function includes row 0 which is header metadata, not actual data rows
                        def _is_header_row(data_json):
                            """Check if a row's data_json looks like a header row (all key==value)."""
                            if not isinstance(data_json, dict):
                                return False
                            if not data_json:
                                return False
                            # Header row pattern: every value equals its key (e.g., "MID": "MID", "Date": "Date")
                            return all(str(val) == str(key) for key, val in data_json.items())

                        def _filter_header(rows):
                            if not rows or not isinstance(rows, list):
                                return rows
                            filtered = []
                            for r in rows:
                                if not isinstance(r, dict):
                                    filtered.append(r)
                                    continue
                                dj = r.get("data_json")
                                # Skip: metadata row (row_num=0 with _headers key)
                                if isinstance(dj, dict) and "_headers" in dj:
                                    continue
                                # Skip: rows marked as metadata/header/footer
                                if r.get("remarks") in ("metadata", "header", "footer_row"):
                                    continue
                                # Skip: rows where all key==value (the actual header row, e.g., "MID": "MID")
                                if _is_header_row(dj):
                                    continue
                                filtered.append(r)
                            return filtered

                        for key in ("source_top_nrows", "source_bottom_nrows", "dest_top_nrows", "dest_bottom_nrows"):
                            if key in result:
                                result[key] = _filter_header(result[key])

                        # Preview = the file's own rows from Excel row 1 (row_num = Excel row number),
                        # nothing skipped: the user picks the header / footer rows from this preview,
                        # so the header row (e.g. row 3) must be shown, not filtered out as
                        # "key == value". Row 0 (the parser's _headers metadata) is never included.
                        cursor3 = connection.cursor()
                        try:
                            # Get source/dest upload IDs in one query
                            cursor3.execute(
                                "SELECT id, side FROM uploaded_file_details WHERE batch_no = %s AND LOWER(side) IN ('source', 'dest')",
                                (batch_no,),
                            )
                            rows = cursor3.fetchall()
                            src_upload_ids = [str(r[0]) for r in rows if r[1] == 'source']
                            dst_upload_ids = [str(r[0]) for r in rows if r[1] == 'dest']

                            if src_upload_ids:
                                id_ph = ",".join(["%s"] * len(src_upload_ids))
                                cursor3.execute(
                                    f"SELECT * FROM raw_transaction_data WHERE upload_id IN ({id_ph}) AND row_num >= 1 AND (remarks IS NULL OR remarks = 'new') ORDER BY row_num LIMIT %s",
                                    src_upload_ids + [nrows],
                                )
                                src_top_raw = cursor3.fetchall()
                                src_top = [_json_safe_row_dict(cursor3.description, row) for row in src_top_raw]
                                result["source_top_nrows"] = _letter_keyed_rows(cursor3, src_top)

                                cursor3.execute(
                                    f"SELECT * FROM raw_transaction_data WHERE upload_id IN ({id_ph}) AND row_num >= 1 AND (remarks IS NULL OR remarks = 'new') ORDER BY row_num DESC LIMIT %s",
                                    src_upload_ids + [nrows],
                                )
                                src_bottom_raw = cursor3.fetchall()
                                src_bottom = [_json_safe_row_dict(cursor3.description, r) for r in src_bottom_raw]
                                result["source_bottom_nrows"] = _letter_keyed_rows(cursor3, list(reversed(src_bottom)))

                            if dst_upload_ids:
                                id_ph = ",".join(["%s"] * len(dst_upload_ids))
                                cursor3.execute(
                                    f"SELECT * FROM raw_transaction_data WHERE upload_id IN ({id_ph}) AND row_num >= 1 AND (remarks IS NULL OR remarks = 'new') ORDER BY row_num LIMIT %s",
                                    dst_upload_ids + [nrows],
                                )
                                dst_top_raw = cursor3.fetchall()
                                dst_top = [_json_safe_row_dict(cursor3.description, row) for row in dst_top_raw]
                                result["dest_top_nrows"] = _letter_keyed_rows(cursor3, dst_top)
                                cursor3.execute(
                                    f"SELECT * FROM raw_transaction_data WHERE upload_id IN ({id_ph}) AND row_num >= 1 AND (remarks IS NULL OR remarks = 'new') ORDER BY row_num DESC LIMIT %s",
                                    dst_upload_ids + [nrows],
                                )
                                dst_bottom_raw = cursor3.fetchall()
                                dst_bottom = [_json_safe_row_dict(cursor3.description, r) for r in dst_bottom_raw]
                                result["dest_bottom_nrows"] = _letter_keyed_rows(cursor3, list(reversed(dst_bottom)))

                        finally:
                            cursor3.close()

                        # Extract source doc id
                        if source_files:
                            src_doc_id = source_files[0]["document_id"]
                        # Backward compat: add s3_file_id as first element of s3_file_ids list
                        if "s3_file_ids" in result and result["s3_file_ids"]:
                            result["s3_file_id"] = result["s3_file_ids"][0] if isinstance(result["s3_file_ids"], list) else result["s3_file_ids"]
                        # Extract source_upload_id from source_top_nrows if present
                        src_upload_id = None
                        if "source_top_nrows" in result and result["source_top_nrows"]:
                            src_upload_id = result["source_top_nrows"][0].get("upload_id")
                        if not src_upload_id and source_files:
                            # Try to look it up from DB
                            db = SessionLocal()
                            try:
                                rec = db.query(UploadedFileDetails).filter(
                                    UploadedFileDetails.document_id == uuid_mod.UUID(src_doc_id),
                                    UploadedFileDetails.side == "source",
                                ).first()
                                if rec:
                                    src_upload_id = str(rec.id)
                                    # Fallback: if SP returned empty source_top_nrows but we have an upload_id,
                                    # the SP may have skipped source raw data when recon_flag=False for
                                    # existing source documents. Insert raw rows from parsed file data.
                                    if not result.get("source_top_nrows") and src_upload_id and source_files:
                                        from psycopg2.extras import execute_values
                                        raw_data = source_files[0].get("raw_data", [])
                                        if raw_data:
                                            cursor4 = connection.cursor()
                                            try:
                                                insert_sql = """
                                                    INSERT INTO raw_transaction_data (upload_id, row_num, remarks, data_json, row_checksum)
                                                    VALUES %s
                                                """
                                                values = [
                                                    (src_upload_id, row["row_num"], row.get("remarks", "new"),
                                                     json.dumps(row.get("data_json", {})),
                                                     row.get("row_checksum", ""))
                                                    for row in raw_data
                                                ]
                                                execute_values(cursor4, insert_sql, values, page_size=1000)
                                                connection.commit()
                                                # Now fetch the top rows
                                                cursor4.execute(
                                                    f"SELECT * FROM raw_transaction_data WHERE upload_id = %s AND row_num >= 1 AND (remarks IS NULL OR remarks = 'new') ORDER BY row_num LIMIT %s",
                                                    (src_upload_id, nrows),
                                                )
                                                src_top_raw = cursor4.fetchall()
                                                src_top = [_json_safe_row_dict(cursor4.description, row) for row in src_top_raw]
                                                result["source_top_nrows"] = _letter_keyed_rows(cursor4, src_top)
                                            finally:
                                                cursor4.close()
                            finally:
                                db.close()
                        if src_upload_id:
                            result["source_upload_id"] = src_upload_id
                        result["source_document_id"] = src_doc_id if source_files else None
                        # Ensure correct order: source first, then dest
                        ordered_doc_ids = [src_doc_id] if source_files else []
                        if dest_files:
                            ordered_doc_ids.extend([f["document_id"] for f in dest_files])
                        result["document_ids"] = ordered_doc_ids
                        _order_upload_ids_like_documents(connection, result, ordered_doc_ids)
                    result["document_ids"] = ordered_doc_ids
                    return result

            finally:
                cursor2.close()
    except Exception:
        cursor.close()
        raise
    cursor.close()
    
    # Merge result with source/dest upload IDs
    source_files = payload.get('source_files', [])
    dest_files = payload.get('dest_files', [])
    all_doc_ids = ([f['document_id'] for f in source_files] +
                   [f['document_id'] for f in dest_files])
    if isinstance(result, dict):
        result["document_ids"] = all_doc_ids
        return result
    return {"document_ids": all_doc_ids, "message": "Upload successful"}


# ============================================================
# STEP 3: SaveDocumentHeaderFooter_FileTraining
# ============================================================
def usp_upload_file_configuration_upsert(connection, document_id, upload_id, header_row, footer_row, sheet, detected_columns, updated_by):
    """ONE SP: updates header_row, footer_row, sheet, detected_columns on document_master and uploaded_file_details.
    
    SP is a PROCEDURE, so we use CALL.
    """
    cursor = connection.cursor()
    try:
        cursor.execute(
            "CALL public.usp_upload_file_configuration_upsert(%s, %s, %s, %s, %s, %s, %s)",
            (
                str(document_id),
                str(upload_id) if upload_id else None,
                header_row if header_row is not None else None,
                footer_row if footer_row is not None else None,
                sheet,
                json.dumps(detected_columns) if detected_columns else None,
                str(updated_by) if updated_by else None,
            )
        )
    finally:
        cursor.close()

# ============================================================
# STEP 4: ConvertComputedColumnData
# ============================================================
def usp_upload_column_mapping_upsert(connection, payload):
    """Wrapper for SP: usp_upload_column_mapping_upsert (11 params, nested mapping_data format).
    
    SP signature:
    IN p_source_upload_id uuid, IN p_dest_upload_id uuid, IN p_mapping_data jsonb,
    IN p_source_date_format text, IN p_dest_date_format text,
    IN p_source_header_row_num integer, IN p_dest_header_row_num integer,
    IN p_recon_type_id uuid, IN p_created_by uuid, IN p_updated_by uuid,
    INOUT p_mapping_id uuid
    """
    src_upload = str(payload["source_upload_id"])
    dst_upload = str(payload["dest_upload_id"])
    mapping_data = Json(payload["mapping_data"])
    src_date_fmt = payload.get("source_date_format")
    dst_date_fmt = payload.get("dest_date_format")
    src_hdr = payload.get("source_header_row_num")
    dst_hdr = payload.get("dest_header_row_num")
    recon_type = None
    if payload.get("recon_type_id"):
        try:
            recon_type = str(uuid_mod.UUID(str(payload["recon_type_id"])))
        except (ValueError, AttributeError):
            recon_type = None
    created_by = None
    if payload.get("user_id"):
        try:
            created_by = str(uuid_mod.UUID(str(payload["user_id"])))
        except (ValueError, AttributeError):
            created_by = None
    updated_by = created_by

    cursor = connection.cursor()
    try:
        cursor.execute(
            "CALL public.usp_upload_column_mapping_upsert(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (
                src_upload,
                dst_upload,
                mapping_data,
                src_date_fmt,
                dst_date_fmt,
                src_hdr,
                dst_hdr,
                recon_type,
                created_by,
                updated_by,
                None,  # p_mapping_id INOUT
            )
        )
        return {"message": "Column mapping upsert called"}
    finally:
        cursor.close()


# ============================================================
# STEP 5: ValidateData
# ============================================================
def _purge_header_footer_rows(connection, upload_id):
    """Delete header (row_num=0) and footer (remarks='footer_row') rows from raw_transaction_data
    so they cannot be committed to unreconcile_transactions by any SP.
    """
    try:
        cursor = connection.cursor()
        cursor.execute(
            "DELETE FROM raw_transaction_data WHERE upload_id = %s AND (row_num = 0 OR remarks = 'footer_row')",
            (str(upload_id),),
        )
        cursor.close()
        connection.commit()
        return cursor.rowcount if hasattr(cursor, 'rowcount') and cursor.rowcount else 0
    except Exception:
        try:
            connection.rollback()
        except Exception:
            pass
        return 0


def fn_upload_run_validation(connection, payload):
    """Wrapper for DB team's SP: fn_upload_run_validation(p_upload_id UUID, p_side TEXT, p_user_id UUID)
    
    SP signature: 3 input params
    Returns TABLE (p_invalid_count int, p_duplicate_from_db int, p_duplicate_from_file int)
    
    SP logic:
    1. Mark header rows → 'header_row'
    2. Mark duplicates from DB → 'duplicate_from_db'
    3. Mark rows with NULL amount/datetime → 'Invalid'
    4. If ALL valid → auto-commit to unreconcile_transactions
    """
    cursor = connection.cursor()
    try:
        query = """SELECT * FROM public.fn_upload_run_validation(%s, %s, %s)"""
        _purge_header_footer_rows(connection, payload["upload_id"])
        cursor.execute(query, (str(payload["upload_id"]), payload["side"], str(payload.get("user_id")) if payload.get("user_id") else None))
        row = cursor.fetchone()
        if row:
            return {
                "upload_id": str(payload["upload_id"]),
                "side": payload["side"],
                "invalid_count": int(row[0]) if row[0] else 0,
                "duplicate_from_db": int(row[1]) if row[1] else 0,
                "duplicate_from_file": int(row[2]) if row[2] else 0,
                "all_valid": False,
                "committed": False,
                "message": "",
                "total_count": 0,
                "valid_count": 0,
            }
        return {
            "upload_id": str(payload["upload_id"]),
            "side": payload["side"],
            "invalid_count": 0,
            "duplicate_from_db": 0,
            "duplicate_from_file": 0,
            "all_valid": False,
            "committed": False,
            "message": "Unknown error",
            "total_count": 0,
            "valid_count": 0,
        }
    finally:
        cursor.close()


# ============================================================
# STEP 5.5: CommitData
# ============================================================
def SP_COMMIT_VALID_RECORDS(connection, document_id, user_id):
    """ONE SP: moves valid records from raw_transaction_data → unreconcile_transactions."""
    cursor = connection.cursor()
    _purge_header_footer_rows(connection, document_id)
    try:
        query = """SELECT * FROM public.SP_COMMIT_VALID_RECORDS(%s::uuid, %s::uuid)"""
        cursor.execute(query, (str(document_id), str(user_id) if user_id else None))
        row = cursor.fetchone()
    finally:
        cursor.close()
    if row:
        return {"document_id": document_id, "records_moved": int(row[0] or 0),
                "amount_sum": float(row[1]) if row[1] else 0.0, "upload_ids": row[2] or []}
    return {"document_id": document_id, "records_moved": 0, "amount_sum": 0.0, "upload_ids": []}


# ============================================================
# STEP 5.7: CommitAllRecords (valid + invalid)
# ============================================================
def SP_COMMIT_ALL_RECORDS(connection, upload_id, user_id):
    """ONE SP: moves ALL data rows from raw_transaction_data → unreconcile_transactions by upload_id."""
    cursor = connection.cursor()
    query = """SELECT * FROM public.SP_COMMIT_ALL_RECORDS(%s::uuid, %s::uuid)"""
    cursor.execute(query, (str(upload_id), str(user_id) if user_id else None))
    row = cursor.fetchone()
    cursor.close()
    if row:
        return {"upload_id": upload_id, "records_moved": int(row[0] or 0),
                "amount_sum": float(row[1]) if row[1] else 0.0, "upload_ids": row[2] or []}
    return {"upload_id": upload_id, "records_moved": 0, "amount_sum": 0.0, "upload_ids": []}


# ============================================================
# STEP 5.6: RejectData
# ============================================================
def SP_REJECT_ALL_RECORDS(connection, document_id, user_id):
    """ONE SP: deletes all raw_transaction_data, returns upload IDs."""
    cursor = connection.cursor()
    query = """SELECT * FROM public.SP_REJECT_ALL_RECORDS(%s::uuid, %s::uuid)"""
    cursor.execute(query, (str(document_id), str(user_id) if user_id else None))
    row = cursor.fetchone()
    cursor.close()
    if row:
        return {"document_id": document_id, "records_deleted": int(row[0] or 0),
                "upload_ids": row[1] or []}
    return {"document_id": document_id, "records_deleted": 0, "upload_ids": []}


# ============================================================
# STEP 6: GetRulesForDocument (used by reconcile)
# ============================================================
def fn_rules_by_source_document_get(connection, source_document_id):
    """ONE SP: fetches all active rules for a source document, ordered by rule_order."""
    cursor = connection.cursor()
    try:
        query = """SELECT * FROM public.fn_rules_by_source_document_get(%s::uuid)"""
        cursor.execute(query, (str(source_document_id),))
        return cursor.fetchall()
    finally:
        cursor.close()


def fn_column_names_by_source_document_get(connection, source_upload_id, dest_upload_id, column_ids):
    """SP: resolves column UUIDs → column_names grouped by side.
    
    Returns TABLE (column_id uuid, column_name text, is_source boolean)
    """
    if not column_ids:
        return []
    cursor = connection.cursor()
    query = """SELECT * FROM public.fn_column_names_by_source_document_get(%s::uuid, %s::uuid, %s::uuid[])"""
    cursor.execute(query, (
        str(source_upload_id) if source_upload_id else None,
        str(dest_upload_id) if dest_upload_id else None,
        _pg_array(column_ids, is_uuid=True),
    ))
    rows = cursor.fetchall()
    cursor.close()
    return rows


# ============================================================
# STEP 6B: Persist Match Results
# ============================================================
def SP_PERSIST_MATCH_RESULTS(connection, source_document_id, dest_document_id, matched_pairs, consumed_ids, company_id=None, created_by=None, recon_status=0):
    """SP: inserts matched pairs into reconcile_transactions and deletes consumed rows from unreconcile_transactions.
    
    matched_pairs: list of dicts with keys:
      record_id, side, amount, datetime, references, batch_no, file_id, match_remark,
      company_id, created_by, match_rule_id, remaining_columns, checksum
    
    consumed_ids: list of unreconcile_transactions.id UUIDs to delete
    
    Returns TABLE (records_inserted int, records_deleted int)
    """
    cursor = connection.cursor()
    
    # Pass JSON array directly via Json() adapter
    from psycopg2.extras import Json as JsonAdapter
    json_pairs = JsonAdapter(matched_pairs) if matched_pairs else None
    
    # Build array of consumed IDs
    consumed_ids_pg = _pg_array(consumed_ids, is_uuid=True) if consumed_ids else None
    
    query = """SELECT * FROM public.SP_PERSIST_MATCH_RESULTS(
        %s::uuid, %s::uuid, %s, %s::uuid[], %s::uuid, %s::uuid, %s
    )"""
    if json_pairs:
        cursor.execute(query, (
            str(source_document_id),
            str(dest_document_id),
            json_pairs,
            consumed_ids_pg,
            str(company_id) if company_id else None,
            str(created_by) if created_by else None,
            recon_status,
        ))
    else:
        cursor.execute(query, (
            str(source_document_id),
            str(dest_document_id),
            '[]',
            consumed_ids_pg,
            str(company_id) if company_id else None,
            str(created_by) if created_by else None,
            recon_status,
        ))
    row = cursor.fetchone()
    cursor.close()
    if row:
        return {
            "records_inserted": int(row[0] or 0),
            "records_deleted": int(row[1] or 0),
        }
    return {"records_inserted": 0, "records_deleted": 0}

