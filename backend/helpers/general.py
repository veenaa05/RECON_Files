import json
import os
import uuid as uuid_mod
import pandas as pd
from datetime import datetime

from database import SessionLocal, ReconciledRecord, UnreconciledRecord
from helpers.reconcile import _dry_run_cache


def health():
    result = {
        "status": "ok",
        "fastapi": "available",
        "postgres": "connected",
        "tables_checked": 0,
        "missing_tables": [],
    }
    try:
        db = SessionLocal()
        try:
            from sqlalchemy import text
            tables = db.execute(text(
                "SELECT tablename FROM pg_tables WHERE schemaname = 'public'"
            )).fetchall()
            table_names = {t[0] for t in tables}
            known_tables = {"uploaded_file_details", "unreconcile_transactions", "reconcile_transactions", "exclude_transactions", "document_column_mapping"}
            missing = known_tables - table_names
            result["tables_checked"] = len(table_names)
            result["missing_tables"] = list(missing) if missing else []
            result["status"] = "healthy" if not missing else "degraded"
        finally:
            db.close()
    except Exception as e:
        result["status"] = "unhealthy"
        result["postgres"] = "error"
        result["error"] = str(e)
    return result


def _parse_json_references(val):
    """Parse references JSON column (stored as JSON object or array) into a string."""
    if not val:
        return ""
    try:
        if isinstance(val, str):
            parsed = json.loads(val)
            if isinstance(parsed, dict):
                return json.dumps(parsed, indent=2, default=str)
            if isinstance(parsed, list):
                return ", ".join(str(v) for v in parsed)
            return str(parsed)
    except (json.JSONDecodeError, TypeError):
        pass
    return str(val)


def _parse_remaining_columns(val):
    """Parse remaining_columns JSON column."""
    if not val:
        return ""
    try:
        if isinstance(val, str):
            return json.dumps(json.loads(val), indent=2, default=str)
        return json.dumps(val, indent=2, default=str)
    except (json.JSONDecodeError, TypeError):
        pass
    return str(val)


def _parse_json_to_dict(val):
    """Parse a JSON column into a plain dict for key lookup."""
    if not val:
        return {}
    try:
        if isinstance(val, str):
            parsed = json.loads(val)
            return parsed if isinstance(parsed, dict) else {}
        return val if isinstance(val, dict) else {}
    except (json.JSONDecodeError, TypeError):
        return {}


def _get_doc_name(db, doc_id):
    """Look up a document name by ID."""
    try:
        from database import DocumentMaster
        doc = db.query(DocumentMaster).filter(DocumentMaster.id == doc_id).first()
        return doc.document_name if doc else ""
    except Exception:
        return ""


def download_recon_excel(document_id: str, run_id: str = None):
    """Generate Excel with reconciled, unreconciled, and summary sheets."""
    try:
        doc_uuid = uuid_mod.UUID(document_id)
    except Exception:
        import traceback
        raise ValueError(f"Invalid document_id format: {document_id} (type={type(document_id).__name__})\n{traceback.format_exc()}")

    # Resolve dry-run data from run_id
    dry_run_rows = []
    if run_id and run_id in _dry_run_cache:
        dry_run_rows = _dry_run_cache[run_id].get("src_matched", []) + _dry_run_cache[run_id].get("dst_matched", [])

    db = SessionLocal()
    try:
        BASE_DIR = os.path.dirname(os.path.abspath(__file__))
        ROOT_DIR = os.path.dirname(BASE_DIR)
        DOWNLOAD_DIR = os.path.join(ROOT_DIR, "downloads")
        os.makedirs(DOWNLOAD_DIR, exist_ok=True)

        from database import DocumentMaster

        # Fetch both reconciled and unreconciled first (needed for doc name cache and summary)
        reconciled = db.query(ReconciledRecord).filter(
            ReconciledRecord.document_id == doc_uuid
        ).all()

        unreconciled = db.query(UnreconciledRecord).filter(
            UnreconciledRecord.document_id == doc_uuid
        ).all()

        # Build doc name cache in one query (batch N+1 fix)
        doc_ids = set()
        for r in reconciled:
            if r.document_id:
                doc_ids.add(r.document_id)
        for u in unreconciled:
            if u.document_id:
                doc_ids.add(u.document_id)
        doc_name_cache = {}
        if doc_ids:
            for d in db.query(DocumentMaster.id, DocumentMaster.document_name).filter(DocumentMaster.id.in_(list(doc_ids))):
                doc_name_cache[d.id] = d.document_name

        # Top-level doc name (the reconciliation's document)
        doc_name = doc_name_cache.get(doc_uuid, "") or _get_doc_name(db, doc_uuid) or "reconciliation"
        now = datetime.now().strftime("%Y%m%d_%H%M%S")
        filename = f"{doc_name}_recon_{now}.xlsx"
        path = os.path.join(DOWNLOAD_DIR, filename)

        rec_rows = []
        for r in reconciled:
            rc = _parse_remaining_columns(r.remaining_columns)
            rc_dict = _parse_json_to_dict(r.remaining_columns)
            rec_rows.append({
                "Transaction Date": r.transaction_date.strftime("%Y-%m-%d %H:%M") if r.transaction_date else "",
                "Transaction Amount": float(r.transaction_amount) if r.transaction_amount else "",
                "References": _parse_json_references(r.references),
                "Batch No": r.batch_no or "",
                "File ID": r.file_id or "",
                "Match ID": r.match_id or "",
                "Match Remark": r.match_remark or "",
                "Recon Status": r.recon_status or "",
                "Document Name": doc_name_cache.get(r.document_id, "") if r.document_id else "",
                "Remaining Columns": rc,
                "Txn_ID": rc_dict.get("Txn_ID", ""),
                "Bank_Ref_ID": rc_dict.get("Bank_Ref_ID", ""),
            })

        unrecon_rows = []
        for u in unreconciled:
            rc = _parse_remaining_columns(u.remaining_columns)
            rc_dict = _parse_json_to_dict(u.remaining_columns)
            unrecon_rows.append({
                "Transaction Date": u.transaction_date.strftime("%Y-%m-%d %H:%M") if u.transaction_date else "",
                "Transaction Amount": float(u.transaction_amount) if u.transaction_amount else "",
                "References": _parse_json_references(u.references),
                "Batch No": u.batch_no or "",
                "File ID": u.file_id or "",
                "Recon Status": u.recon_status or "",
                "Remarks": u.remarks or "",
                "Document Name": doc_name_cache.get(u.document_id, "") if u.document_id else "",
                "Remaining Columns": rc,
                "Txn_ID": rc_dict.get("Txn_ID", ""),
                "Bank_Ref_ID": rc_dict.get("Bank_Ref_ID", ""),
            })

        # ── Dry-run matched rows (already resolved above from cache) ──
        # dry_run_rows is already set from _dry_run_cache

        # ── Summary ──
        total_reconciled = len(reconciled) + len(dry_run_rows)
        total_unreconciled = len(unreconciled)

        summary_data = {
            "Metric": [
                "Total Reconciled (DB)",
                "Total Reconciled (Dry Run)",
                "Total Unreconciled",
                "Reconciliation Rate",
                "Total Amount Reconciled (DB)",
                "Total Amount Reconciled (Dry Run)",
                "Total Amount Unreconciled",
            ],
            "Value": [
                len(reconciled),
                len(dry_run_rows),
                total_unreconciled,
                f"{total_reconciled/(total_reconciled+total_unreconciled)*100:.2f}%" if (total_reconciled+total_unreconciled) > 0 else "N/A",
                sum(float(r.transaction_amount) for r in reconciled if r.transaction_amount) or "",
                sum(float(r.get("amount", 0)) for r in dry_run_rows) or "",
                sum(float(u.transaction_amount) for u in unreconciled if u.transaction_amount) or "",
            ],
        }

        # ── Write Excel ──
        sheets = {}
        if rec_rows:
            sheets["Reconciled (DB)"] = pd.DataFrame(rec_rows)
        if unrecon_rows:
            sheets["Unreconciled (DB)"] = pd.DataFrame(unrecon_rows)
        if dry_run_rows:
            sheets["Reconciled (Dry Run)"] = pd.DataFrame(dry_run_rows)
        if not sheets:
            sheets["Reconciled (DB)"] = pd.DataFrame(columns=["Empty", "No matching records"])
            sheets["Unreconciled (DB)"] = pd.DataFrame(columns=["Empty", "No matching records"])
            sheets["Reconciled (Dry Run)"] = pd.DataFrame(columns=["Empty", "No matching records"])

        with pd.ExcelWriter(path, engine="openpyxl", mode="w") as writer:
            for sheet_name, df in sheets.items():
                df.to_excel(writer, sheet_name=sheet_name[:31], index=False)
            pd.DataFrame(summary_data).to_excel(writer, sheet_name="Summary", index=False)
        del writer

        return path

    finally:
        db.close()
