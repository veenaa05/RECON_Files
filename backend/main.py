import sys
import os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import json
import logging
import os
import uuid
import asyncio
from datetime import datetime
from dotenv import load_dotenv
from typing import List, Optional, Any, Union
from fastapi import FastAPI, UploadFile, File, Form, BackgroundTasks, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, FileResponse, StreamingResponse
from fastapi.encoders import jsonable_encoder
from sqlalchemy import text

load_dotenv()

# ─────────────────────────────────────────────────────────────────────────────
# Logging
# ─────────────────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

# ─────────────────────────────────────────────────────────────────────────────
# Paths
# ─────────────────────────────────────────────────────────────────────────────
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
ROOT_DIR = os.path.dirname(BASE_DIR)

if not os.environ.get("API_KEY"):
    load_dotenv(os.path.join(BASE_DIR, ".env"))
ROOT_PATH = os.getenv("API_ROOT_PATH", "/ONEX_RECON_2.0")
UPLOAD_DIR = os.path.join(ROOT_DIR, "uploads")
DOWNLOAD_DIR = os.path.join(ROOT_DIR, "downloads")
os.makedirs(UPLOAD_DIR, exist_ok=True)
os.makedirs(DOWNLOAD_DIR, exist_ok=True)

# ─────────────────────────────────────────────────────────────────────────────
# App
# ─────────────────────────────────────────────────────────────────────────────
app = FastAPI(title="Recon 2.0 API", root_path=ROOT_PATH, redoc_url="/redoc", docs_url="/docs")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# ─────────────────────────────────────────────────────────────────────────────
# Import endpoint functions
# ─────────────────────────────────────────────────────────────────────────────
from ReconciliationGroup import create_reconciliation_group
from helpers.read_sheets import read_sheets
from helpers.upload import (
    save_recon_type_document_details,
    save_document_header_footer_file_training,
)
from helpers.datatype import convert_computed_column_data
from helpers.validate import validate_data
from helpers.endpoints import (
    commit_data,
    commit_all_data,
    reject_data,
    get_header_details,
    websocket_endpoint,
)
from helpers.reconcile import test_auto_recon, auto_recon_db, build_dry_run_excel
from helpers.ws_manager import manager, startup_event
from helpers.general import health, download_recon_excel

# ─────────────────────────────────────────────────────────────────────────────
# WebSocket startup
# ─────────────────────────────────────────────────────────────────────────────
@app.on_event("startup")
def _startup():
    startup_event()

# ─────────────────────────────────────────────────────────────────────────────
# Health
# ─────────────────────────────────────────────────────────────────────────────
@app.get("/health")
def _health():
    return jsonable_encoder(health())

# ─────────────────────────────────────────────────────────────────────────────
# Step 1: SaveReconGroupMaster
# ─────────────────────────────────────────────────────────────────────────────
@app.post("/save-recon-group-master")
def _save_recon_group_master(
    company_id: Optional[str] = Form(None),
    name: str = Form(...),
    frequency: Optional[str] = Form(None),
    description: Optional[str] = Form(None),
    created_by: Optional[str] = Form(None),
    updated_by: Optional[str] = Form(None),
    recon_category_id: Optional[str] = Form(None),
    is_active: bool = Form(True),
):
    return jsonable_encoder(create_reconciliation_group(
        company_id=company_id,
        name=name,
        frequency=frequency,
        description=description,
        created_by=created_by,
        updated_by=updated_by,
        recon_category_id=recon_category_id,
        is_active=is_active,
    ))

# ─────────────────────────────────────────────────────────────────────────────
# Step 2A: Read_sheet_names
# ─────────────────────────────────────────────────────────────────────────────
@app.post("/read-sheet-names")
async def _read_sheet_names(file: UploadFile = File(...)):
    try:
        return await read_sheets(file)
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)})

# ─────────────────────────────────────────────────────────────────────────────
# Step 2: SaveReconType_DocumentDetails
# ─────────────────────────────────────────────────────────────────────────────
@app.post("/save-recon-type-document-details")
async def _save_recon_type_doc_details(
    background_tasks: BackgroundTasks,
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
    dest_files: List[UploadFile] = File(default=[]),
    gl_code: Optional[str] = Form(None),
    category_id: Optional[str] = Form(None),
    reconciliation_group_id: Optional[str] = Form(None),
    nrows: int = Form(default=5),
    source_sheet_name: Optional[str] = Form(None),
    dest_sheet_names: Optional[str] = Form(None),
):
    # Clean up dest file list
    dst_files = [f for f in dest_files if f and getattr(f, 'filename', None)] if dest_files else []
    
    # Only allow: (single source + multiple dests), (source only), (dests only)
    if source_file and dst_files:
        # Single source + multiple dests — valid
        pass
    elif source_file and not dst_files:
        # Source only — valid
        pass
    elif not source_file and dst_files:
        # Dest only — needs source_document_id to link back
        if not source_document_id:
            return {"status_code": 400, "error": "source_document_id is required when uploading only destination files"}
        pass
    else:
        return {"status_code": 400, "error": "At least one file (source or destination) must be uploaded"}
    
    # Enforce: source is always single (first file from form param)
    
    return jsonable_encoder(save_recon_type_document_details(
        background_tasks,
        source_document_id, company_id, user_id,
        source_document_name, source_file_description, source_file_password, source_file,
        dest_document_ids, dest_document_names, dest_file_descriptions, dest_file_passwords,
        dest_mids, dst_files,
        gl_code, category_id, reconciliation_group_id, nrows,
        source_sheet_name, dest_sheet_names,
    ))

# ─────────────────────────────────────────────────────────────────────────────
# Step 3: SaveDocumentHeaderFooter_FileTraining
# ─────────────────────────────────────────────────────────────────────────────
@app.post("/save-document-header-footer-file-training")
async def _save_doc_header_footer(
    background_tasks: BackgroundTasks,
    document_id: str = Form(...),
    user_id: str = Form(None),
    header_row: Optional[int] = Form(None),
    footer_row: Optional[int] = Form(None),
    sheet: Optional[str] = Form(None),
):
    return jsonable_encoder(save_document_header_footer_file_training(
        background_tasks, document_id, user_id, header_row, footer_row, sheet
    ))

# ─────────────────────────────────────────────────────────────────────────────
# Step 4: ConvertComputedColumnData
# ─────────────────────────────────────────────────────────────────────────────
@app.post("/convert-computed-column-data")
def _convert_computed_column_data(
    source_upload_id: str = Form(...),
    dest_upload_ids: str = Form(""),
    recon_type_id: str = Form(...),
    source_columns: str = Form(None),
    dest_columns: str = Form(None),
    columns: str = Form(None),
    nrows: int = Form(5),
    user_id: str = Form(None),
    existing_upload: str = Form("N"),
):
    if columns and not source_columns:
        src_cols = columns
        dst_cols = dest_columns if dest_columns not in (None, "") else "[]"
    elif source_columns or dest_columns:
        src_cols = source_columns if source_columns not in (None, "") else "[]"
        dst_cols = dest_columns if dest_columns not in (None, "") else "[]"
    else:
        src_cols = columns or "[]"
        dst_cols = dest_columns if dest_columns not in (None, "") else "[]"
    return jsonable_encoder(convert_computed_column_data(
        source_upload_id=source_upload_id,
        dest_upload_ids=dest_upload_ids,
        recon_type_id=recon_type_id,
        source_columns=src_cols,
        dest_columns=dst_cols,
        nrows=nrows,
        user_id=user_id,
        existing_upload=existing_upload,
    ))

# ─────────────────────────────────────────────────────────────────────────────
# Step 5: ValidateData
# ─────────────────────────────────────────────────────────────────────────────
@app.post("/validate-data")
def _validate_data(
    upload_id: str = Form(...),
    user_id: str = Form(None),
):
    return jsonable_encoder(validate_data(upload_id, user_id))

# ─────────────────────────────────────────────────────────────────────────────
# Step 5.5: CommitData
# ─────────────────────────────────────────────────────────────────────────────
@app.post("/commit-data")
def _commit_data(
    document_id: str = Form(...),
    company_id: str = Form(...),
    user_id: str = Form(...),
):
    return jsonable_encoder(commit_data(document_id, company_id, user_id))

# ─────────────────────────────────────────────────────────────────────────────
# Step 5.6: RejectData
# ─────────────────────────────────────────────────────────────────────────────
@app.post("/reject-data")
def _reject_data(
    document_id: str = Form(...),
    company_id: str = Form(...),
    user_id: str = Form(...),
):
    return jsonable_encoder(reject_data(document_id, company_id, user_id))

# ─────────────────────────────────────────────────────────────────────────────
# Step 5.7: CommitAllData (valid + invalid)
# ─────────────────────────────────────────────────────────────────────────────
@app.post("/commit-all-data")
def _commit_all_data(
    upload_id: str = Form(...),
    user_id: str = Form(...),
):
    return jsonable_encoder(commit_all_data(upload_id, user_id))

# ─────────────────────────────────────────────────────────────────────────────
# Get Header Details (async: returns immediately, columns via WebSocket)
# ─────────────────────────────────────────────────────────────────────────────
@app.post("/get-header-details")
async def _get_header_details_endpoint(
    upload_id: str = Form(...),
    header_row_num: Optional[int] = Form(None),
    background_tasks: BackgroundTasks = None,
):
    return jsonable_encoder(await get_header_details(upload_id, header_row_num, background_tasks))

# ─────────────────────────────────────────────────────────────────────────────
# Step 6: TestAutoRecon (dry-run)
# ─────────────────────────────────────────────────────────────────────────────
@app.post("/test-auto-recon")
async def _test_auto_recon(
    source_document_id: str = Form(...),
    skip_llm: bool = Form(default=False),
):
    return jsonable_encoder(await test_auto_recon(source_document_id, skip_llm=skip_llm))


@app.post("/test-auto-recon-download")
def _test_auto_recon_download(
    run_id: str = Form(...),
):
    """Download the dry-run Excel file for a given run_id."""
    try:
        path = build_dry_run_excel(run_id)
        file_size = os.path.getsize(path)
        def file_iterator():
            with open(path, "rb") as f:
                while chunk := f.read(8192):
                    yield chunk
        return StreamingResponse(
            file_iterator(),
            media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            headers={"Content-Disposition": f'attachment; filename="{os.path.basename(path)}"', "Content-Length": str(file_size)},
        )
    except ValueError:
        return JSONResponse(status_code=400, content={"error": "Invalid or missing run_id"})
    except Exception as e:
        logging.error(f"[test-auto-recon-download] ERROR: {e}", exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)})

# ─────────────────────────────────────────────────────────────────────────────
# Step 6B: AutoRecon_DB (persistent)
# ─────────────────────────────────────────────────────────────────────────────
@app.post("/auto-recon-db")
async def _auto_recon_db(
    background_tasks: BackgroundTasks,
    source_document_id: str = Form(...),
    skip_llm: bool = Form(default=False),
    company_id: str = Form(""),
    user_id: str = Form(None),
):
    return jsonable_encoder(auto_recon_db(background_tasks, source_document_id, skip_llm=skip_llm, company_id=company_id, user_id=user_id))

# ─────────────────────────────────────────────────────────────────────────────
# Download Recon Excel
# ─────────────────────────────────────────────────────────────────────────────
@app.post("/download-recon-excel")
def download_recon_excel_endpoint(
    document_id: str = Form(...),
    run_id: str = Form(None),
):
    try:
        path = download_recon_excel(document_id, run_id=run_id)
        return FileResponse(
            path,
            media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            filename=os.path.basename(path),
        )
    except ValueError:
        return JSONResponse(status_code=400, content={"error": "Invalid document_id format"})
    except Exception as e:
        logging.error(f"[download-recon-excel] ERROR: {e}", exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)})

# ─────────────────────────────────────────────────────────────────────────────
# WebSocket
# ─────────────────────────────────────────────────────────────────────────────
@app.websocket("/ws/progress/{job_id}")
async def _websocket_endpoint(websocket: WebSocket, job_id: str):
    await websocket_endpoint(websocket, job_id)


@app.post("/save-supplementary-file")
def _save_supplementary_file(
    supplementary_document_ids: Optional[list] = Form(None),
    main_document_ids: Optional[list] = Form(None),
    company_id: str = Form(...),
    user_id: str = Form(None),
    supplementary_files: List[UploadFile] = File(default=[]),
):
    """Upload stitching/supplementary files and optionally stitch into unreconcile_transactions."""
    try:
        from helpers.supplementary import save_supplementary_file_handler
        return save_supplementary_file_handler(
            supplementary_document_ids,
            main_document_ids,
            company_id,
            user_id,
            supplementary_files,
        )
    except Exception as e:
        logging.error(f"[save-supplementary-file] ERROR: {e}", exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.post("/extract-pdf-v2")
async def _extract_pdf_v2(
    pdf_file: UploadFile = File(...),
    field_config_path: UploadFile = File(...),
):
    """Extract transactions from PDF via LLM pipeline.
    Accepts: pdf_file (PDF) + field_config_path (JSON).
    """
    try:
        from helpers.extract_pdf_v2 import extract_pdf_v2
        return await extract_pdf_v2(pdf_file=pdf_file, field_config_path=field_config_path)
    except Exception as e:
        import traceback
        logging.error(f"[extract-pdf-v2] ERROR: {e}", exc_info=True)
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


