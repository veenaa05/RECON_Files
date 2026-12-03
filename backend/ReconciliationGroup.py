import psycopg2
from typing import Optional
from uuid import UUID
from fastapi.responses import JSONResponse
from fastapi import Form
from database import engine


def create_reconciliation_group(name: str = Form(...),
                                 frequency: Optional[str] = Form(None),
                                 description: Optional[str] = Form(None),
                                 created_by: Optional[str] = Form(None),
                                 updated_by: Optional[str] = Form(None),
                                 company_id: Optional[str] = Form(None),
                                 recon_category_id: Optional[str] = Form(None),
                                 is_active: bool = Form(True)):
    conn = engine.raw_connection()
    cur = conn.cursor()
    try:
        cur.execute("""
            CALL public.usp_upload_reconciliation_group_upsert(
                %s, %s, %s, %s, %s, %s, %s, %s
            )
        """, (
            name,
            str(UUID(frequency)) if frequency and _is_valid_uuid(frequency) else None,
            description,
            str(UUID(created_by)) if created_by and _is_valid_uuid(created_by) else None,
            str(UUID(updated_by)) if updated_by and _is_valid_uuid(updated_by) else str(UUID(created_by)) if created_by and _is_valid_uuid(created_by) else None,
            str(UUID(company_id)) if company_id and _is_valid_uuid(company_id) else None,
            str(UUID(recon_category_id)) if recon_category_id and _is_valid_uuid(recon_category_id) else None,
            None,
        ))
        row = cur.fetchone()
        group_id = row[0] if row else None
        conn.commit()

        return {
            "message": "Reconciliation group saved successfully",
            "id": str(group_id) if group_id else None,
        }

    except Exception as e:
        conn.rollback()
        return JSONResponse(status_code=500, content={"error": str(e)})
    finally:
        cur.close()
        conn.close()


def _is_valid_uuid(val):
    try:
        UUID(str(val))
        return True
    except (ValueError, AttributeError):
        return False
