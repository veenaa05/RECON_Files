import uuid
import os

from sqlalchemy import (
    create_engine, Column, Integer, String, DateTime,
    Numeric, Text, JSON, ForeignKey, Float, func, text, Boolean
)
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.orm import declarative_base, sessionmaker
from dotenv import load_dotenv

load_dotenv()

BASE_DIR = os.path.dirname(os.path.abspath(__file__))

if not os.environ.get("DATABASE_URL"):
    load_dotenv(os.path.join(BASE_DIR, ".env"))

DATABASE_URL = os.environ.get("DATABASE_URL")

if not DATABASE_URL:
    pg_url = "postgresql+psycopg2://recon:recon@192.168.202.114:5432/recon_db"
    try:
        temp_engine = create_engine(pg_url, pool_pre_ping=True, connect_args={"connect_timeout": 3})
        with temp_engine.connect() as conn:
            DATABASE_URL = pg_url
        temp_engine.dispose()
    except Exception:
        raise RuntimeError(
            "\n\nDATABASE_URL not configured.\n"
            "Please create '.env' with:\n"
            "  DATABASE_URL=postgresql+psycopg2://recon:recon@192.168.202.114:5432/recon_db\n"
        )

engine = create_engine(
    DATABASE_URL,
    pool_pre_ping=True,
    pool_size=20,
    max_overflow=40,
    pool_timeout=30,
    pool_recycle=1800,
)
SessionLocal = sessionmaker(bind=engine, autoflush=False, autocommit=False)

Base = declarative_base()


class UploadedFileDetails(Base):
    __tablename__ = "uploaded_file_details"

    id = Column(PG_UUID(as_uuid=True), primary_key=True, server_default=text("gen_random_uuid()"))
    company_id = Column("company_id", String, nullable=True)
    document_id = Column("document_id", PG_UUID(as_uuid=True), nullable=True, index=True)
    file_name = Column("file_name", String(200), nullable=False)
    file_format = Column("file_format", String, nullable=True)
    file_description = Column("file_description", String, nullable=True)
    file_password = Column("file_password", String, nullable=True)
    checksum = Column("checksum", String, nullable=True)
    total_row_count = Column("total_row_count", Integer, default=0)
    valid_row_count = Column("valid_row_count", Integer, default=0)
    invalid_row_count = Column("invalid_row_count", Integer, default=0)
    action_id = Column("action_id", String, nullable=True)
    action_by = Column("action_by", String, nullable=True)
    rollback_flag = Column("rollback_flag", Boolean, default=False)
    rollback_by = Column("rollback_by", String, nullable=True)
    preprocess_file_id = Column("preprocess_file_id", String, nullable=True)
    batch_no = Column("batch_no", String, nullable=True)
    recon_category_id = Column("recon_category_id", PG_UUID(as_uuid=True), nullable=True)
    total_file_id = Column("total_file_id", String, nullable=True)
    valid_file_id = Column("valid_file_id", String, nullable=True)
    invalid_file_id = Column("invalid_file_id", String, nullable=True)
    pending_action = Column("pending_action", String, nullable=True)
    file_status = Column("file_status", String, nullable=True)
    side = Column("side", String, nullable=True)
    from_date = Column("from_date", DateTime(timezone=False), nullable=True)
    to_date = Column("to_date", DateTime(timezone=False), nullable=True)
    total_amount = Column("total_amount", Numeric(38, 4), default=0)
    auto_upload_flag = Column("auto_upload_flag", Boolean, default=False)
    gl_bulk_upload_file_id = Column("gl_bulk_upload_file_id", String, nullable=True)
    gl_bulk_upload_status = Column("gl_bulk_upload_status", Boolean, default=False)
    created_by = Column("created_by", PG_UUID(as_uuid=True), nullable=True)
    created_date = Column("created_date", DateTime(timezone=False), server_default=func.now())
    updated_by = Column("updated_by", PG_UUID(as_uuid=True), nullable=True)
    updated_date = Column("updated_date", DateTime(timezone=False), nullable=True)
    detected_columns = Column("detected_columns", JSON, nullable=True)
    gl_code = Column("gl_code", String, nullable=True)
    mid = Column("mid", String, nullable=True)
    committed_by = Column("committed_by", PG_UUID(as_uuid=True), nullable=True)
    committed_date = Column("committed_date", DateTime(timezone=False), nullable=True)
    rejected_by = Column("rejected_by", PG_UUID(as_uuid=True), nullable=True)
    rejected_date = Column("rejected_date", DateTime(timezone=False), nullable=True)
    file_duprow_committed_by = Column("file_duprow_committed_by", PG_UUID(as_uuid=True), nullable=True)
    file_duprow_committed_date = Column("file_duprow_committed_date", DateTime(timezone=False), nullable=True)


class UnreconciledRecord(Base):
    __tablename__ = "unreconcile_transactions"

    id = Column(PG_UUID(as_uuid=True), primary_key=True, server_default=text("gen_random_uuid()"))
    transaction_date = Column("transaction_date", DateTime(timezone=False), nullable=True)
    transaction_amount = Column("transaction_amount", Numeric(38, 4), nullable=True)
    references = Column("references", Text, nullable=True)
    remaining_columns = Column("remaining_columns", Text, nullable=True)
    batch_no = Column("batch_no", String(50), nullable=True)
    file_id = Column("file_id", String(50), nullable=True)
    Formula_columns = Column("Formula_columns", Text, nullable=True)
    recon_status = Column("recon_status", Integer, nullable=True, default=0)
    remarks = Column("remarks", String(200), nullable=True)
    document_id = Column("document_id", PG_UUID(as_uuid=True), nullable=True)
    company_id = Column("company_id", PG_UUID(as_uuid=True), nullable=True)
    created_by = Column("created_by", PG_UUID(as_uuid=True), nullable=True)
    created_date = Column("created_date", DateTime(timezone=True), server_default=func.now())
    updated_by = Column("updated_by", PG_UUID(as_uuid=True), nullable=True)
    updated_date = Column("updated_date", DateTime(timezone=True), nullable=True)
    checksum = Column("checksum", String, nullable=True)



class ReconciledRecord(Base):
    __tablename__ = "reconcile_transactions"

    id = Column(PG_UUID(as_uuid=True), primary_key=True, server_default=text("gen_random_uuid()"))
    transaction_date = Column("transaction_date", DateTime(timezone=False), nullable=True)
    transaction_amount = Column("transaction_amount", Numeric(38, 4), nullable=True)
    references = Column("references", Text, nullable=True)
    remaining_columns = Column("remaining_columns", Text, nullable=True)
    batch_no = Column("batch_no", String(50), nullable=True)
    file_id = Column("file_id", String(50), nullable=True)
    formula_columns = Column("formula_columns", Text, nullable=True)
    recon_status = Column("recon_status", Integer, nullable=True, default=0)
    match_document_id = Column("match_document_id", PG_UUID(as_uuid=True), nullable=True)
    match_id = Column("match_id", String, nullable=True)
    match_rule_id = Column("match_rule_id", PG_UUID(as_uuid=True), nullable=True)
    match_remark = Column("match_remark", String(500), nullable=True)
    document_id = Column("document_id", PG_UUID(as_uuid=True), nullable=True)
    company_id = Column("company_id", PG_UUID(as_uuid=True), nullable=True)
    created_by = Column("created_by", PG_UUID(as_uuid=True), nullable=True)
    created_date = Column("created_date", DateTime(timezone=True), server_default=func.now())
    updated_by = Column("updated_by", PG_UUID(as_uuid=True), nullable=True)
    updated_date = Column("updated_date", DateTime(timezone=True), nullable=True)
    checksum = Column("checksum", String, nullable=True)


class DocumentAttribute(Base):
    __tablename__ = "document_attributes"

    id = Column(PG_UUID(as_uuid=True), primary_key=True, server_default=text("gen_random_uuid()"))
    document_id = Column("document_id", PG_UUID(as_uuid=True), nullable=True)
    column_name = Column("column_name", String(200), nullable=True)
    system_standard_name = Column("system_standard_name", PG_UUID(as_uuid=True), nullable=True)
    data_type = Column("data_type", PG_UUID(as_uuid=True), nullable=True)
    date_format = Column("date_format", PG_UUID(as_uuid=True), nullable=True)
    action_key = Column("action_key", Boolean, nullable=True)
    action_ignore = Column("action_ignore", Boolean, nullable=True)
    display_order = Column("display_order", Integer, nullable=True)
    show_in_grid = Column("show_in_grid", Boolean, nullable=True)
    supplementary = Column("supplementary", Boolean, nullable=True)
    data_transformation_upper = Column("data_transformation_upper", Boolean, nullable=True)
    data_transformation_proper = Column("data_transformation_proper", Boolean, nullable=True)
    data_trasformation_mask = Column("data_trasformation_mask", Boolean, nullable=True)
    created_by = Column("created_by", PG_UUID(as_uuid=True), nullable=True)
    created_date = Column("created_date", DateTime(timezone=True), nullable=True)
    updated_by = Column("updated_by", PG_UUID(as_uuid=True), nullable=True)
    updated_date = Column("updated_date", DateTime(timezone=True), nullable=True)


class MappingRecord(Base):
    __tablename__ = "document_column_mapping"

    id = Column(PG_UUID(as_uuid=True), primary_key=True, index=True, server_default=text("gen_random_uuid()"))
    source_upload_id = Column("source_upload_id", PG_UUID(as_uuid=True), nullable=True)
    dest_upload_id = Column("dest_upload_id", PG_UUID(as_uuid=True), nullable=True)
    side = Column(String, nullable=True)
    mapping_data = Column(JSON, nullable=True)
    key_date_mapping = Column("key_date_mapping", String, nullable=True)
    key_amount_mapping = Column("key_amount_mapping", String, nullable=True)
    key_reference_mapping = Column("key_reference_mapping", String, nullable=True)
    remaining_columns = Column("remaining_columns", String, nullable=True)
    source_date_format = Column(String, nullable=True)
    dest_date_format = Column(String, nullable=True)
    source_header_row_num = Column(Integer, nullable=True)
    dest_header_row_num = Column(Integer, nullable=True)
    created_date = Column("created_date", DateTime(timezone=True), server_default=func.now())
    updated_date = Column("updated_date", DateTime(timezone=True), nullable=True)


class DocumentMaster(Base):
    __tablename__ = "document_master"

    id = Column(PG_UUID(as_uuid=True), primary_key=True, server_default=text("gen_random_uuid()"))
    company_id = Column(PG_UUID(as_uuid=True), nullable=False)
    document_name = Column("document_name", String(200), nullable=True)
    main_document_id = Column("main_document_id", PG_UUID(as_uuid=True), nullable=True)
    gl_code_id = Column("gl_code_id", PG_UUID(as_uuid=True), nullable=True)
    recon_category_id = Column("recon_category_id", PG_UUID(as_uuid=True), nullable=True)
    period_id = Column("period_id", PG_UUID(as_uuid=True), nullable=True)
    header_row = Column("header_row", Integer, nullable=True)
    footer_row = Column("footer_row", Integer, nullable=True)
    sheet = Column("sheet", String(200), nullable=True)
    created_by = Column("created_by", PG_UUID(as_uuid=True), nullable=True)
    created_date = Column("created_date", DateTime(timezone=True), server_default=func.now())
    updated_by = Column("updated_by", PG_UUID(as_uuid=True), nullable=True)
    updated_date = Column("updated_date", DateTime(timezone=True), nullable=True)
    is_active = Column("is_active", Boolean, nullable=True)
    document_type_id = Column("document_type_id", PG_UUID(as_uuid=True), nullable=True)


class ReconciliationMaster(Base):
    __tablename__ = "reconciliation_master"

    id = Column(PG_UUID(as_uuid=True), primary_key=True, server_default=text("gen_random_uuid()"))
    company_id = Column(PG_UUID(as_uuid=True), nullable=False)
    reconciliation_group_id = Column("reconciliation_group_id", PG_UUID(as_uuid=True), nullable=True)
    reconciliation_name = Column("reconciliation_name", String(200), nullable=True)
    source_document_id = Column("source_document_id", PG_UUID(as_uuid=True), nullable=True)
    destination_document_id = Column("destination_document_id", PG_UUID(as_uuid=True), nullable=True)
    created_by = Column("created_by", PG_UUID(as_uuid=True), nullable=True)
    created_date = Column("created_date", DateTime(timezone=True), server_default=func.now())
    updated_by = Column("updated_by", PG_UUID(as_uuid=True), nullable=True)
    updated_date = Column("updated_date", DateTime(timezone=True), nullable=True)
    is_active = Column("is_active", Boolean, nullable=True)



class RawTransactionData(Base):
    __tablename__ = "raw_transaction_data"

    id = Column(Integer, primary_key=True, index=True)
    upload_id = Column("upload_id", PG_UUID(as_uuid=True), nullable=False)
    side = Column(String, nullable=False)
    row_num = Column(Integer, nullable=False)
    data_json = Column(JSON, nullable=False)
    mapped_data_json = Column(JSON, nullable=True)
    remarks = Column(String, nullable=True)
    checksums = Column(String, nullable=True)
    txn_datetime = Column(String, nullable=True)
    amount = Column(Numeric(18, 4), nullable=True)
    references = Column(JSON, nullable=True)
    remaining_columns = Column(JSON, nullable=True)
    file_checksum = Column(String, nullable=True)
    source_row_num = Column(Integer, nullable=True)
    file_id = Column("file_id", String(50), nullable=True)
    document_id = Column(PG_UUID(as_uuid=True), nullable=True, index=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now())
