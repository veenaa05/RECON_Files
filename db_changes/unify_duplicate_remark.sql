-- 2026-12-02: one remark for in-file duplicates: 'duplicate_from_file'.
-- 'duplicate_in_file' was written/counted only by these two functions; validation, the upload SP
-- and all existing rows use 'duplicate_from_file'. get_raw_status_counts keeps its output
-- column name (duplicate_in_file) so existing callers don't break; only the value it counts changes.
-- Rollback: unify_duplicate_remark_ROLLBACK.sql

BEGIN;

UPDATE raw_transaction_data     SET remarks = 'duplicate_from_file' WHERE remarks = 'duplicate_in_file';
UPDATE unreconcile_transactions SET remarks = 'duplicate_from_file' WHERE remarks = 'duplicate_in_file';

CREATE OR REPLACE FUNCTION public.get_raw_status_counts(p_upload_id character varying, p_side character varying)
 RETURNS TABLE(invalid integer, duplicate_from_db integer, duplicate_in_file integer)
 LANGUAGE plpgsql
AS $function$
BEGIN
    RETURN QUERY
    SELECT 
        COUNT(*) FILTER (WHERE remarks = 'Invalid')::integer,
        COUNT(*) FILTER (WHERE remarks = 'duplicate_from_db')::integer,
        COUNT(*) FILTER (WHERE remarks = 'duplicate_from_file')::integer
    FROM raw_transaction_data
    WHERE upload_id = p_upload_id::uuid AND side = p_side AND row_num >= 1;
END;
$function$
;

CREATE OR REPLACE FUNCTION public.update_raw_with_mapping(p_upload_id character varying, p_side character varying, p_doc_id character varying, p_file_checksum character varying, p_data_json text[], p_checksums text[], p_txn_datetimes text[], p_amounts text[], p_references text[], p_remaining_columns text[], p_source_row_nums integer[], p_document_ids text[], p_remarks text[], p_file_ids text[], p_invalid_row_nums integer[], p_in_file_dup_row_nums integer[])
 RETURNS void
 LANGUAGE plpgsql
AS $function$
DECLARE
    v_count INTEGER := array_length(p_data_json, 1);
    v_i INTEGER;
BEGIN
    -- Upsert cleaned/valid rows (INSERT ... ON CONFLICT UPDATE)
    IF v_count > 0 THEN
        INSERT INTO raw_transaction_data (
            upload_id, side, row_num, data_json, mapped_data_json, checksums, txn_datetime, amount,
            "references", remaining_columns, file_checksum, source_row_num, document_id, remarks, file_id
        )
        SELECT
            x.upload_id::uuid, x.side, x.row_num, x.data_json::json, NULL, x.checksums,
            x.txn_datetime::timestamp, x.amount::numeric,
            CASE WHEN x.references_val IS NOT NULL AND x.references_val::text != 'null' AND x.references_val::text != '{}' THEN x.references_val::text::json ELSE NULL END,
            CASE WHEN x.remaining_val IS NOT NULL AND x.remaining_val::text != 'null' AND x.remaining_val::text != '{}' THEN x.remaining_val::text::json ELSE NULL END,
            x.file_checksum, x.source_row_num, x.document_id::uuid, x.remarks, x.file_id
        FROM unnest(
            p_data_json, p_checksums, p_txn_datetimes, p_amounts,
            p_references, p_remaining_columns, p_source_row_nums, p_document_ids, p_file_ids
        ) AS x (
            data_json TEXT, checksums VARCHAR, txn_datetime TEXT, amounts NUMERIC,
            references_val TEXT, remaining_val TEXT, source_row_num INTEGER, document_id VARCHAR, file_id VARCHAR
        )
        CROSS JOIN LATERAL (SELECT p_upload_id::uuid AS upload_id, p_side::varchar AS side, x.source_row_num AS row_num, p_file_checksum::varchar AS file_checksum) AS base
        ON CONFLICT (upload_id, row_num)
        DO UPDATE SET
            data_json = EXCLUDED.data_json,
            mapped_data_json = EXCLUDED.mapped_data_json,
            checksums = EXCLUDED.checksums,
            txn_datetime = EXCLUDED.txn_datetime,
            amount = EXCLUDED.amount,
            "references" = EXCLUDED."references",
            remaining_columns = EXCLUDED.remaining_columns,
            file_checksum = EXCLUDED.file_checksum,
            source_row_num = EXCLUDED.source_row_num,
            document_id = EXCLUDED.document_id,
            remarks = EXCLUDED.remarks,
            file_id = EXCLUDED.file_id;
    END IF;

    -- Mark invalid rows
    IF array_length(p_invalid_row_nums, 1) > 0 THEN
        UPDATE raw_transaction_data
        SET remarks = 'Invalid'
        WHERE upload_id = p_upload_id::uuid AND side = p_side AND row_num = ANY(p_invalid_row_nums);
    END IF;

    -- Mark in-file duplicate rows
    IF array_length(p_in_file_dup_row_nums, 1) > 0 THEN
        UPDATE raw_transaction_data
        SET remarks = 'duplicate_from_file'
        WHERE upload_id = p_upload_id::uuid AND side = p_side AND row_num = ANY(p_in_file_dup_row_nums);
    END IF;
END;
$function$
;

COMMIT;
