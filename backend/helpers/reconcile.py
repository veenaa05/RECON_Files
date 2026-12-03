import json
import logging
import os
import time
import uuid as uuid_mod
import asyncio
from datetime import datetime
import openpyxl
import pandas as pd
from fastapi import Form, BackgroundTasks
from fastapi.responses import JSONResponse


from database import engine
from matching_engine import MatchingEngine
from helpers.upload_sp import fn_rules_by_source_document_get, fn_column_names_by_source_document_get, SP_PERSIST_MATCH_RESULTS, _pg_array
from helpers.ws_manager import push_progress

logger = logging.getLogger(__name__)

# In-memory cache for dry-run matching results: {run_id: {...}}
_dry_run_cache: dict[str, dict] = {}
_CACHE_MAX_AGE = 3600  # 1 hour TTL
_CACHE_CLEANUP_EVERY = 60  # attempt cleanup every Nth access
_cache_access_count = 0


def _dedupe_pairs_by_record(pairs):
    """Keep the first entry per record_id. Many-to-one matches (summation) list the same
    record once per partner; SP_PERSIST_MATCH_RESULTS inserts it once (ON CONFLICT DO
    NOTHING) but counts every entry, which over-reported records_inserted."""
    seen, out = set(), []
    for p in pairs or []:
        rid = p.get("record_id") if isinstance(p, dict) else None
        if rid in seen:
            continue
        seen.add(rid)
        out.append(p)
    return out


def _evict_stale_cache_entries():
    """Remove cache entries older than _CACHE_MAX_AGE seconds."""
    global _cache_access_count
    _cache_access_count += 1
    if _cache_access_count % _CACHE_CLEANUP_EVERY != 0:
        return
    now = time.time() if 'time' in globals() else datetime.now().timestamp()
    stale_keys = []
    for run_id, entry in list(_dry_run_cache.items()):
        created = entry.get("_created_at")
        if created:
            try:
                created_ts = datetime.fromisoformat(created).timestamp()
                if now - created_ts > _CACHE_MAX_AGE:
                    stale_keys.append(run_id)
            except (ValueError, TypeError):
                stale_keys.append(run_id)
    for k in stale_keys:
        del _dry_run_cache[k]


def _fetch_rules_for_document(source_document_id):
    """ONE SP call to fetch all active rules for a source document."""
    try:
        conn = engine.raw_connection()
        try:
            rules_rows = fn_rules_by_source_document_get(conn, source_document_id)
        finally:
            conn.close()

        rules_list = []
        for row in rules_rows:
            rid = str(row[0])
            details_json = row[7]
            if isinstance(details_json, str):
                details_json = json.loads(details_json)

            rules_list.append({
                "rule_id": rid,
                "rule_name": row[1],
                "rule_type": str(row[2]) if row[2] else "",
                "rule_order": int(row[3]),
                "rule_description": row[4],
                "is_summation": bool(row[5]) if row[5] is not None else False,
                "is_many_to_many": bool(row[6]) if row[6] is not None else False,
                "details": details_json or [],
            })

        return rules_list
    except Exception as _e:
        return []


def _extract_column_ids_from_rules(rules_list):
    """Collect all source_column_id and dest_column_id UUIDs from all rules.
    
    Rule details can be:
    1. A list of dicts where each dict IS a column mapping (sourceColumnId / destColumnId)
    2. A list of dicts with nested column_mappings[] (source_column_id / dest_column_id)
    """
    source_ids = set()
    dest_ids = set()
    for rule in rules_list:
        for d in rule.get("details", []):
            if not isinstance(d, dict):
                continue
            # Try snake_case first (column_mappings[]), then camelCase (direct mapping)
            sid = d.get("source_column_id") or d.get("sourceColumnId")
            did = d.get("dest_column_id") or d.get("destColumnId") or d.get("destinationColumnId")
            if sid:
                try:
                    source_ids.add(str(uuid_mod.UUID(str(sid))))
                except (ValueError, AttributeError):
                    pass
            if did:
                try:
                    dest_ids.add(str(uuid_mod.UUID(str(did))))
                except (ValueError, AttributeError):
                    pass
    return source_ids, dest_ids


def _build_column_lookup(rows):
    """Build a dict: column_id UUID -> {"column_name": str, "is_source": bool}."""
    lookup = {}
    for col_id, col_name, is_src in rows:
        lookup[str(col_id)] = {
            "column_name": col_name or "",
            "is_source": bool(is_src),
        }
    return lookup


def _classify_columns(column_pairs, col_lookup):
    """Given list of (source_col_name, dest_col_name), classify into KeyDate/KeyAmount/KeyRef.
    Uses column_name heuristics since we do not have action_key at this layer.
    """
    key_date_src = ""
    key_amount_src = ""
    key_ref_src = []
    key_date_dst = ""
    key_amount_dst = ""
    key_ref_dst = []

    _date_words = {"date", "time", "txn_date", "txn_time", "posted", "value_date", "posting_date", "transaction_date", "postingdate", "txndate"}
    _amount_words = {"amount", "amt", "balance", "debit", "credit", "value", "sum", "total", "entry_amount", "gl_amount", "inv_amount", "settlement_amount", "transaction_amount"}

    for src_name, dst_name in column_pairs:
        src_lower = src_name.lower() if src_name else ""
        dst_lower = dst_name.lower() if dst_name else ""

        src_is_date = src_lower in _date_words or "date" in src_lower
        src_is_amount = src_lower in _amount_words or "amount" in src_lower
        dst_is_date = dst_lower in _date_words or "date" in dst_lower
        dst_is_amount = dst_lower in _amount_words or "amount" in dst_lower

        if src_is_date:
            key_date_src = src_name
        elif src_is_amount:
            key_amount_src = src_name
        elif src_name:
            if src_name not in key_ref_src:
                key_ref_src.append(src_name)

        if dst_is_date:
            key_date_dst = dst_name
        elif dst_is_amount:
            key_amount_dst = dst_name
        elif dst_name:
            if dst_name not in key_ref_dst:
                key_ref_dst.append(dst_name)

    return {
        "KeyDate": key_date_src,
        "KeyAmount": key_amount_src,
        "KeyRef": key_ref_src,
    }, {
        "KeyDate": key_date_dst,
        "KeyAmount": key_amount_dst,
        "KeyRef": key_ref_dst,
    }


def _build_rule_mapping(src_mapping, dest_mapping, date_format="%Y-%m-%d %H:%M:%S"):
    """Build the mapping_dict for the MatchingEngine."""
    return {
        "source": {
            "amount": src_mapping.get("KeyAmount", "amount"),
            "datetime": src_mapping.get("KeyDate", "datetime"),
            "references": src_mapping.get("KeyRef", ["references"]),
        },
        "dest": {
            "amount": dest_mapping.get("KeyAmount", "amount"),
            "datetime": dest_mapping.get("KeyDate", "datetime"),
            "references": dest_mapping.get("KeyRef", ["references"]),
        },
        "date_format": date_format,
        "date_mode": "datetime",
    }


def _run_matching_with_rules(conn, source_document_id, run_id=None, persist_mode=False, llm_progress_task=False, company_id=None, user_id=None):
    """
    Cascade matching: fetch dest from reconciliation_master,
    get rules from fn_rules_by_source_document_get,
    fetch data from unreconcile_transactions, run matching.
    Returns counts and optionally matched rows (if run_id provided).
    In persist_mode, also collects matched pairs for DB insertion.
    In llm_progress_task mode, defers LLM layers and returns deferred rules list.
    """
    logger = logging.getLogger(__name__)

    logger.info(f"[_run_matching_with_rules] source_document_id={source_document_id}")

    # 1. Get dest_document_id, source_upload_id, dest_upload_id from reconciliation_master
    dest_document_id = None
    source_upload_id = None
    dest_upload_id = None
    cur = conn.cursor()
    cur.execute("""
        SELECT rm.destination_document_id, m1.id, m2.id 
        FROM reconciliation_master rm
        LEFT JOIN uploaded_file_details m1 ON m1.document_id = rm.source_document_id AND m1.side = 'source'
        LEFT JOIN uploaded_file_details m2 ON m2.document_id = rm.destination_document_id AND m2.side = 'dest'
        WHERE rm.source_document_id = %s AND rm.destination_document_id IS NOT NULL
    """, (str(source_document_id),))
    row = cur.fetchone()
    if row:
        dest_document_id = row[0]
        source_upload_id = row[1]
        dest_upload_id = row[2]
    cur.close()

    if not dest_document_id:
        return {
            "matched_counts_per_rule": {},
            "unmatched_count": 0,
            "unmatched_amount": 0.0,
            "error": "No dest document found linked to source document",
        }, []

    # 2. Fetch rules from fn_rules_by_source_document_get
    rules_list = _fetch_rules_for_document(source_document_id)

    # Build rule_name -> rule_id map for persist
    rules_map = {}
    for rule in rules_list:
        rules_map[rule.get("rule_name", "")] = rule.get("rule_id", "")

    # Resolve company_id and user_id from reconciliation_master if not provided
    _company_id = company_id
    _user_id = user_id
    if not _company_id or not _user_id:
        cur2 = conn.cursor()
        cur2.execute("""
            SELECT rm.company_id, rm.created_by
            FROM reconciliation_master rm
            WHERE rm.source_document_id = %s
        """, (str(source_document_id),))
        master_row = cur2.fetchone()
        if master_row:
            if not _company_id:
                _company_id = str(master_row[0]) if master_row[0] else ""
            if not _user_id:
                _user_id = str(master_row[1]) if master_row[1] else ""
        cur2.close()

    if not rules_list:
        logger.warning(f"[_run_matching_with_rules] No rules found for document {source_document_id}")
        return {"matched_counts_per_rule": {}, "unmatched_count": 0, "unmatched_amount": 0.0, "matched_records": 0, "total_records": 0}, []

    # 3. Fetch data from unreconcile_transactions for source and dest in a single query
    def _parse_refs(refs):
        if not refs:
            return None
        try:
            if isinstance(refs, str):
                parsed = json.loads(refs)
                if isinstance(parsed, str):
                    parsed = json.loads(parsed)
                if isinstance(parsed, list):
                    return ",".join(str(v).strip() for v in parsed if v)
                if isinstance(parsed, dict):
                    # Keep valid JSON so downstream _can_parse_json_object() works
                    return json.dumps(parsed) if parsed else None
                return str(parsed) if parsed else None
            if isinstance(refs, dict):
                return json.dumps(refs) if refs else None
            return str(refs) if refs else None
        except (json.JSONDecodeError, TypeError):
            return str(refs) if refs else None

    def _refs_as_dict(refs):
        """Return the references JSON as a dict ({} when it is not a JSON object)."""
        if not refs:
            return {}
        try:
            parsed = json.loads(refs) if isinstance(refs, str) else refs
            if isinstance(parsed, str):
                parsed = json.loads(parsed)
            return parsed if isinstance(parsed, dict) else {}
        except (json.JSONDecodeError, TypeError):
            return {}

    def _refs_for_persist(refs_val):
        if not refs_val:
            return {}
        try:
            parsed = json.loads(refs_val) if isinstance(refs_val, str) else refs_val
            if isinstance(parsed, dict):
                return parsed
            return {}
        except (json.JSONDecodeError, TypeError):
            return {}

    def _can_parse_json_object(val):
        if not val:
            return False
        try:
            parsed = json.loads(val) if isinstance(val, str) else val
            return isinstance(parsed, dict)
        except (json.JSONDecodeError, TypeError):
            return False

    cur = conn.cursor()
    cur.execute("""
        SELECT id, transaction_amount, transaction_date, "references", side, file_id, batch_no, remaining_columns, checksum
        FROM unreconcile_transactions
        WHERE (document_id = %s AND side = %s) OR (document_id = %s AND side = %s)
        ORDER BY created_date
    """, (str(source_document_id), "source", str(dest_document_id), "dest"))
    rows = cur.fetchall()
    cur.close()
    
    src_records, dest_records = [], []
    for rec_id, amt, dt, refs, side_val, file_id, batch_no, rem_cols, chksum in rows:
        record = {
            "record_id": str(rec_id),
            "amount": str(amt) if amt else None,
            "datetime": str(dt) if dt else None,
            "side": side_val or "",
            "file_id": file_id or "",
            "batch_no": batch_no or "",
            "references": _parse_refs(refs),
            "remaining_columns": rem_cols,
            "checksum": chksum or "",
        }
        # Expose each reference key (e.g. "Outlet", "Card Type") as its own column:
        # rule mappings name these columns and MatchingEngine._prepare_df expects them
        # to exist on the DataFrame. Never overwrite the base columns above.
        for ref_key, ref_val in _refs_as_dict(refs).items():
            if ref_key in record:
                continue
            if ref_val is None or (isinstance(ref_val, str) and not ref_val.strip()):
                record[ref_key] = None
            else:
                record[ref_key] = str(ref_val)
        if side_val == "source":
            src_records.append(record)
        else:
            dest_records.append(record)

    src_df = pd.DataFrame(src_records) if src_records else pd.DataFrame()
    dest_df = pd.DataFrame(dest_records) if dest_records else pd.DataFrame()

    # Collect matched rows for dry-run download
    src_matched_rows = []
    dst_matched_rows = []
    # Collect matched pairs for persist mode
    matched_pairs_list = []
    # Track all consumed unreconcile_transactions IDs
    consumed_ids = set()
    layer_matches = {}

    # 4. Resolve column UUIDs from rules -> build per-rule mapping_dict
    src_column_ids, dest_column_ids = _extract_column_ids_from_rules(rules_list)
    all_column_ids = src_column_ids | dest_column_ids
    col_lookup = {}
    if all_column_ids and source_upload_id and dest_upload_id:
        try:
            col_rows = fn_column_names_by_source_document_get(
                conn, source_upload_id, dest_upload_id, list(all_column_ids)
            )
            if col_rows:
                col_lookup = _build_column_lookup(col_rows)
        except Exception:
            col_lookup = {}

    # 5. Mapping: column names expected by matching engine
    default_mapping_dict = {
        "source": {"amount": "amount", "datetime": "datetime", "references": ["references"]},
        "dest": {"amount": "amount", "datetime": "datetime", "references": ["references"]},
        "date_format": "%Y-%m-%d %H:%M:%S",
        "date_mode": "datetime",
    }

    matched_counts_per_rule = {}
    matched_amounts_per_rule = {}
    total_src = len(src_df)
    total_dest = len(dest_df)
    src_work = src_df.copy()
    dest_work = dest_df.copy()

    # Pre-allocate index arrays for fast row removal
    _src_indexed = src_work.index.to_numpy()
    _dest_indexed = dest_work.index.to_numpy()

    _RULE_TYPE_MAP = {
        "SELF_KNOCK": "self_knock", "SELF_KNOCKING_OFF": "self_knock",
        "EXACT": "exact", "EXACT_MATCH": "exact",
        "TOLERANCE": "tolerance", "WITH_TOLERANCE": "tolerance",
        "SUMMATION": "subset", "SUBSET": "subset",
        "FUZZY": "fuzzy", "FUZZY_MATCH": "fuzzy",
        "LLM": "llm", "LLM_MATCH": "llm",
    }

    def _get_rule_layers(rule):
        rtype = (rule.get("rule_type") or "").upper()

        if rtype in ("SELF_KNOCK", "SELF_KNOCKING_OFF"):
            return []
        if rtype in ("EXACT", "EXACT_MATCH"):
            return ["exact"]
        if rtype in ("TOLERANCE", "WITH_TOLERANCE"):
            return ["tolerance"]
        if rtype in ("SUMMATION", "SUBSET"):
            return ["subset"]
        if rtype in ("FUZZY", "FUZZY_MATCH"):
            return ["fuzzy"]
        if rtype in ("LLM", "LLM_MATCH"):
            return ["llm"]
        if rtype == "USER_DEFINED":
            is_sum = rule.get("is_summation", False)
            is_mtm = rule.get("is_many_to_many", False)
            layers = ["exact", "tolerance"]
            if is_sum or is_mtm:
                layers.append("subset")
            return layers
        rname = (rule.get("rule_name") or "").lower()
        if "self" in rname or "knock" in rname:
            return []
        if "exact" in rname:
            return ["exact"]
        if "tolerance" in rname or "with_tolerance" in rname:
            return ["tolerance"]
        if "summation" in rname or "many to many" in rname:
            return ["subset"]
        if "fuzzy" in rname:
            return ["fuzzy"]
        if "llm" in rname:
            return ["llm"]
        return ["exact"]

    def _extract_rule_tolerance(rule):
        tol_amount = 0.0
        tol_time = 0
        tol_date = 0
        for d in rule.get("details", []):
            if not isinstance(d, dict):
                continue
            t = d.get("tolerance") or d.get("amountTolerance") or 0
            if t is not None and float(t) > 0:
                tol_amount = max(tol_amount, float(t))
            dt = d.get("date_tolerance") or d.get("dateTolerance") or 0
            if dt is not None and int(dt) > 0:
                tol_date = max(tol_date, int(dt))
            tt = d.get("time_tolerance") or d.get("timeTolerance") or 0
            if tt is not None and int(tt) > 0:
                tol_time = max(tol_time, int(tt))
        return tol_amount, tol_time, tol_date

    def _get_rule_mapping(rule, col_lookup, default_mapping):
        # Collect column mappings from details
        # Details can be either:
        # 1. Direct column mappings (sourceColumnId/destColumnId in details[])
        # 2. Nested column_mappings[] (source_column_id/dest_column_id)
        rule_column_mappings = []
        for d in rule.get("details", []):
            if isinstance(d, dict):
                # Check for nested column_mappings array
                cm = d.get("column_mappings")
                if cm and isinstance(cm, list):
                    rule_column_mappings.extend(cm)
                elif d.get("source_column_id") or d.get("sourceColumnId"):
                    # This detail IS a column mapping - convert to standard format
                    rule_column_mappings.append({
                        "source_column_id": d.get("source_column_id") or d.get("sourceColumnId"),
                        "dest_column_id": d.get("dest_column_id") or d.get("destColumnId") or d.get("destinationColumnId"),
                        "source_column_name": d.get("source_column_name") or d.get("sourceColumnName"),
                        "dest_column_name": d.get("dest_column_name") or d.get("destinationColumnName"),
                    })

        if rule_column_mappings and col_lookup:
            # Convert column mappings to (src_name, dst_name) tuples
            column_pairs = []
            for cm in rule_column_mappings:
                src_id = cm.get("source_column_id") or cm.get("sourceColumnId")
                dst_id = cm.get("dest_column_id") or cm.get("destColumnId") or cm.get("destinationColumnId")
                if src_id and src_id in col_lookup:
                    src_name = col_lookup[src_id]["column_name"]
                    dst_name = col_lookup.get(str(uuid_mod.UUID(str(dst_id))) if dst_id else "", {}).get("column_name", "") if dst_id else ""
                    if not dst_id or str(uuid_mod.UUID(str(dst_id))) not in col_lookup:
                        # Fallback to name-based lookup
                        dst_name = cm.get("dest_column_name") or cm.get("destinationColumnName", "")
                    column_pairs.append((src_name, dst_name))
            if column_pairs:
                src_mapping, dest_mapping = _classify_columns(column_pairs, col_lookup)
                return _build_rule_mapping(src_mapping, dest_mapping)
        return default_mapping

    llm_deferred_rules = []

    for rule in rules_list:
        rule_layers = _get_rule_layers(rule)
        tol_amount, tol_time, tol_date = _extract_rule_tolerance(rule)

        # Build per-rule mapping: use column_mappings from details, or fall back to default
        mapping_dict = _get_rule_mapping(rule, col_lookup, default_mapping_dict)

        matching = MatchingEngine(tol_amount, tol_time, tol_date, mapping_dict)

        for layer_name in rule_layers:
            if layer_name == "self_knock":
                try:
                    self_matches = matching.layer0_self_knock(src_work)
                    if self_matches is not None and not self_matches.empty:
                        rule_name = rule.get("rule_name", "")
                        if rule_name not in matched_counts_per_rule:
                            matched_counts_per_rule[rule_name] = 0
                        matched_counts_per_rule[rule_name] += len(self_matches)
                        matched_amounts_per_rule[rule_name] = float(
                            self_matches["amount"].astype(float).dropna().sum()
                        )
                        matched_ids = set(self_matches["record_id"].dropna().tolist())
                        src_work = src_work[~src_work["record_id"].isin(matched_ids)]
                        if persist_mode:
                            for mrow in self_matches.itertuples(index=False):
                                consumed_ids.add(str(mrow.record_id))
                        if run_id:
                            for mrow in self_matches.itertuples(index=False):
                                row_data = {
                                    "Transaction Date": mrow.datetime or "",
                                    "Transaction Amount": mrow.amount or "",
                                    "References": mrow.references or "",
                                    "Batch No": mrow.batch_no or "",
                                    "File ID": mrow.file_id or "",
                                    "Match Remark": rule_name,
                                    "Side": mrow.side or "source",
                                    "remaining_columns": mrow.remaining_columns,
                                }
                                src_matched_rows.append(row_data)
                                layer_matches[mrow.record_id] = rule_name
                except Exception as _e:
                    logger.warning(f"[test_auto_recon] self_knock layer exception for {rule_name}: {_e}")
                continue

            layer_fn = {"exact": matching.layer1_exact, "tolerance": matching.layer2_tolerance, "subset": matching.layer3_subset, "fuzzy": matching.layer4_fuzzy}.get(layer_name)
            if layer_name == "llm":
                if llm_progress_task:
                    # Defer LLM to async task — store rule info for later
                    llm_deferred_rules.append({
                        "rule": rule,
                        "mapping_dict": mapping_dict,
                        "tol_amount": tol_amount,
                        "tol_time": tol_time,
                        "tol_date": tol_date,
                    })
                    continue
                else:
                    # skip_llm=True — run LLM sync inline, no WS events
                    layer_fn = matching.layer5_llm

            # Skip LLM layer entirely if llm_progress_task is False and we're in auto-recon-db
            # (handled by the caller setting llm_deferred_rules to empty)

            if not layer_fn:
                continue

            try:
                rule_name = rule.get("rule_name", "")
                layer_result = layer_fn(src_work, dest_work)
                if layer_result is not None and not layer_result.empty:
                    if layer_name == "llm":
                        # Inline LLM (skip_llm=True) — same full-row restore as the async path
                        _restore_llm_full_rows(layer_result, src_work, dest_work)
                    if rule_name not in matched_counts_per_rule:
                        matched_counts_per_rule[rule_name] = 0
                    if "record_id_x" in layer_result.columns and "record_id_y" in layer_result.columns:
                        matched_src_ids = set(layer_result["record_id_x"].dropna().tolist())
                        matched_dst_ids = set(layer_result["record_id_y"].dropna().tolist())
                        src_work = src_work[~src_work["record_id"].isin(matched_src_ids)]
                        dest_work = dest_work[~dest_work["record_id"].isin(matched_dst_ids)]
                        matched_counts_per_rule[rule_name] += len(set(matched_src_ids)) + len(set(matched_dst_ids))
                        src_amount = 0.0
                        dest_amount = 0.0
                        if "amount_x" in layer_result.columns:
                            src_amount = float(layer_result["amount_x"].astype(float).dropna().sum())
                        elif "amount" in layer_result.columns:
                            src_amount = float(layer_result["amount"].astype(float).dropna().sum()) * 2
                        if "amount_y" in layer_result.columns:
                            dest_amount = float(layer_result["amount_y"].astype(float).dropna().sum())
                        if rule_name not in matched_amounts_per_rule:
                            matched_amounts_per_rule[rule_name] = 0.0
                        matched_amounts_per_rule[rule_name] += src_amount + dest_amount

                        # Used by both the persist and the dry-run (run_id) branches below
                        def _get(row, *attrs):
                            for a in attrs:
                                try:
                                    v = getattr(row, a, None)
                                    if v is not None:
                                        return v
                                except Exception:
                                    pass
                            return None

                        for mrow in layer_result.itertuples(index=False):
                            src_rid = mrow.record_id_x
                            dst_rid = mrow.record_id_y
                            if persist_mode and src_rid:
                                consumed_ids.add(str(src_rid))
                                consumed_ids.add(str(dst_rid))
                                src_pair = {
                                    "record_id": str(src_rid),
                                    "side": "source",
                                    "amount": str(_get(mrow, 'amount_x', 'amount') or ""),
                                    "datetime": str(_get(mrow, 'datetime_x', 'datetime') or ""),
                                    "references": json.loads(_get(mrow, 'references_x') or "null") if _get(mrow, 'references_x') and _can_parse_json_object(_get(mrow, 'references_x')) else (_get(mrow, 'references_x') or ""),
                                    "batch_no": str(_get(mrow, 'batch_no_x') or ""),
                                    "file_id": str(_get(mrow, 'file_id_x') or ""),
                                    "match_remark": rule_name,
                                    "company_id": _company_id or "",
                                    "created_by": _user_id or "",
                                    "match_rule_id": rules_map.get(rule_name, ""),
                                    "remaining_columns": _get(mrow, 'remaining_columns_x') or "",
                                    "dest_record_id": str(dst_rid),
                                    "checksum": str(_get(mrow, 'checksum_x') or ""),
                                }
                                dst_pair = {
                                    "record_id": str(dst_rid),
                                    "side": "dest",
                                    "amount": str(_get(mrow, 'amount_y', 'amount') or ""),
                                    "datetime": str(_get(mrow, 'datetime_y', 'datetime') or ""),
                                    "references": json.loads(_get(mrow, 'references_y') or "null") if _get(mrow, 'references_y') and _can_parse_json_object(_get(mrow, 'references_y')) else (_get(mrow, 'references_y') or ""),
                                    "batch_no": str(_get(mrow, 'batch_no_y') or ""),
                                    "file_id": str(_get(mrow, 'file_id_y') or ""),
                                    "match_remark": rule_name,
                                    "company_id": _company_id or "",
                                    "created_by": _user_id or "",
                                    "match_rule_id": rules_map.get(rule_name, ""),
                                    "remaining_columns": _get(mrow, 'remaining_columns_y') or "",
                                    "src_record_id": str(src_rid),
                                    "checksum": str(_get(mrow, 'checksum_y') or ""),
                                }
                                matched_pairs_list.append(src_pair)
                                matched_pairs_list.append(dst_pair)
                            if run_id:
                                src_data = {
                                    "Transaction Date": _get(mrow, 'datetime_x', '_temp_datetime_x', 'datetime') or "",
                                    "Transaction Amount": _get(mrow, 'amount_x', 'amount') or "",
                                    "References": _get(mrow, 'references_x', '_temp_references_x') or "",
                                    "Batch No": _get(mrow, 'batch_no_x', '_temp_batch_no_x') or "",
                                    "File ID": _get(mrow, 'file_id_x', '_temp_file_id_x') or "",
                                    "Match Remark": rule_name,
                                    "Side": "source",
                                    "remaining_columns": _get(mrow, 'remaining_columns_x', '_temp_remaining_columns_x') or "",
                                }
                                dst_data = {
                                    "Transaction Date": _get(mrow, 'datetime_y', '_temp_datetime_y', 'datetime') or "",
                                    "Transaction Amount": _get(mrow, 'amount_y', 'amount') or "",
                                    "References": _get(mrow, 'references_y', '_temp_references_y') or "",
                                    "Batch No": _get(mrow, 'batch_no_y', '_temp_batch_no_y') or "",
                                    "File ID": _get(mrow, 'file_id_y', '_temp_file_id_y') or "",
                                    "Match Remark": rule_name,
                                    "Side": "dest",
                                    "remaining_columns": _get(mrow, 'remaining_columns_y', '_temp_remaining_columns_y') or "",
                                }
                                src_matched_rows.append(src_data)
                                dst_matched_rows.append(dst_data)
                                layer_matches[mrow.record_id_x] = rule_name
                                layer_matches[mrow.record_id_y] = rule_name
            except Exception as _e:
                logger.warning(f"[test_auto_recon] layer exception for {rule_name}: {_e}")

    # Build final result: count + matched amount per rule
    result_counts = {}
    for rule_name in matched_counts_per_rule:
        result_counts[rule_name] = {
            "count": matched_counts_per_rule[rule_name],
            "amount": round(matched_amounts_per_rule.get(rule_name, 0.0), 4),
        }

    unmatched_count = len(src_work) + len(dest_work)
    unmatched_amount = 0.0
    try:
        if not src_work.empty:
            unmatched_amount += float(src_work["amount"].astype(float).dropna().sum())
        if not dest_work.empty:
            unmatched_amount += float(dest_work["amount"].astype(float).dropna().sum())
    except (ValueError, TypeError):
        pass
    total_records = total_src + total_dest
    matched_records = total_records - unmatched_count
    result = {
        "matched_counts_per_rule": result_counts,
        "unmatched_count": unmatched_count,
        "unmatched_amount": round(unmatched_amount, 4),
        "matched_records": matched_records,
        "total_records": total_records,
        "dest_document_id": dest_document_id,
    }

    if run_id:
        _evict_stale_cache_entries()
        _dry_run_cache[run_id] = {
            "src_matched": src_matched_rows,
            "dst_matched": dst_matched_rows,
            "unmatched_src": src_work.to_dict("records"),
            "unmatched_dst": dest_work.to_dict("records"),
            "counts": result_counts,
            # Read by build_dry_run_excel's Summary sheet ("Unmatched Count / Amount")
            "unmatched_count": unmatched_count,
            "unmatched_amount": round(unmatched_amount, 4),
            "_created_at": time.time(),
        }
        result["run_id"] = run_id
        result["_src_work"] = src_work
        result["_dest_work"] = dest_work
        result["_col_lookup"] = col_lookup
        result["_default_mapping_dict"] = default_mapping_dict

    if persist_mode:
        result["matched_pairs"] = matched_pairs_list
        result["consumed_ids"] = list(consumed_ids)

    if llm_progress_task:
        return result, llm_deferred_rules
    return result, []


def _extract_txn_ids(remaining_columns_val):
    """Extract Txn_ID and Bank_Ref_ID from remaining_columns JSON."""
    if not remaining_columns_val:
        return "", ""
    try:
        if isinstance(remaining_columns_val, str):
            parsed = json.loads(remaining_columns_val)
        else:
            parsed = remaining_columns_val
        if isinstance(parsed, dict):
            return str(parsed.get("Txn_ID", "")), str(parsed.get("Bank_Ref_ID", ""))
    except (json.JSONDecodeError, TypeError):
        pass
    return "", ""


def _parse_remaining(remaining_columns_val):
    """Parse remaining_columns JSON once, return dict or None."""
    if not remaining_columns_val:
        return None
    try:
        if isinstance(remaining_columns_val, str):
            return json.loads(remaining_columns_val)
        return remaining_columns_val
    except (json.JSONDecodeError, TypeError):
        return None


def build_dry_run_excel(run_id):
    """Build Excel from dry-run cache and save to file. Returns file path."""
    if run_id not in _dry_run_cache:
        raise ValueError(f"No dry-run data found for run_id: {run_id}")

    cache = _dry_run_cache[run_id]
    src_matched = cache.get("src_matched", [])
    dst_matched = cache.get("dst_matched", [])
    unmatched_src = cache.get("unmatched_src", [])
    unmatched_dst = cache.get("unmatched_dst", [])
    counts = cache.get("counts", {})

    BASE_DIR = os.path.dirname(os.path.abspath(__file__))
    ROOT_DIR = os.path.dirname(BASE_DIR)
    DOWNLOAD_DIR = os.path.join(ROOT_DIR, "downloads")
    os.makedirs(DOWNLOAD_DIR, exist_ok=True)

    # Cleanup stale Excel files (> 2 hours old)
    try:
        for f in os.listdir(DOWNLOAD_DIR):
            if f.startswith("dry_run_") and f.endswith(".xlsx"):
                fpath = os.path.join(DOWNLOAD_DIR, f)
                if time.time() - os.path.getmtime(fpath) > 7200:
                    os.remove(fpath)
    except OSError:
        pass

    filename = f"dry_run_{run_id}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.xlsx"
    path = os.path.join(DOWNLOAD_DIR, filename)

    wb = openpyxl.Workbook()
    wb.remove(wb.active)

    total_matched = 0
    total_unmatched = 0

    # ── 1. Matched per rule — separate Source and Dest columns ──
    if counts:
        for rule_name, rule_data in counts.items():
            if isinstance(rule_data, dict):
                count = rule_data.get("count", 0)
                amount = rule_data.get("amount", 0)
            else:
                count = rule_data
                amount = 0
            total_matched += count
            # Excel sheet titles: max 31 chars, no []:*?/\ characters
            _safe_title = "".join("_" if ch in '[]:*?/\\' else ch for ch in str(rule_name))
            ws = wb.create_sheet(f"Matched_{_safe_title[:23]}")

            # Group matched rows by side and rule
            src_rows = [r for r in src_matched if r.get("Side") == "source" and r.get("Match Remark") == rule_name]
            dst_rows = [r for r in src_matched if r.get("Side") == "dest" and r.get("Match Remark") == rule_name]
            if dst_matched:
                dst_rows.extend([r for r in dst_matched if r.get("Side") == "dest" and r.get("Match Remark") == rule_name])
            
            max_rows = max(len(src_rows), len(dst_rows))
            
            for i in range(max_rows):
                src_row = src_rows[i] if i < len(src_rows) else None
                dst_row = dst_rows[i] if i < len(dst_rows) else None
                
                row_idx = i + 2
                col_idx = 1
                
                def _get_src_fields(row, _parse_remaining=_parse_remaining):
                    if not row:
                        return "", "", "", "", "", "", "", ""
                    rem_raw = row.get("remaining_columns") or ""
                    rem_parsed = _parse_remaining(rem_raw) if rem_raw else None
                    txn_id, bank_ref = _extract_txn_ids(rem_parsed)
                    dt = row.get("Transaction Date") or row.get("datetime") or ""
                    amt = row.get("Transaction Amount") or row.get("amount") or ""
                    if not dt and rem_parsed:
                        dt = rem_parsed.get("Date") or rem_parsed.get("transaction_date") or ""
                    if not amt and rem_parsed:
                        amt = rem_parsed.get("Amount") or rem_parsed.get("transaction_amount") or ""
                    return (dt or ""), \
                           amt or "", \
                           row.get("References") or row.get("references") or "", \
                           row.get("Batch No") or row.get("batch_no") or "", \
                           row.get("File ID") or row.get("file_id") or "", \
                           txn_id, bank_ref, rem_raw
                
                def _get_dst_fields(row, _parse_remaining=_parse_remaining):
                    if not row:
                        return "", "", "", "", "", "", "", ""
                    rem_raw = row.get("remaining_columns") or ""
                    rem_parsed = _parse_remaining(rem_raw) if rem_raw else None
                    txn_id, bank_ref = _extract_txn_ids(rem_parsed)
                    dt = row.get("Transaction Date") or row.get("datetime") or ""
                    amt = row.get("Transaction Amount") or row.get("amount") or ""
                    if not dt and rem_parsed:
                        dt = rem_parsed.get("Date") or rem_parsed.get("transaction_date") or ""
                    if not amt and rem_parsed:
                        amt = rem_parsed.get("Amount") or rem_parsed.get("transaction_amount") or ""
                    return (dt or ""), \
                           amt or "", \
                           row.get("References") or row.get("references") or "", \
                           row.get("Batch No") or row.get("batch_no") or "", \
                           row.get("File ID") or row.get("file_id") or "", \
                           txn_id, bank_ref, rem_raw
                
                src_dt, src_amt, src_refs, src_bn, src_fid, src_txn, src_bank, src_rem = _get_src_fields(src_row)
                dst_dt, dst_amt, dst_refs, dst_bn, dst_fid, dst_txn, dst_bank, dst_rem = _get_dst_fields(dst_row)
                
                # Source columns
                ws.cell(row=row_idx, column=col_idx, value=src_dt)
                ws.cell(row=row_idx, column=col_idx+1, value=src_amt)
                ws.cell(row=row_idx, column=col_idx+2, value=src_refs)
                ws.cell(row=row_idx, column=col_idx+3, value=src_bn)
                ws.cell(row=row_idx, column=col_idx+4, value=src_fid)
                ws.cell(row=row_idx, column=col_idx+5, value=src_txn)
                ws.cell(row=row_idx, column=col_idx+6, value=src_bank)
                ws.cell(row=row_idx, column=col_idx+7, value=src_rem)
                
                # Destination columns
                ws.cell(row=row_idx, column=col_idx+8, value=dst_dt)
                ws.cell(row=row_idx, column=col_idx+9, value=dst_amt)
                ws.cell(row=row_idx, column=col_idx+10, value=dst_refs)
                ws.cell(row=row_idx, column=col_idx+11, value=dst_bn)
                ws.cell(row=row_idx, column=col_idx+12, value=dst_fid)
                ws.cell(row=row_idx, column=col_idx+13, value=dst_txn)
                ws.cell(row=row_idx, column=col_idx+14, value=dst_bank)
                ws.cell(row=row_idx, column=col_idx+15, value=dst_rem)

            # Headers
            ws.cell(row=1, column=1, value="Transaction Date (Source)")
            ws.cell(row=1, column=2, value="Transaction Amount (Source)")
            ws.cell(row=1, column=3, value="References (Source)")
            ws.cell(row=1, column=4, value="Batch No (Source)")
            ws.cell(row=1, column=5, value="File ID (Source)")
            ws.cell(row=1, column=6, value="Txn_ID (Source)")
            ws.cell(row=1, column=7, value="Bank_Ref_ID (Source)")
            ws.cell(row=1, column=8, value="Remaining Columns (Source)")
            ws.cell(row=1, column=9, value="Transaction Date (Dest)")
            ws.cell(row=1, column=10, value="Transaction Amount (Dest)")
            ws.cell(row=1, column=11, value="References (Dest)")
            ws.cell(row=1, column=12, value="Batch No (Dest)")
            ws.cell(row=1, column=13, value="File ID (Dest)")
            ws.cell(row=1, column=14, value="Txn_ID (Dest)")
            ws.cell(row=1, column=15, value="Bank_Ref_ID (Dest)")
            ws.cell(row=1, column=16, value="Remaining Columns (Dest)")

            # Add summary row
            summary_row = max_rows + 2
            ws.cell(row=summary_row, column=1, value="Total").font = openpyxl.styles.Font(bold=True)
            ws.cell(row=summary_row, column=2, value=amount)
            ws.cell(row=summary_row, column=6, value=count)

    # ── 2. Unmatched rows — separate Source and Dest columns ──
    ws_unmatched = wb.create_sheet("Unmatched")
    
    unmatched_src_rows = []
    for row in unmatched_src:
        rem = row.get("remaining_columns") if isinstance(row, dict) else None
        txn_id, bank_ref = _extract_txn_ids(rem)
        dt = row.get("datetime") or ""
        amt = row.get("amount") or ""
        if not dt and isinstance(rem, str) and rem:
            try:
                rdata = json.loads(rem)
                dt = rdata.get("Date") or ""
            except (json.JSONDecodeError, TypeError):
                pass
        if not amt and isinstance(rem, str) and rem:
            try:
                rdata = json.loads(rem)
                amt = rdata.get("Amount") or ""
            except (json.JSONDecodeError, TypeError):
                pass
        unmatched_src_rows.append({
            "Transaction Date": dt,
            "Transaction Amount": amt,
            "References": row.get("references") or "",
            "Batch No": row.get("batch_no") or "",
            "File ID": row.get("file_id") or "",
            "Txn_ID": txn_id,
            "Bank_Ref_ID": bank_ref,
            "remaining_columns": rem or "",
        })
        total_unmatched += 1
    
    unmatched_dst_rows = []
    for row in unmatched_dst:
        rem = row.get("remaining_columns") if isinstance(row, dict) else None
        txn_id, bank_ref = _extract_txn_ids(rem)
        dt = row.get("datetime") or ""
        amt = row.get("amount") or ""
        if not dt and isinstance(rem, str) and rem:
            try:
                rdata = json.loads(rem)
                dt = rdata.get("Date") or ""
            except (json.JSONDecodeError, TypeError):
                pass
        if not amt and isinstance(rem, str) and rem:
            try:
                rdata = json.loads(rem)
                amt = rdata.get("Amount") or ""
            except (json.JSONDecodeError, TypeError):
                pass
        unmatched_dst_rows.append({
            "Transaction Date": dt,
            "Transaction Amount": amt,
            "References": row.get("references") or "",
            "Batch No": row.get("batch_no") or "",
            "File ID": row.get("file_id") or "",
            "Txn_ID": txn_id,
            "Bank_Ref_ID": bank_ref,
            "remaining_columns": rem or "",
        })
        total_unmatched += 1
    
    max_unmatched = max(len(unmatched_src_rows), len(unmatched_dst_rows))
    
    if max_unmatched > 0:
        for i in range(max_unmatched):
            row_idx = i + 2
            col_idx = 1
            
            src_row = unmatched_src_rows[i] if i < len(unmatched_src_rows) else None
            dst_row = unmatched_dst_rows[i] if i < len(unmatched_dst_rows) else None
            
            # Source columns
            if src_row:
                ws_unmatched.cell(row=row_idx, column=col_idx, value=src_row.get("Transaction Date", ""))
                ws_unmatched.cell(row=row_idx, column=col_idx+1, value=src_row.get("Transaction Amount") or "")
                ws_unmatched.cell(row=row_idx, column=col_idx+2, value=src_row.get("References") or "")
                ws_unmatched.cell(row=row_idx, column=col_idx+3, value=src_row.get("Batch No") or "")
                ws_unmatched.cell(row=row_idx, column=col_idx+4, value=src_row.get("File ID") or "")
                ws_unmatched.cell(row=row_idx, column=col_idx+5, value=src_row.get("Txn_ID", ""))
                ws_unmatched.cell(row=row_idx, column=col_idx+6, value=src_row.get("Bank_Ref_ID", ""))
                ws_unmatched.cell(row=row_idx, column=col_idx+7, value=src_row.get("remaining_columns", ""))
            else:
                for c in range(1, 8):
                    ws_unmatched.cell(row=row_idx, column=c, value="")
            
            # Dest columns
            if dst_row:
                ws_unmatched.cell(row=row_idx, column=col_idx+8, value=dst_row.get("Transaction Date", ""))
                ws_unmatched.cell(row=row_idx, column=col_idx+9, value=dst_row.get("Transaction Amount") or "")
                ws_unmatched.cell(row=row_idx, column=col_idx+10, value=dst_row.get("References") or "")
                ws_unmatched.cell(row=row_idx, column=col_idx+11, value=dst_row.get("Batch No") or "")
                ws_unmatched.cell(row=row_idx, column=col_idx+12, value=dst_row.get("File ID") or "")
                ws_unmatched.cell(row=row_idx, column=col_idx+13, value=dst_row.get("Txn_ID", ""))
                ws_unmatched.cell(row=row_idx, column=col_idx+14, value=dst_row.get("Bank_Ref_ID", ""))
                ws_unmatched.cell(row=row_idx, column=col_idx+15, value=dst_row.get("remaining_columns", ""))
            else:
                for c in range(9, 16):
                    ws_unmatched.cell(row=row_idx, column=c, value="")
        
        # Headers
        # Headers
        ws_unmatched.cell(row=1, column=1, value="Transaction Date (Source)")
        ws_unmatched.cell(row=1, column=2, value="Transaction Amount (Source)")
        ws_unmatched.cell(row=1, column=3, value="References (Source)")
        ws_unmatched.cell(row=1, column=4, value="Batch No (Source)")
        ws_unmatched.cell(row=1, column=5, value="File ID (Source)")
        ws_unmatched.cell(row=1, column=6, value="Txn_ID (Source)")
        ws_unmatched.cell(row=1, column=7, value="Bank_Ref_ID (Source)")
        ws_unmatched.cell(row=1, column=8, value="Remaining Columns (Source)")
        ws_unmatched.cell(row=1, column=9, value="Transaction Date (Dest)")
        ws_unmatched.cell(row=1, column=10, value="Transaction Amount (Dest)")
        ws_unmatched.cell(row=1, column=11, value="References (Dest)")
        ws_unmatched.cell(row=1, column=12, value="Batch No (Dest)")
        ws_unmatched.cell(row=1, column=13, value="File ID (Dest)")
        ws_unmatched.cell(row=1, column=14, value="Txn_ID (Dest)")
        ws_unmatched.cell(row=1, column=15, value="Bank_Ref_ID (Dest)")
        ws_unmatched.cell(row=1, column=16, value="Remaining Columns (Dest)")
        
        summary_row = max_unmatched + 2
        ws_unmatched.cell(row=summary_row, column=1, value="Total").font = openpyxl.styles.Font(bold=True)
        ws_unmatched.cell(row=summary_row, column=2, value=total_unmatched)

    # ── 3. Summary sheet ──
    ws_summary = wb.create_sheet("Summary")
    headers = ["Rule Name", "Matched Count", "Matched Amount", "Status"]
    for c_idx, h in enumerate(headers, 1):
        ws_summary.cell(row=1, column=c_idx, value=h)
    row_idx = 2
    for rule_name, rule_data in counts.items():
        ws_summary.cell(row=row_idx, column=1, value=rule_name)
        ws_summary.cell(row=row_idx, column=2, value=rule_data.get("count", 0))
        ws_summary.cell(row=row_idx, column=3, value=rule_data.get("amount", 0))
        ws_summary.cell(row=row_idx, column=4, value="Matched")
        row_idx += 1
    ws_summary.cell(row=row_idx, column=1, value="Unmatched")
    ws_summary.cell(row=row_idx, column=2, value=total_unmatched)
    ws_summary.cell(row=row_idx, column=4, value="Unmatched")

    # ── 4. Total summary row ──
    row_idx += 1
    ws_summary.cell(row=row_idx, column=1, value="Total").font = openpyxl.styles.Font(bold=True)
    ws_summary.cell(row=row_idx, column=2, value=total_matched + total_unmatched)
    row_idx += 1

    # ── 5. Unmatched counts per rule from cache ──
    row_idx += 1
    ws_summary.cell(row=row_idx, column=1, value="Unmatched Count").font = openpyxl.styles.Font(bold=True)
    ws_summary.cell(row=row_idx, column=2, value=cache.get("unmatched_count", 0))
    row_idx += 1
    ws_summary.cell(row=row_idx, column=1, value="Unmatched Amount").font = openpyxl.styles.Font(bold=True)
    ws_summary.cell(row=row_idx, column=2, value=cache.get("unmatched_amount", 0))

    wb.save(path)
    wb.close()
    import gc as _gc
    _gc.collect()
    return path


_LLM_FULL_ROW_COLS = ("references", "batch_no", "file_id", "remaining_columns", "checksum")


def _restore_llm_full_rows(layer_result, src_df, dest_df):
    """LLM layer output rows only carry refs/date/amount/record_id. Bring back the full row
    data (references, batch_no, file_id, remaining_columns, checksum) for both sides by
    record_id, so dry-run sheets and persisted pairs have IDs/refs like the other layers.
    `src_df` / `dest_df` must be the frames the LLM layer was run on. Mutates layer_result."""
    for sfx, df in (("_x", src_df), ("_y", dest_df)):
        rid_col = f"record_id{sfx}"
        if df is None or "record_id" not in df.columns or rid_col not in layer_result.columns:
            continue
        lookup = df.drop_duplicates("record_id").set_index("record_id")
        for c in _LLM_FULL_ROW_COLS:
            if c in lookup.columns:
                layer_result[f"{c}{sfx}"] = layer_result[rid_col].map(lookup[c])
    return layer_result


def _build_llm_layer_info(rule, col_lookup, default_mapping_dict):
    """Extract LLM layer configuration from a rule for async execution."""
    tol_amount, tol_time, tol_date = _extract_rule_tolerance(rule)
    mapping_dict = _get_rule_mapping(rule, col_lookup, default_mapping_dict)
    return {
        "rule_name": rule.get("rule_name", ""),
        "mapping_dict": mapping_dict,
        "tol_amount": tol_amount,
        "tol_time": tol_time,
        "tol_date": tol_date,
    }


def _run_llm_sync_thread(src_work, dest_work, col_lookup, default_mapping_dict, rules_with_llm, run_id, persist_mode=False, _source_document_id=None, _dest_document_id=None, _company_id=None, _user_id=None):
    """
    Run the full async LLM pipeline inside a background thread with its own event loop.
    All progress is sent to the frontend via ws_manager.push_progress which bridges
    from this thread to the main uvicorn event loop → WebSocket.
    """
    import asyncio
    from matching_engine import MatchingEngine

    def _can_parse_json_object(val):
        if not val:
            return False
        try:
            parsed = json.loads(val) if isinstance(val, str) else val
            return isinstance(parsed, dict)
        except (json.JSONDecodeError, TypeError):
            return False

    def _get(row, *attrs):
        for a in attrs:
            try:
                v = getattr(row, a, None)
                if v is not None:
                    return v
            except Exception:
                pass
        return None

    async def _async_run():
        # Work on local copies (assigning to the outer names here would make them
        # local to this function and raise UnboundLocalError on first use)
        src_work_l = src_work if src_work is not None else pd.DataFrame()
        dest_work_l = dest_work if dest_work is not None else pd.DataFrame()
        src_matched_rows = []
        dst_matched_rows = []
        matched_counts_per_rule = {}
        matched_amounts_per_rule = {}
        llm_matched_pairs = []
        llm_consumed_ids = set()
        layer_matches = {}
        rules_map = {}
        def _rule_name_of(info):
            return info.get("rule_name") or (info.get("rule") or {}).get("rule_name", "") or "LLM"

        for rule_info in rules_with_llm:
            rn = _rule_name_of(rule_info)
            rule = rule_info.get("rule")
            if rule:
                rules_map[rn] = rule.get("rule_id", "")

        for rule_info in rules_with_llm:
            rule_name = _rule_name_of(rule_info)
            mapping_dict = rule_info["mapping_dict"]
            tol_amount, tol_time, tol_date = rule_info["tol_amount"], rule_info["tol_time"], rule_info["tol_date"]

            matching = MatchingEngine(tol_amount, tol_time, tol_date, mapping_dict)

            async def progress_cb(completed=0, total=0, matched_count=0, pct=0, completed_all=False, _rn=rule_name):
                # Per-rule progress only. The single terminal "llm_complete" event
                # (with totals and per-rule counts) is sent once all LLM rules finish.
                push_progress(run_id, {
                    "type": "llm_progress",
                    "run_id": run_id,
                    "rule_name": _rn,
                    "llm_count": matched_count,
                    "completed": completed,
                    "total": total,
                    "pct": 100 if completed_all else pct,
                    "matched_so_far": matched_count,
                })

            try:
                if src_work_l.empty or dest_work_l.empty:
                    layer_result = pd.DataFrame()
                    await progress_cb(completed=0, total=0, matched_count=0, pct=100, completed_all=True)
                else:
                    layer_result = await matching._layer5_llm_async(src_work_l, dest_work_l, progress_callback=progress_cb)
                if layer_result is not None and not layer_result.empty:
                    _restore_llm_full_rows(layer_result, src_work_l, dest_work_l)

                    matched_src_ids = set(layer_result["record_id_x"].dropna().tolist())
                    matched_dst_ids = set(layer_result["record_id_y"].dropna().tolist())
                    src_work_l = src_work_l[~src_work_l["record_id"].isin(matched_src_ids)]
                    dest_work_l = dest_work_l[~dest_work_l["record_id"].isin(matched_dst_ids)]

                    matched_counts_per_rule[rule_name] = len(set(matched_src_ids)) + len(set(matched_dst_ids))
                    src_amount = 0.0
                    dest_amount = 0.0
                    if "amount_x" in layer_result.columns:
                        src_amount = float(layer_result["amount_x"].astype(float).dropna().sum())
                    elif "amount" in layer_result.columns:
                        src_amount = float(layer_result["amount"].astype(float).dropna().sum()) * 2
                    if "amount_y" in layer_result.columns:
                        dest_amount = float(layer_result["amount_y"].astype(float).dropna().sum())
                    matched_amounts_per_rule[rule_name] = src_amount + dest_amount

                    for mrow in layer_result.itertuples(index=False):
                        src_rid = mrow.record_id_x
                        dst_rid = mrow.record_id_y
                        if persist_mode and src_rid:
                            llm_consumed_ids.add(str(src_rid))
                            llm_consumed_ids.add(str(dst_rid))
                            src_pair = {
                                "record_id": str(src_rid),
                                "side": "source",
                                "amount": str(_get(mrow, 'amount_x', 'amount') or ""),
                                "datetime": str(_get(mrow, 'datetime_x', 'datetime') or ""),
                                "references": json.loads(_get(mrow, 'references_x') or "null") if _get(mrow, 'references_x') and _can_parse_json_object(_get(mrow, 'references_x')) else (_get(mrow, 'references_x') or ""),
                                "batch_no": str(_get(mrow, 'batch_no_x') or ""),
                                "file_id": str(_get(mrow, 'file_id_x') or ""),
                                "match_remark": rule_name,
                                "company_id": _company_id or "",
                                "created_by": _user_id or "",
                                "match_rule_id": rules_map.get(rule_name, ""),
                                "remaining_columns": _get(mrow, 'remaining_columns_x') or "",
                                "dest_record_id": str(dst_rid),
                                "checksum": str(_get(mrow, 'checksum_x') or ""),
                            }
                            dst_pair = {
                                "record_id": str(dst_rid),
                                "side": "dest",
                                "amount": str(_get(mrow, 'amount_y', 'amount') or ""),
                                "datetime": str(_get(mrow, 'datetime_y', 'datetime') or ""),
                                "references": json.loads(_get(mrow, 'references_y') or "null") if _get(mrow, 'references_y') and _can_parse_json_object(_get(mrow, 'references_y')) else (_get(mrow, 'references_y') or ""),
                                "batch_no": str(_get(mrow, 'batch_no_y') or ""),
                                "file_id": str(_get(mrow, 'file_id_y') or ""),
                                "match_remark": rule_name,
                                "company_id": _company_id or "",
                                "created_by": _user_id or "",
                                "match_rule_id": rules_map.get(rule_name, ""),
                                "remaining_columns": _get(mrow, 'remaining_columns_y') or "",
                                "src_record_id": str(src_rid),
                                "checksum": str(_get(mrow, 'checksum_y') or ""),
                            }
                            llm_matched_pairs.extend([src_pair, dst_pair])
                        if run_id:
                            src_data = {
                                "Transaction Date": _get(mrow, 'datetime_x', 'datetime') or "",
                                "Transaction Amount": _get(mrow, 'amount_x', 'amount') or "",
                                "References": _get(mrow, 'references_x') or "",
                                "Batch No": _get(mrow, 'batch_no_x') or "",
                                "File ID": _get(mrow, 'file_id_x') or "",
                                "Match Remark": rule_name,
                                "Side": "source",
                                "remaining_columns": _get(mrow, 'remaining_columns_x') or "",
                            }
                            dst_data = {
                                "Transaction Date": _get(mrow, 'datetime_y', 'datetime') or "",
                                "Transaction Amount": _get(mrow, 'amount_y', 'amount') or "",
                                "References": _get(mrow, 'references_y') or "",
                                "Batch No": _get(mrow, 'batch_no_y') or "",
                                "File ID": _get(mrow, 'file_id_y') or "",
                                "Match Remark": rule_name,
                                "Side": "dest",
                                "remaining_columns": _get(mrow, 'remaining_columns_y') or "",
                            }
                            src_matched_rows.append(src_data)
                            dst_matched_rows.append(dst_data)
                            layer_matches[mrow.record_id_x] = rule_name
                            layer_matches[mrow.record_id_y] = rule_name
            except Exception as e:
                logger.warning(f"[test_auto_recon] layer exception for {rule_name}: {e}")
                push_progress(run_id, {
                    "type": "llm_error",
                    "run_id": run_id,
                    "rule_name": rule_name,
                    "error": str(e),
                })

        # Update cache
        if run_id and run_id in _dry_run_cache:
            _dry_run_cache[run_id]["src_matched"].extend(src_matched_rows)
            _dry_run_cache[run_id]["dst_matched"].extend(dst_matched_rows)
            # Same {"count", "amount"} shape as the sync layers
            for _rn, _cnt in matched_counts_per_rule.items():
                _dry_run_cache[run_id]["counts"][_rn] = {
                    "count": _cnt,
                    "amount": round(matched_amounts_per_rule.get(_rn, 0.0), 4),
                }
            # Unmatched lists must exclude rows the LLM just matched
            _dry_run_cache[run_id]["unmatched_src"] = src_work_l.to_dict("records")
            _dry_run_cache[run_id]["unmatched_dst"] = dest_work_l.to_dict("records")

        unmatched_count = len(src_work_l) + len(dest_work_l)
        unmatched_amount = 0.0
        try:
            if not src_work_l.empty:
                unmatched_amount += float(src_work_l["amount"].astype(float).dropna().sum())
            if not dest_work_l.empty:
                unmatched_amount += float(dest_work_l["amount"].astype(float).dropna().sum())
        except (ValueError, TypeError):
            pass

        # LLM matches reduce what is left unmatched — keep the Summary sheet totals in step
        if run_id and run_id in _dry_run_cache:
            _dry_run_cache[run_id]["unmatched_count"] = unmatched_count
            _dry_run_cache[run_id]["unmatched_amount"] = round(unmatched_amount, 4)

        push_progress(run_id, {
            "type": "llm_complete",
            "run_id": run_id,
            "llm_count": sum(matched_counts_per_rule.values()),
            "llm_amount": round(sum(matched_amounts_per_rule.values()), 4),
            "matched_counts_per_rule": matched_counts_per_rule,
            "unmatched_count": unmatched_count,
            "unmatched_amount": round(unmatched_amount, 4),
        })

        try:
            excel_path = build_dry_run_excel(run_id)
            push_progress(run_id, {
                "type": "excel_ready",
                "run_id": run_id,
                "file_path": excel_path,
                "file_name": os.path.basename(excel_path),
                "download_url": f"/test-auto-recon-download?run_id={run_id}",
                "llm_matched_count": sum(matched_counts_per_rule.values()),
                "llm_matched_amount": round(sum(matched_amounts_per_rule.values()), 4),
            })
        except Exception as e:
            push_progress(run_id, {
                "type": "excel_error",
                "run_id": run_id,
                "error": str(e),
            })

        if persist_mode and llm_matched_pairs and _source_document_id and _dest_document_id:
            _persist_conn = None
            try:
                from psycopg2.extras import Json as JsonAdapter
                _persist_conn = engine.raw_connection()
                cur = _persist_conn.cursor()
                try:
                    json_pairs = JsonAdapter(_dedupe_pairs_by_record(llm_matched_pairs))
                    consumed_ids_pg = _pg_array(list(llm_consumed_ids), is_uuid=True) if llm_consumed_ids else None
                    # NOTE: setting .autocommit on the pool proxy returned by raw_connection()
                    # does not reach psycopg2, so the work was rolled back on close.
                    # Commit explicitly instead.
                    cur.execute("""SELECT * FROM public.SP_PERSIST_MATCH_RESULTS(
                        %s::uuid, %s::uuid, %s, %s::uuid[], %s::uuid, %s::uuid, %s
                    )""", (
                        str(_source_document_id),
                        str(_dest_document_id),
                        json_pairs,
                        consumed_ids_pg,
                        _company_id if _company_id else None,
                        _user_id if _user_id else None,
                        0,
                    ))
                    row = cur.fetchone()
                    _persist_conn.commit()
                finally:
                    cur.close()

                if row:
                    records_inserted = int(row[0] or 0)
                    records_deleted = int(row[1] or 0)
                else:
                    records_inserted = 0
                    records_deleted = 0
                push_progress(run_id, {
                    "type": "llm_persist_done",
                    "run_id": run_id,
                    "records_inserted": records_inserted,
                    "records_deleted": records_deleted,
                })
            except Exception as e:
                logger.error(f"[llm_layer] persist failed for run {run_id}: {e}", exc_info=True)
                try:
                    if _persist_conn is not None:
                        _persist_conn.rollback()
                except Exception:
                    pass
                push_progress(run_id, {
                    "type": "llm_persist_error",
                    "run_id": run_id,
                    "error": str(e),
                })
            finally:
                if _persist_conn is not None:
                    _persist_conn.close()

    def _runner():
        try:
            return asyncio.run(_async_run())
        except Exception as e:
            # Never leave the client waiting: always send a terminal event
            logger.error(f"[llm_layer] run {run_id} failed: {e}", exc_info=True)
            push_progress(run_id, {"type": "llm_error", "run_id": run_id, "error": str(e)})

    return _runner()


async def _run_llm_layer_async(src_work, dest_work, col_lookup, default_mapping_dict, rules_with_llm, run_id, persist_mode=False):
    """
    Run LLM layers in a background thread. All progress goes through ws_manager.push_progress
    which bridges from the thread to the main event loop → WebSocket.
    """
    from concurrent.futures import ThreadPoolExecutor
    import asyncio
    import functools

    # Pass a callable to the executor — calling _run_llm_sync_thread here would run
    # asyncio.run() on the uvicorn loop ("cannot be called from a running event loop")
    thread_func = functools.partial(
        _run_llm_sync_thread,
        src_work, dest_work, col_lookup, default_mapping_dict,
        rules_with_llm, run_id, persist_mode,
        None, None, None, None,
    )

    loop = asyncio.get_running_loop()
    with ThreadPoolExecutor(max_workers=1) as executor:
        future = loop.run_in_executor(executor, thread_func)
        await future


async def _run_llm_layer_async_with_persist(
    src_work, dest_work, col_lookup, default_mapping_dict, rules_with_llm, run_id,
    source_document_id, dest_document_id, company_id=None, user_id=None,
):
    """
    Run LLM layers in a background thread (same as _run_llm_layer_async).
    Persist mode adds DB SP calls for LLM results. All progress via ws_manager.
    """
    from concurrent.futures import ThreadPoolExecutor
    import asyncio
    import functools

    thread_func = functools.partial(
        _run_llm_sync_thread,
        src_work, dest_work, col_lookup, default_mapping_dict,
        rules_with_llm, run_id, persist_mode=True,
        _source_document_id=str(source_document_id),
        _dest_document_id=str(dest_document_id),
        _company_id=company_id or "",
        _user_id=user_id or "",
    )

    loop = asyncio.get_running_loop()
    with ThreadPoolExecutor(max_workers=1) as executor:
        future = loop.run_in_executor(executor, thread_func)
        await future


async def test_auto_recon(
    source_document_id: str = Form(...),
    skip_llm: bool = False,
):
    """Step 6: ONE call for rules. Dry-run matching, returns run_id."""
    logger = logging.getLogger(__name__)
    logger.info(f"[test_auto_recon] START document={source_document_id}")

    run_id = str(uuid_mod.uuid4())
    try:
        conn = engine.raw_connection()
        try:
            result, llm_deferred = _run_matching_with_rules(conn, source_document_id, run_id=run_id, llm_progress_task=not skip_llm)
        finally:
            conn.close()

        if isinstance(result, dict):
            result["run_id"] = run_id
            result["layers_pending"] = ["llm"] if (llm_deferred and not skip_llm) else []

            # Internal working state for the LLM task — never part of the API response
            _src_work = result.pop("_src_work", None)
            _dest_work = result.pop("_dest_work", None)
            _col_lookup = result.pop("_col_lookup", {}) or {}
            _default_mapping = result.pop("_default_mapping_dict", None)
            src_rows = len(_src_work) if _src_work is not None and not _src_work.empty else 0
            dest_rows = len(_dest_work) if _dest_work is not None and not _dest_work.empty else 0

            # Launch async LLM task in background (only if not skipping)
            if not skip_llm and llm_deferred:
                logger.info(f"[test_auto_recon] Launching async LLM task, deferred rules={len(llm_deferred)}, unmatched={src_rows}/{dest_rows}")
                loop = asyncio.get_running_loop()
                loop.create_task(
                    _run_llm_layer_async(
                        _src_work,
                        _dest_work,
                        _col_lookup,
                        _default_mapping,
                        llm_deferred,
                        run_id,
                        persist_mode=False,
                    )
                )
        return result
    except Exception as e:
        logger.error(f"[test_auto_recon] ERROR: {e}", exc_info=True)
        return {"status_code": 500, "error": str(e)}


def auto_recon_db(
    background_tasks: BackgroundTasks = None,
    source_document_id: str = Form(...),
    skip_llm: bool = False,
    company_id: str = "",
    user_id: str = None,
):
    """Step 6B: Run matching, persist matched pairs to DB via SP, delete consumed rows."""
    logger = logging.getLogger(__name__)
    logger.info(f"[auto_recon_db] START document={source_document_id}")

    try:
        conn = engine.raw_connection()
        try:
            # Generate a run_id for WebSocket progress
            run_id = str(uuid_mod.uuid4())
            
            # Run matching in sync mode (layers 0-4) with LLM deferred
            try:
                result, llm_deferred = _run_matching_with_rules(
                    conn, source_document_id, run_id=run_id, persist_mode=True, llm_progress_task=not skip_llm, company_id=company_id, user_id=user_id
                )
                # Extract dest_document_id from the matching result
                if "error" in result:
                    return {"status_code": 400, **result}
            except Exception as e:
                import traceback
                logger.error(f"[auto_recon_db] _run_matching_with_rules ERROR: {e}", exc_info=True)
                return {"status_code": 500, "error": str(e)}
            
            matched_pairs = _dedupe_pairs_by_record(result.pop("matched_pairs", []))
            consumed_ids = result.pop("consumed_ids", set())
            dest_document_id = result.pop("dest_document_id", None)
            
            result["run_id"] = run_id
            result["layers_pending"] = ["llm"] if (llm_deferred and not skip_llm) else []

            # Persist sync results IMMEDIATELY (don't wait for LLM)
            sync_inserted = 0
            sync_deleted = 0
            try:
                from psycopg2.extras import Json as JsonAdapter
                cur_sync = conn.cursor()
                try:
                    json_pairs_sync = JsonAdapter(matched_pairs) if matched_pairs else None
                    consumed_pg_sync = _pg_array(list(consumed_ids), is_uuid=True) if consumed_ids else None
                    cur_sync.execute("""SELECT * FROM public.SP_PERSIST_MATCH_RESULTS(
                        %s::uuid, %s::uuid, %s, %s::uuid[], %s::uuid, %s::uuid, %s
                    )""", (
                        str(source_document_id),
                        str(dest_document_id),
                        json_pairs_sync,
                        consumed_pg_sync,
                        company_id or None,
                        user_id or None,
                        0,
                    ))
                    sync_row = cur_sync.fetchone()
                    sync_inserted = int(sync_row[0] or 0) if sync_row else 0
                    sync_deleted = int(sync_row[1] or 0) if sync_row else 0
                finally:
                    cur_sync.close()
                    conn.commit()
            except Exception as e:
                logger.error(f"[auto_recon_db] Sync persist ERROR: {e}", exc_info=True)

            # Replace in-memory counts with actual DB persist counts
            result["sync_inserted"] = sync_inserted
            result["sync_deleted"] = sync_deleted
            result["matched_records"] = sync_inserted

            # Internal working state for the LLM task — never part of the API response
            _src_work = result.pop("_src_work", None)
            _dest_work = result.pop("_dest_work", None)
            _col_lookup = result.pop("_col_lookup", {}) or {}
            _default_mapping = result.pop("_default_mapping_dict", None)
            src_rows = len(_src_work) if _src_work is not None and not _src_work.empty else 0
            dest_rows = len(_dest_work) if _dest_work is not None and not _dest_work.empty else 0

            if not skip_llm:
                logger.info(f"[auto_recon_db] Launching async LLM task, deferred rules={len(llm_deferred)}, unmatched={src_rows}/{dest_rows}")
                loop = asyncio.get_running_loop()
                async_task = loop.create_task(
                    _run_llm_layer_async_with_persist(
                        _src_work,
                        _dest_work,
                        _col_lookup,
                        _default_mapping,
                        llm_deferred,
                        run_id,
                        source_document_id,
                        dest_document_id,
                        company_id=company_id,
                        user_id=user_id,
                    )
                )
                def _task_done_callback(task):
                    try:
                        exc = task.exception()
                        if exc:
                            logger.error(f"[auto_recon_db] Async LLM task failed: {exc}", exc_info=True)
                    except Exception:
                        pass
                
                async_task.add_done_callback(_task_done_callback)

            return result
        finally:
            # The async LLM task opens its own connection, so this one can always close
            conn.close()
    except Exception as e:
        logger.error(f"[auto_recon_db] ERROR: {e}", exc_info=True)
        return {"status_code": 500, "error": str(e)}
