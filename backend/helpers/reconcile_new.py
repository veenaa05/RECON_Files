def _run_llm_sync_thread(src_work, dest_work, col_lookup, default_mapping_dict, rules_with_llm, run_id, persist_mode=False, _source_document_id=None, _dest_document_id=None, _company_id=None, _user_id=None):
    """
    Run the full async LLM pipeline inside a background thread with its own event loop.
    All progress is sent to the frontend via ws_manager.push_progress which bridges
    from this thread to the main uvicorn event loop → WebSocket.
    """
    import asyncio
    from matching_engine import MatchingEngine

    async def _async_run():
        src_matched_rows = []
        dst_matched_rows = []
        matched_counts_per_rule = {}
        matched_amounts_per_rule = {}
        llm_matched_pairs = []
        llm_consumed_ids = set()
        layer_matches = {}

        for rule_info in rules_with_llm:
            rule_name = rule_info["rule_name"]
            mapping_dict = rule_info["mapping_dict"]
            tol_amount, tol_time, tol_date = rule_info["tol_amount"], rule_info["tol_time"], rule_info["tol_date"]

            matching = MatchingEngine(tol_amount, tol_time, tol_date, mapping_dict)

            async def progress_cb(completed=0, total=0, matched_count=0, pct=0, completed_all=False, _rn=rule_name):
                push_progress(run_id, {
                    "type": "llm_complete" if completed_all else "llm_progress",
                    "run_id": run_id,
                    "rule_name": _rn,
                    "llm_count": matched_count,
                    "llm_amount": matched_amounts_per_rule.get(_rn, 0) if completed_all else 0,
                    "completed": completed,
                    "total": total,
                    "pct": pct,
                    "matched_so_far": matched_count,
                })

            try:
                layer_result = matching._layer5_llm_async(src_work, dest_work, progress_callback=progress_cb)
                if layer_result is not None and not layer_result.empty:
                    matched_src_ids = set(layer_result["record_id_x"].dropna().tolist())
                    matched_dst_ids = set(layer_result["record_id_y"].dropna().tolist())
                    src_work = src_work[~src_work["record_id"].isin(matched_src_ids)]
                    dest_work = dest_work[~dest_work["record_id"].isin(matched_dst_ids)]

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
                            def _get(row, *attrs):
                                for a in attrs:
                                    try:
                                        v = getattr(row, a, None)
                                        if v is not None:
                                            return v
                                    except Exception:
                                        pass
                                return None
                            src_pair = {
                                "record_id": str(src_rid),
                                "side": "source",
                                "amount": str(_get(mrow, 'amount_x', 'amount') or ""),
                                "datetime": str(_get(mrow, 'datetime_x', '_temp_datetime_x', 'datetime') or ""),
                                "references": json.loads(_get(mrow, 'references_x', '_temp_references_x') or "null") if _get(mrow, 'references_x', '_temp_references_x') and _can_parse_json_object(_get(mrow, 'references_x', '_temp_references_x')) else (_get(mrow, 'references_x', '_temp_references_x') or ""),
                                "batch_no": str(_get(mrow, 'batch_no_x', '_temp_batch_no_x') or ""),
                                "file_id": str(_get(mrow, 'file_id_x', '_temp_file_id_x') or ""),
                                "match_remark": rule_name,
                                "company_id": _company_id or "",
                                "created_by": _user_id or "",
                                "match_rule_id": rules_map.get(rule_name, ""),
                                "remaining_columns": _get(mrow, 'remaining_columns_x', '_temp_remaining_columns_x') or "",
                                "dest_record_id": str(dst_rid),
                            }
                            dst_pair = {
                                "record_id": str(dst_rid),
                                "side": "dest",
                                "amount": str(_get(mrow, 'amount_y', 'amount') or ""),
                                "datetime": str(_get(mrow, 'datetime_y', '_temp_datetime_y', 'datetime') or ""),
                                "references": json.loads(_get(mrow, 'references_y', '_temp_references_y') or "null") if _get(mrow, 'references_y', '_temp_references_y') and _can_parse_json_object(_get(mrow, 'references_y', '_temp_references_y')) else (_get(mrow, 'references_y', '_temp_references_y') or ""),
                                "batch_no": str(_get(mrow, 'batch_no_y', '_temp_batch_no_y') or ""),
                                "file_id": str(_get(mrow, 'file_id_y', '_temp_file_id_y') or ""),
                                "match_remark": rule_name,
                                "company_id": _company_id or "",
                                "created_by": _user_id or "",
                                "match_rule_id": rules_map.get(rule_name, ""),
                                "remaining_columns": _get(mrow, 'remaining_columns_y', '_temp_remaining_columns_y') or "",
                                "src_record_id": str(src_rid),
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
            _dry_run_cache[run_id]["counts"].update(matched_counts_per_rule)

        unmatched_count = len(src_work) + len(dest_work)
        unmatched_amount = 0.0
        try:
            if not src_work.empty:
                unmatched_amount += float(src_work["amount"].astype(float).dropna().sum())
            if not dest_work.empty:
                unmatched_amount += float(dest_work["amount"].astype(float).dropna().sum())
        except (ValueError, TypeError):
            pass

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
            try:
                from psycopg2.extras import Json as JsonAdapter
                _persist_conn = engine.raw_connection()
                cur = _persist_conn.cursor()
                try:
                    json_pairs = JsonAdapter(llm_matched_pairs)
                    consumed_ids_pg = _pg_array(list(llm_consumed_ids), is_uuid=True) if llm_consumed_ids else None
                    _persist_conn.autocommit = True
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
                _persist_conn.close()
            except Exception as e:
                push_progress(run_id, {
                    "type": "llm_persist_error",
                    "run_id": run_id,
                    "error": str(e),
                })

    return asyncio.run(_async_run())


async def _run_llm_layer_async(src_work, dest_work, col_lookup, default_mapping_dict, rules_with_llm, run_id, persist_mode=False):
    """
    Run LLM layers in a background thread. All progress goes through ws_manager.push_progress
    which bridges from the thread to the main event loop → WebSocket.
    """
    from concurrent.futures import ThreadPoolExecutor
    import asyncio

    thread_func = _run_llm_sync_thread(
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

    thread_func = _run_llm_sync_thread(
        src_work, dest_work, col_lookup, default_mapping_dict,
        rules_with_llm, run_id, persist_mode=True,
        str(source_document_id), str(dest_document_id),
        company_id or "", user_id or "",
    )

    loop = asyncio.get_running_loop()
    with ThreadPoolExecutor(max_workers=1) as executor:
        future = loop.run_in_executor(executor, thread_func)
        await future
