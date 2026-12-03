"""
matching_engine.py — Recon 2.0 Core Matching Logic
====================================================

This module is the HEART of the reconciliation system. It implements a
6-layer waterfall matching pipeline that progressively matches source and
destination financial records from strictest to most flexible.

HOW IT WORKS (Waterfall Architecture):
---------------------------------------
Each layer receives ONLY the rows that were NOT matched by previous layers.
This ensures:
  1. No row is matched more than once.
  2. Each layer only sees genuinely unmatched data.
  3. Results are additive and consistent.

LAYER ORDER (strictest → most flexible):
  Layer 0 — Self Knock:     Matches +/- pairs within the SAME file
  Layer 1 — Exact Match:    Exact ref + amount + datetime on src vs dest
  Layer 2 — Tolerance:      Exact ref, but amount/time within tolerance band
  Layer 3 — Subset (N:M):   Grouped many-to-many: multiple rows on one/both sides
                             share same references and their SUMS match within tol
   Layer 4 — Fuzzy:          Same amount/time, but references are fuzzy-matched
                              Runs 4 threshold passes: 80 → 60 → 40 → 20
                              Returns fuzzy score in output and Excel export
  Layer 5 — LLM:            AI-assisted matching for complex/remaining records

IMPORTANT DESIGN NOTES:
  - Layer 3 intentionally skips 1-to-1 pairs (those are handled by Layer 1/2).
  - All datetime comparisons ignore seconds (floored to minute).
  - Amount comparisons use configurable tolerance (tol_amount).
  - Time comparisons use configurable tolerance (tol_time in minutes).
  - Reference columns are matched exactly unless specified (fuzzy is Layer 4).
"""

import asyncio
import concurrent.futures
import json
import logging
import re
import time

import httpx
import os
import numpy as np
import pandas as pd
# pyrefly: ignore [missing-import]
import rapidfuzz.process as fuzz_process
from rapidfuzz.process import extractOne
from rapidfuzz.fuzz import token_sort_ratio
import logging 

logger = logging.getLogger(__name__)


class MatchingEngine:
    """
    Orchestrates all matching layers for a single reconciliation run.

    Parameters
    ----------
    tol_amount : float
        Maximum allowed absolute difference in amount between matched records.
        E.g. tol_amount=10 means amounts within ±10 are considered matching.

    tol_time : int
        Maximum allowed time difference in MINUTES between matched records.
        E.g. tol_time=60 means datetimes within 1 hour are considered matching.

    tol_date : int
        Maximum allowed date difference in DAYS between matched records.
        E.g. tol_date=1 means dates within 1 day are considered matching.
        When tol_date > 0 it takes precedence over tol_time: records are compared by
        calendar date (time of day ignored), |date_src - date_dest| <= tol_date days.
        Applies to the Tolerance, Subset and Fuzzy layers (not Self-knock / Exact).

    mapping : dict
        Column mapping configuration in the form:
        {
          "source": {"datetime": "col", "amount": "col", "references": ["col1", ...]},
          "dest":   {"datetime": "col", "amount": "col", "references": ["col1", ...]},
          "date_mode": "date" | "datetime",
          "date_format": "%d/%m/%Y"   # optional
        }
    """

    def __init__(self, tol_amount, tol_time, tol_date, mapping, percentage_tolerance=None):
        self.tol_amount = float(tol_amount)
        self.tol_time_minutes = int(tol_time) if tol_time is not None else 0
        self.tol_time = pd.Timedelta(minutes=tol_time) if tol_time is not None else None
        self.tol_date_days = int(tol_date) if tol_date is not None else 0
        self.tol_date = pd.Timedelta(days=tol_date) if tol_date is not None else None
        self.tol_pct = float(percentage_tolerance) if percentage_tolerance is not None else None

        # Reference column names as defined in the column mapping.
        # Source refs and dest refs may have different column names but represent
        # the same business concept (e.g. "TxnRef" on source, "Reference" on dest).
        self.src_refs = mapping["source"]["references"]
        self.dest_refs = mapping["dest"]["references"]

    # ============================================================
    # HELPERS
    # ============================================================

    @property
    def _has_dt_tolerance(self):
        """True when any datetime tolerance rule is configured (date takes precedence)."""
        return self.tol_date_days > 0 or self.tol_time is not None

    @property
    def _dt_prefilter_window(self):
        """Loose bound for range pre-filters (never stricter than _dt_within)."""
        if self.tol_date_days > 0:
            return pd.Timedelta(days=self.tol_date_days + 1)
        return self.tol_time

    def _dt_within(self, a, b):
        """Vectorised datetime tolerance check for two aligned Series / datetime64 arrays.

        tol_date > 0 → calendar-day difference: |day(a) - day(b)| <= tol_date days
        otherwise    → exact gap:              |a - b| <= tol_time minutes
        Returns a boolean Series/array (all True when no tolerance is configured).
        """
        a = pd.to_datetime(pd.Series(a) if not isinstance(a, pd.Series) else a)
        b = pd.to_datetime(pd.Series(b) if not isinstance(b, pd.Series) else b)
        a, b = a.reset_index(drop=True), b.reset_index(drop=True)
        if self.tol_date_days > 0:
            ok = (a.dt.normalize() - b.dt.normalize()).abs() <= pd.Timedelta(days=self.tol_date_days)
        elif self.tol_time is not None:
            ok = (a - b).abs() <= self.tol_time
        else:
            ok = pd.Series(True, index=a.index)
        return ok.to_numpy()

    def _normalize_ref_key(self, key):
        """
        Ensure groupby keys are always tuples, even for single-column groups.
        pandas groupby returns a scalar when grouping by a single column,
        but a tuple when grouping by multiple columns. This normalizes both
        cases to a tuple so downstream code can handle them uniformly.
        """
        if isinstance(key, tuple):
            return key
        return (key,)

    def _prepare_df(self, df: pd.DataFrame, ref_cols):
        df = df.copy()

        # Preserve record_id if present (needed by layer outputs and LLM path)
        if "record_id" not in df.columns:
            df["record_id"] = [None] * len(df)

        # Ensure required columns exist
        for c in ref_cols:
            if c not in df.columns:
                df[c] = pd.NA

        if "datetime" not in df.columns:
            df["datetime"] = pd.NaT
        if "amount" not in df.columns:
            df["amount"] = pd.NA

        # Normalize datetime/amount (vectorized)
        df["datetime"] = pd.to_datetime(df["datetime"], errors="coerce").dt.floor("min")
        df["amount"] = pd.to_numeric(df["amount"], errors="coerce")

        # Build refkey vectorized: convert all ref columns to uppercase strings at once.
        # Null / blank / "nan" / "none" values become "" (a plain str, never pd.NA —
        # `if v` on pd.NA raises "boolean value of NA is ambiguous").
        _null_tokens = {"", "NAN", "NA", "NONE", "<NA>", "NAT", "NULL"}
        ref_keys = []
        for c in ref_cols:
            col_vals = df[c].astype(str).str.strip().str.upper()
            col_vals = col_vals.where(~col_vals.isin(_null_tokens) & df[c].notna(), "")
            ref_keys.append(col_vals)

        # Combine into tuple keys (row by row), skipping empty values
        if ref_keys:
            df["_ref_key"] = [tuple(sorted(v for v in vals if v)) for vals in zip(*ref_keys)]
        else:
            df["_ref_key"] = [tuple()] * len(df)

        # Keep rows with datetime, amount, and all refs non-null/non-empty
        ref_cols_with_data = [c for c in ref_cols if c in df.columns]
        df = df.dropna(subset=["datetime", "amount"] + list(set(ref_cols_with_data)))

        # Also filter out rows where refs are "" or "nan" after normalization
        for c in ref_cols_with_data:
            s = df[c].astype(str).str.strip().str.upper()
            df = df[(df[c].notna()) & (~s.isin(["", "NAN"]))]

        return df

    def _rename_dest_refs(self, dest: pd.DataFrame) -> pd.DataFrame:
        # No longer needed since we use order-independent _ref_key
        return dest
    def _make_json_safe(self, df: pd.DataFrame):
        """
        Convert a DataFrame to a list of dicts safe for JSON serialization.
        All values are cast to strings to avoid issues with:
          - pandas Timestamp objects
          - numpy int64/float64 types
          - NaT / NaN values
        Used when sending data to the LLM API.
        """
        return df.map(str).to_dict("records")

    def _build_llm_prompt(self, src_json, dest_json):
        """
        Build the prompt sent to the LLM for Layer 5 matching.
        The LLM is given both source and destination record batches and
        asked to identify matching pairs with a structured JSON response.
        """
        return f"""
You are a financial reconciliation engine.

Match transactions between SOURCE and DEST.

STRICT RULES:
- Amount must match EXACTLY or within tolerance
- Datetime difference must be within tolerance
- References can be fuzzy
- Group rows if needed (subset matching allowed)
- Ignore seconds in datetime; compare only up to minute precision

SOURCE:
{json.dumps(src_json, indent=2)}

DEST:
{json.dumps(dest_json, indent=2)}

OUTPUT STRICT JSON:
[
  {{
    "match_type": "one-to-one|one-to-many|many-to-one|many-to-many",
    "source_indices": [0],
    "dest_indices": [1,2],
    "confidence_score": 0.95,
    "reason": "..."
  }}
]

Return [] if no match.
"""

    def _parse_llm_json(self, text):
        """
        Safely parse JSON returned by the LLM.
        Handles common LLM output issues:
          - Wrapped in markdown code fences (```json ... ```)
          - Extra explanatory text before/after the JSON array
          - Malformed JSON (falls back to empty list)
        """
        if not text:
            return []

        cleaned = text.strip()

        # Remove markdown code fences if present
        cleaned = re.sub(r"^```json", "", cleaned, flags=re.IGNORECASE).strip()
        cleaned = re.sub(r"^```", "", cleaned).strip()
        cleaned = re.sub(r"```$", "", cleaned).strip()

        # Try parsing the whole text as JSON first
        try:
            parsed = json.loads(cleaned)
            return parsed if isinstance(parsed, list) else []
        except Exception:
            pass

        # Fall back: extract the first [...] array found in the text
        first = cleaned.find("[")
        last = cleaned.rfind("]")
        if first != -1 and last != -1 and last > first:
            snippet = cleaned[first:last + 1]
            try:
                parsed = json.loads(snippet)
                return parsed if isinstance(parsed, list) else []
            except Exception:
                return []

        return []

    # ============================================================
    # LAYER 0 — SELF KNOCK
    # ============================================================
    # PURPOSE:
    #   Find rows within the SAME file (source OR destination) where
    #   a positive amount and a negative amount cancel each other out.
    #   These represent internal reversals / corrections.
    #
    # BUSINESS EXAMPLE:
    #   A bank posts a payment of +1000, then reverses it with -1000.
    #   Both entries share the same reference and date. These should be
    #   "self-knocked" (reconciled internally) before comparing to the
    #   other side.
    #
    # MATCH CRITERIA (ALL must be true for a pair to qualify):
    #   - Same reference column values
    #   - Same datetime (floored to minute)
    #   - Exactly 2 rows in the group
    #   - One positive, one negative amount
    #   - sum(amounts) == 0 (i.e. they exactly cancel)
    #
    # NOTE: This runs separately on source (layer0_self_knock) and
    #       destination (layer0_self_knock_dest) DataFrames.
    #       Results from both are combined and those rows are excluded
    #       from all subsequent layers.
    # ============================================================
    def layer0_self_knock(self, df: pd.DataFrame):
        logging.info(f"Layer 0 (Self Knock) started with {len(df)} rows")
        group_cols = ["_ref_key", "datetime"]

        df_clean = self._prepare_df(df, self.src_refs)

        if df_clean.empty:
            return pd.DataFrame()

        # Vectorized: avoid slow groupby().transform(lambda...) by using numpy
        df_clean["_pos"] = (df_clean["amount"] > 0).astype(np.int32)
        df_clean["_neg"] = (df_clean["amount"] < 0).astype(np.int32)

        grp_stats = df_clean.groupby(group_cols, observed=True, sort=False).agg(
            _size=("amount", "size"),
            _total=("amount", "sum"),
            _pos=("_pos", "sum"),
            _neg=("_neg", "sum"),
        ).reset_index()

        mask_filter = (
            (grp_stats["_size"] == 2) &
            (np.abs(grp_stats["_total"].round(2)) == 0) &
            (grp_stats["_pos"] == 1) &
            (grp_stats["_neg"] == 1)
        )
        matched_keys = grp_stats.loc[mask_filter, group_cols]

        # Merge back to filter the original df
        result = df_clean.merge(matched_keys, on=group_cols, how="inner")
        return result.drop(columns=["_pos", "_neg"], errors="ignore")

    # ============================================================
    # LAYER 0 (DEST SIDE) — SELF KNOCK ON DESTINATION
    # ============================================================
    # Same logic as layer0_self_knock but applied to the destination
    # DataFrame, using dest reference column names.
    # ============================================================
    def layer0_self_knock_dest(self, df: pd.DataFrame):
        group_cols = self.dest_refs + ["datetime"]
        df_clean = self._prepare_df(df, self.dest_refs)

        if df_clean.empty:
            return pd.DataFrame()

        df_clean["_pos"] = (df_clean["amount"] > 0).astype(np.int32)
        df_clean["_neg"] = (df_clean["amount"] < 0).astype(np.int32)

        grp_stats = df_clean.groupby(group_cols, observed=True, sort=False).agg(
            _size=("amount", "size"),
            _total=("amount", "sum"),
            _pos=("_pos", "sum"),
            _neg=("_neg", "sum"),
        ).reset_index()

        mask_filter = (
            (grp_stats["_size"] == 2) &
            (np.abs(grp_stats["_total"].round(2)) == 0) &
            (grp_stats["_pos"] == 1) &
            (grp_stats["_neg"] == 1)
        )
        matched_keys = grp_stats.loc[mask_filter, group_cols]

        result = df_clean.merge(matched_keys, on=group_cols, how="inner")
        return result.drop(columns=["_pos", "_neg"], errors="ignore")

    # ============================================================
    # LAYER 1 — EXACT MATCH
    # ============================================================
    # PURPOSE:
    #   Find records where ALL of the following match EXACTLY:
    #     - All mapped reference columns (after renaming dest refs to src names)
    #     - datetime (floored to minute)
    #     - amount (exact numeric equality)
    #
    # MATCH TYPE: Produces all combinations of matching src × dest rows
    #   that share the same key (one-to-one if keys are unique, but if
    #   multiple src/dest rows share the same key, all pairs are returned).
    #
    # ALGORITHM:
    #   1. Build a hash-map from (refs, datetime, amount) → list of src rows
    #   2. Build a hash-map from (refs, datetime, amount) → list of dest rows
    #   3. For each key that appears in BOTH maps, emit all src × dest pairs
    #
    # OUTPUT: DataFrame with columns suffixed _x (source) and _y (dest)
    # ============================================================
    def layer1_exact(self, src: pd.DataFrame, dest: pd.DataFrame):
        logging.info(f"Layer 1 (Exact Match) started | src: {len(src)} dest: {len(dest)}")
        src_work = self._prepare_df(src, self.src_refs)
        dest_work = self._prepare_df(dest, self.dest_refs)

        if src_work.empty or dest_work.empty:
            return pd.DataFrame()

        dest_work = self._rename_dest_refs(dest_work)

        # The exact match key: all refs + datetime + amount
        # Rename amount/datetime to temp names so merge produces suffixed columns
        src_work = src_work.rename(columns={"amount": "__amt", "datetime": "__dt", "references": "__refs"})
        dest_work = dest_work.rename(columns={"amount": "__amt", "datetime": "__dt", "references": "__refs"})

        cols = ["_ref_key", "__dt", "__amt"]

        # One-to-one: number the duplicates of each key on both sides (0, 1, 2 …) and
        # include that rank in the join, so the k-th source row with a key pairs only with
        # the k-th dest row with the same key. A plain merge cross-joins duplicates and
        # uses the same record in several pairs.
        src_work["_src_idx"] = np.arange(len(src_work))
        dest_work["_dst_idx"] = np.arange(len(dest_work))
        src_work["__occ"] = src_work.groupby(cols, sort=False).cumcount()
        dest_work["__occ"] = dest_work.groupby(cols, sort=False).cumcount()

        merged = src_work.merge(dest_work, on=cols + ["__occ"], how="inner", suffixes=("_x", "_y"))
        merged = merged.drop(columns=["__occ"])

        src_work.drop(columns=["_src_idx", "__occ"], inplace=True)
        dest_work.drop(columns=["_dst_idx", "__occ"], inplace=True)

        # Rename merge-key columns back to normal names so itertuples exposes them properly
        renamed = {"__dt": "datetime", "__amt": "amount", "__refs_x": "references_x", "__refs_y": "references_y"}
        for old, new in renamed.items():
            if old in merged.columns:
                merged = merged.rename(columns={old: new})

        return merged

    # ============================================================
    # LAYER 2 — TOLERANCE MATCH
    # ============================================================
    # PURPOSE:
    #   Match records where references match EXACTLY but amount and/or
    #   datetime are within the configured tolerance windows.
    #
    # BUSINESS CASE:
    #   - Payment posted 1 day later than transaction date (time tolerance)
    #   - Bank fee rounds amount slightly differently (amount tolerance)
    #
    # MATCH CRITERIA:
    #   - Reference columns: EXACT match
    #   - Amount: |src_amount - dest_amount| <= tol_amount
    #   - Datetime: |src_datetime - dest_datetime| <= tol_time_minutes
    #
    # OPTIMIZATION:
    #   - Block by ref group (only compare within same reference group)
    #   - Sort dest amounts → binary search for amount window (O(log n))
    #   - Check time tolerance only for amount candidates (reduces work)
    #
    # OUTPUT: DataFrame with _x (source) and _y (dest) suffixed columns
    # ============================================================
    def layer2_tolerance(self, src: pd.DataFrame, dest: pd.DataFrame):
        logging.info(f"Layer 2 (Tolerance) started | src: {len(src)} dest: {len(dest)} | amt_tol: {self.tol_amount} time_tol_min: {self.tol_time_minutes} date_tol_days: {self.tol_date_days}")
        src_work = self._prepare_df(src, self.src_refs)
        dest_work = self._prepare_df(dest, self.dest_refs)

        if src_work.empty or dest_work.empty:
            return pd.DataFrame()

        dest_work = self._rename_dest_refs(dest_work)

        # Vectorized approach: merge on _ref_key, then filter by amount/time tolerance
        src_work["_src_idx"] = np.arange(len(src_work))
        dest_work["_dst_idx"] = np.arange(len(dest_work))

        merged = src_work.merge(dest_work, on="_ref_key", how="inner", suffixes=("_x", "_y"))
        src_work.drop(columns=["_src_idx"], inplace=True)
        dest_work.drop(columns=["_dst_idx"], inplace=True)

        if merged.empty:
            return pd.DataFrame()

        # Filter by amount tolerance (vectorized)
        merged["_amt_diff"] = (merged["amount_x"] - merged["amount_y"]).abs()
        merged = merged[merged["_amt_diff"] <= self.tol_amount]

        if merged.empty:
            return pd.DataFrame()

        # Filter by percentage tolerance (if configured)
        if self.tol_pct is not None:
            max_abs_amt = merged[["amount_x", "amount_y"]].abs().max(axis=1)
            max_abs_amt = max_abs_amt.replace(0, np.nan)
            merged["_pct_diff"] = (merged["_amt_diff"] / max_abs_amt * 100).fillna(0)
            merged = merged[merged["_pct_diff"] <= self.tol_pct]

            if merged.empty:
                return pd.DataFrame()

        # Filter by date / time tolerance (if configured)
        if self._has_dt_tolerance:
            merged = merged[self._dt_within(merged["datetime_x"], merged["datetime_y"])]

            if merged.empty:
                return pd.DataFrame()

        # Drop temp columns
        return merged.drop(columns=["_amt_diff", "_time_diff", "_pct_diff", "_src_idx", "_dst_idx"], errors="ignore")

    # ============================================================
    # LAYER 3 — MANY-TO-MANY SUBSET / GROUP MATCH
    # ============================================================
    # PURPOSE:
    #   Match groups of records where individual rows don't match 1:1, but
    #   GROUPS of rows with the same reference share matching SUMMED amounts.
    #
    # BUSINESS CASE (examples from AutoreconSP.txt reference logic):
    #   - ONE source payment of 5000 split into THREE dest entries of 2000+2000+1000
    #     → 1 src row matched to 3 dest rows (1:N)
    #   - THREE source invoices of 1000+1500+2500 settled by ONE dest batch payment of 5000
    #     → 3 src rows matched to 1 dest row (N:1)
    #   - FOUR source rows with total 8000 matched against FIVE dest rows with total 8000
    #     → 4 src rows matched to 5 dest rows (N:M)
    #
    # CRITICAL DESIGN DECISION — Why Layer 3 skips 1:1 pairs:
    #   If both a src group and a dest group each contain exactly 1 row, that
    #   pair was already handled (or should have been) by Layer 1 (exact) or
    #   Layer 2 (tolerance). Including 1:1 here would create duplicate matches.
    #   → We SKIP any matched group pair where BOTH sides have only 1 row.
    #
    # ALGORITHM:
    #   1. Group source rows by [ref_cols] → compute sum(amount), collect row IDs
    #   2. Group dest rows by [ref_cols] → compute sum(amount), collect row IDs
    #   3. For matching ref_keys:
    #      a. Check |src_group_sum - dest_group_sum| <= tol_amount
    #      b. Check min/max datetime of src group vs dest group within tol_time
    #      c. Skip if both groups have exactly 1 row (that's a 1:1, handled above)
    #   4. For each matched group pair, expand all src rows × all dest rows
    #      → These are the actual row-level match pairs written to reconciled_table
    #
    # MATCH CRITERIA:
    #   - Reference columns: EXACT match (group key)
    #   - sum(src group amounts) ≈ sum(dest group amounts) within tol_amount
    #   - Datetime of group representative within tol_time
    #   - Group size: at least one side has > 1 row (true subset/group match)
    #
    # OUTPUT: DataFrame with _x (source) and _y (dest) suffixed columns,
    #         one row per src-row × dest-row pair in the matched groups.
    # ============================================================
    def layer3_subset(self, src: pd.DataFrame, dest: pd.DataFrame):
        logging.info(f"Layer 3 (N:M Subset) started | src: {len(src)} dest: {len(dest)}")
        src_work = self._prepare_df(src, self.src_refs)
        dest_work = self._prepare_df(dest, self.dest_refs)

        if src_work.empty or dest_work.empty:
            return pd.DataFrame()

        dest_work = self._rename_dest_refs(dest_work)

        # Step 1: Aggregate by _ref_key to find matching groups
        src_agg = src_work.groupby("_ref_key", observed=True, sort=False).agg(
            src_sum=("amount", "sum"),
            src_count=("amount", "size"),
            src_median_dt=("datetime", lambda x: x.median()),
        ).reset_index()

        dest_agg = dest_work.groupby("_ref_key", observed=True, sort=False).agg(
            dst_sum=("amount", "sum"),
            dst_count=("amount", "size"),
            dst_median_dt=("datetime", lambda x: x.median()),
        ).reset_index()

        # Merge aggregated stats
        merged = src_agg.merge(dest_agg, on="_ref_key", how="inner", suffixes=("_s", "_d"))

        # Filter: at least one side has > 1 row (not 1:1)
        merged = merged[(merged["src_count"] > 1) | (merged["dst_count"] > 1)]

        if merged.empty:
            return pd.DataFrame()

        # Filter: amount sum within tolerance
        merged["_sum_diff"] = (merged["src_sum"] - merged["dst_sum"]).abs()
        merged = merged[merged["_sum_diff"] <= self.tol_amount]

        if merged.empty:
            return pd.DataFrame()

        # Filter: percentage tolerance on summed amounts (if configured)
        if self.tol_pct is not None:
            max_sum = merged[["src_sum", "dst_sum"]].abs().max(axis=1)
            max_sum = max_sum.replace(0, np.nan)
            merged["_pct_sum_diff"] = (merged["_sum_diff"] / max_sum * 100).fillna(0)
            merged = merged[merged["_pct_sum_diff"] <= self.tol_pct]

            if merged.empty:
                return pd.DataFrame()

        # Filter: datetime median within date / time tolerance (if configured)
        if self._has_dt_tolerance:
            merged = merged[self._dt_within(merged["src_median_dt"], merged["dst_median_dt"])]

            if merged.empty:
                return pd.DataFrame()

        # Get matched ref keys
        matched_keys = set(merged["_ref_key"].tolist())

        # Process each matched group individually to control memory
        final_rows = []
        src_groups = src_work.groupby("_ref_key", observed=True, sort=False)
        dest_groups = dest_work.groupby("_ref_key", observed=True, sort=False)

        for key in matched_keys:
            s_grp = src_groups.get_group(key) if key in src_groups.groups else None
            d_grp = dest_groups.get_group(key) if key in dest_groups.groups else None
            if s_grp is None or d_grp is None:
                continue

            # Limit cross-join size to prevent memory issues
            if len(s_grp) * len(d_grp) > 500000:  # max 500K rows per group
                continue

            try:
                cross = s_grp.merge(d_grp, how="cross", suffixes=("_x", "_y"))
                final_rows.append(cross)
            except Exception:
                pass

        if not final_rows:
            return pd.DataFrame()

        return pd.concat(final_rows, ignore_index=True)

    # ============================================================
    # LAYER 4 — FUZZY MATCH
    # ============================================================
    # PURPOSE:
    #   Match records where amount and datetime match (within tolerance),
    #   but reference strings are SIMILAR but not identical.
    #
    # BUSINESS CASE:
    #   - "INV-2024-001" vs "INV2024001" (different formatting)
    #   - "PAYMENT TO ACME" vs "ACME CORP PAYMENT" (word reordering)
    #   - Typos in reference numbers
    #
    #   MATCH CRITERIA:
    #   - Amount: EXACT match (no tolerance here — fuzzy refs + tolerant amount = too loose)
    #   - Datetime: within tol_time
    #   - References: fuzzy similarity score >= 20/100 (RapidFuzz token_sort_ratio)
    #
    # THRESHOLDS (4 passes, cumulative):
    #   Pass 1: score >= 80 (strong matches first)
    #   Pass 2: score >= 60 (medium matches)
    #   Pass 3: score >= 40 (weak matches)
    #   Pass 4: score >= 20 (very weak matches)
    #   Each pass only matches rows NOT matched by previous passes
    #
    # OPTIMIZATION:
    #   - Block by exact amount first (only fuzzy-match within same amount bucket)
    #   - Time-window filter before fuzzy (reduces fuzzy candidates dramatically)
    #
    # OUTPUT: DataFrame with _x/_y columns plus "score" (fuzzy similarity 0-100)
    # ============================================================
    def layer4_fuzzy(self, src: pd.DataFrame, dest: pd.DataFrame):
        logging.info(f"Layer 4 (Fuzzy) started | src: {len(src)} dest: {len(dest)}")
        src_cols = [c for c in self.src_refs if c in src.columns]
        dest_cols = [c for c in self.dest_refs if c in dest.columns]

        if not src_cols or not dest_cols:
            return pd.DataFrame()

        src_work = self._prepare_df(src, src_cols)
        dest_work = self._prepare_df(dest, dest_cols)

        if src_work.empty or dest_work.empty:
            return pd.DataFrame()

        src_work[src_cols] = src_work[src_cols].astype(str)
        dest_work[dest_cols] = dest_work[dest_cols].astype(str)

        src_work["ref"] = src_work[src_cols].agg(" ".join, axis=1)
        dest_work["ref"] = dest_work[dest_cols].agg(" ".join, axis=1)

        src_amount_groups = src_work.groupby("amount", sort=False)
        dest_amount_groups = dest_work.groupby("amount", sort=False)

        all_matches = []
        matched_src_indices = set()
        matched_dest_indices = set()

        for threshold in [80, 60, 40, 20]:
            for amt, src_grp in src_amount_groups:
                if src_grp.empty:
                    continue

                if all(i in matched_src_indices for i in src_grp.index):
                    continue

                dest_grp = dest_amount_groups.get_group(amt) if amt in dest_amount_groups.groups else None
                if dest_grp is None or dest_grp.empty:
                    continue

                min_dt_src = src_grp["datetime"].min()
                max_dt_src = src_grp["datetime"].max()
                min_dt_dst = dest_grp["datetime"].min()
                max_dt_dst = dest_grp["datetime"].max()

                if self._has_dt_tolerance:
                    # Cheap range pre-filter; the exact per-pair check happens below.
                    win = self._dt_prefilter_window
                    src_grp = src_grp[
                        (src_grp["datetime"] >= (min_dt_dst - win)) &
                        (src_grp["datetime"] <= (max_dt_dst + win))
                    ]

                    if src_grp.empty:
                        continue

                    dest_grp = dest_grp[
                        (dest_grp["datetime"] >= (min_dt_src - win)) &
                        (dest_grp["datetime"] <= (max_dt_src + win))
                    ]

                    if dest_grp.empty:
                        continue

                unmatched_src_indices = [i for i in src_grp.index if i not in matched_src_indices]
                if not unmatched_src_indices:
                    continue

                src_grp_unmatched = src_grp.loc[unmatched_src_indices]
                unmatched_dest_indices = [i for i in dest_grp.index if i not in matched_dest_indices]
                if not unmatched_dest_indices:
                    continue

                dest_grp_unmatched = dest_grp.loc[unmatched_dest_indices]

                src_refs = src_grp_unmatched["ref"].tolist()
                dest_refs = dest_grp_unmatched["ref"].tolist()

                scores = fuzz_process.cdist(
                    src_refs, dest_refs,
                    scorer=token_sort_ratio,
                    score_cutoff=threshold,
                    dtype=np.int8
                )

                src_indices, dest_indices = np.where(scores >= threshold)

                # Per-pair date / time tolerance (same rule as Layer 2, see _dt_within).
                # The group filter above only bounds each side by the other side's min/max
                # datetime, so in a multi-row group an Aug-1 row could still pair with an Aug-5 row.
                if self._has_dt_tolerance and len(src_indices):
                    s_dt = src_grp_unmatched["datetime"].to_numpy(dtype="datetime64[ns]")
                    d_dt = dest_grp_unmatched["datetime"].to_numpy(dtype="datetime64[ns]")
                    keep = self._dt_within(s_dt[src_indices], d_dt[dest_indices])
                    src_indices, dest_indices = src_indices[keep], dest_indices[keep]

                # One-to-one: take candidate pairs best score first and skip any pair whose
                # source OR destination row is already used (a dest row must never be matched
                # to more than one source row).
                order = np.argsort(-scores[src_indices, dest_indices].astype(np.int16), kind="stable")
                for k in order:
                    s_local, d_local = src_indices[k], dest_indices[k]
                    s_orig_idx = unmatched_src_indices[s_local]
                    d_orig_idx = unmatched_dest_indices[d_local]
                    if s_orig_idx in matched_src_indices or d_orig_idx in matched_dest_indices:
                        continue

                    matched_src_indices.add(s_orig_idx)
                    matched_dest_indices.add(d_orig_idx)

                    s_row = src_grp.loc[s_orig_idx]
                    d_row = dest_grp.loc[d_orig_idx]

                    all_matches.append({
                        **{f"{k}_x": v for k, v in s_row.to_dict().items()},
                        **{f"{k}_y": v for k, v in d_row.to_dict().items()},
                        "score": int(scores[s_local, d_local])
                    })

            logging.info(f"Layer 4 threshold {threshold}: {len(matched_src_indices)} cumulative matches")

        return pd.DataFrame(all_matches)

    def _generate_match_reason(self, layer_name, src_row, dest_row, score=None):
        """
        Generate a human-readable reason for why two records matched.
        Analyzes the match characteristics and returns a descriptive reason.
        """
        reasons = []
        
        src_datetime = src_row.get("datetime", src_row.get("datetime_x", ""))
        dest_datetime = dest_row.get("datetime", dest_row.get("datetime_y", ""))
        src_amount = src_row.get("amount", src_row.get("amount_x", ""))
        dest_amount = dest_row.get("amount", dest_row.get("amount_y", ""))
        
        if layer_name == "Self Knock":
            reasons.append("Self knock: positive and negative amounts with same reference and datetime")
        elif layer_name == "Exact Match":
            reasons.append(f"Exact match: identical references, amount {src_amount}, and datetime {src_datetime}")
        elif layer_name == "Tolerance Match":
            amount_diff = abs(float(src_amount) - float(dest_amount)) if src_amount and dest_amount else 0
            reasons.append(f"Tolerance match: amount diff {amount_diff:.2f}, datetime diff within tolerance")
        elif layer_name == "Subset Match":
            reasons.append("Group match: multiple rows with same references, summed amounts match within tolerance")
        elif layer_name == "Fuzzy Match":
            reasons.append(f"Fuzzy match: similar references (score {score or 0}), exact amount {src_amount}, datetime within tolerance")
        elif layer_name == "LLM Match":
            if score:
                reasons.append(f"LLM-assisted match: semantic similarity (confidence {score:.2f})")
            else:
                reasons.append("LLM-assisted match based on semantic understanding of references and context")
        
        return "; ".join(reasons) if reasons else "Matched by matching algorithm"

    # ============================================================
    # LAYER 5 — LLM MATCHING
    # ============================================================
    # PURPOSE:
    #   Use a Large Language Model (LLM) as a last-resort matcher for records
    #   that no algorithmic layer could match. The LLM has context awareness
    #   and can match based on semantic similarity of references, partial
    #   matches, and complex many-to-many patterns.
    #
    # DESIGN:
    #   - Chunks built by matching date/datetime (temporal grouping)
    #   - Async execution with configurable concurrency (MAX_CONCURRENCY=3)
    #   - Retry logic: up to 2 retries per chunk on failure
    #   - Global deduplication: each row matched at most once across all chunks
    #   - Calls an external Ollama-compatible LLM API (configurable via env vars)
    #   - Generates match reasons for each matched pair
    #
    # ENVIRONMENT VARIABLES:
    #   LLM_URL   — API endpoint (default: Ollama endpoint at osourceglobal.com)
    #   LLM_MODEL — Model name (default: "qwen2.5:14b")
    #
    # NOTE: Layer 5 is disabled on personal PC (skip_llm=True in run_job).
    #       It requires the LLM server to be reachable.
    # ============================================================
    def layer5_llm(self, src: pd.DataFrame, dest: pd.DataFrame, progress_callback=None):
        """
        Sync wrapper around the async LLM matcher.
        Runs on a thread with its own event loop to avoid nested loop issues in FastAPI.
        """
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            # No running loop — use asyncio.run (standalone/worker context)
            return asyncio.run(self._layer5_llm_async(src, dest, progress_callback=progress_callback))
        
        # A loop is already running (FastAPI/uvicorn context).
        # Run in a thread with its own event loop via loop.run_in_executor.
        _self = self
        _src = src
        _dest = dest
        _cb = progress_callback
        def _run():
            return asyncio.run(_self._layer5_llm_async(_src, _dest, progress_callback=_cb))
        # NOTE: this caller is synchronous, so it has to block until the thread finishes.
        # (loop.run_in_executor(...).result() raised InvalidStateError because the asyncio
        # future can't complete while this code holds the loop — LLM results were discarded.)
        try:
            with concurrent.futures.ThreadPoolExecutor(max_workers=1) as executor:
                return executor.submit(_run).result()
        except Exception as e:
            logging.error(f"❌ Layer5 sync wrapper failed: {type(e).__name__}: {e}")
            return pd.DataFrame()

    async def _layer5_llm_async(self, src: pd.DataFrame, dest: pd.DataFrame, progress_callback=None):
        """
        Async implementation of LLM matching.
        Processes src × dest chunk combinations concurrently based on date/datetime grouping.
        """
        MAX_CONCURRENCY = 8      # max simultaneous LLM API calls
        MAX_RETRIES = 2          # retry attempts per chunk on failure
        MAX_CHUNK_SIZE = 10      # max rows per chunk to keep LLM calls manageable

        # Read timeout configurable: 10s was too short for real chunk prompts under concurrency
        timeout = httpx.Timeout(connect=10.0, read=float(os.environ.get("LLM_READ_TIMEOUT", "60")), write=30.0, pool=30.0)

        use_src_cols = self.src_refs + ["_ref_key", "datetime", "amount", "record_id"]
        use_dest_cols = self.dest_refs + ["_ref_key", "datetime", "amount", "record_id"]

        src_work = self._prepare_df(src, self.src_refs)
        dest_work = self._prepare_df(dest, self.dest_refs)

        src_work = src_work[use_src_cols].copy()
        dest_work = dest_work[use_dest_cols].copy()

        if src_work.empty or dest_work.empty:
            logging.info("🔹 Layer5 skipped → source or destination empty after preparation")
            return pd.DataFrame()

        # Add absolute index trackers so we can deduplicate across chunk boundaries
        src_work = src_work.reset_index().rename(columns={"index": "__abs_src_idx"})
        dest_work = dest_work.reset_index().rename(columns={"index": "__abs_dest_idx"})

        # Build chunks based on amount grouping
        MAX_CHUNK_SIZE = 20  # max rows per chunk to keep LLM calls manageable
        def create_amount_chunks(df, abs_idx_col):
            if df.empty:
                return []
            
            df_with_amount = df.copy()
            amount_col = df_with_amount["amount"]
            # Round to 2 decimals for grouping (handles floating point)
            amount_groups = amount_col.round(2).astype(str)
            
            chunks = {}
            for idx, amt_str in amount_groups.items():
                abs_idx = df_with_amount.loc[idx, abs_idx_col]
                if amt_str not in chunks:
                    chunks[amt_str] = []
                chunks[amt_str].append((idx, abs_idx))
            
            result = []
            for amt_str, indices in chunks.items():
                chunk_df = df_with_amount.iloc[[i[0] for i in indices]]
                if len(chunk_df) > MAX_CHUNK_SIZE:
                    for i in range(0, len(chunk_df), MAX_CHUNK_SIZE):
                        result.append((amt_str, chunk_df.iloc[i:i+MAX_CHUNK_SIZE]))
                else:
                    result.append((amt_str, chunk_df))
            
            return result

        src_chunks = create_amount_chunks(src_work, "__abs_src_idx")
        dest_chunks = create_amount_chunks(dest_work, "__abs_dest_idx")

        # Index dest chunks by amount for O(1) lookup instead of scanning all dest chunks
        dest_chunks_by_amount: dict[str, list[tuple[str, pd.DataFrame]]] = {}
        for dest_amt, dest_chunk in dest_chunks:
            dest_chunks_by_amount.setdefault(dest_amt, []).append((dest_amt, dest_chunk))

        semaphore = asyncio.Semaphore(MAX_CONCURRENCY)

        # Track which absolute indices have been matched to prevent double-matching
        matched_src_abs = set()
        matched_dest_abs = set()

        accepted_output_rows = []
        layer5_start = time.time()
        LAYER5_TIMEOUT = float(os.environ.get("LLM_TIMEOUT", "300"))

        # Suppress httpx HTTP request logs — all progress goes through progress_callback → WebSocket
        import logging as _logging
        _logging.getLogger("httpx").setLevel(_logging.WARNING)
        _logging.getLogger("httpcore").setLevel(_logging.WARNING)

        # All (src chunk × dest chunk) pairs with the same amount, in a fixed order.
        # They are sent CONCURRENTLY (bounded by the semaphore) instead of one amount group at
        # a time: sequentially, only the first few groups finished inside LLM_TIMEOUT, so the
        # number of matches depended on server speed and changed between runs.
        pair_specs = []
        for src_amt, src_chunk in src_chunks:
            for _dest_amt, dest_chunk in dest_chunks_by_amount.get(src_amt, []):
                pair_specs.append((src_amt, src_chunk, dest_chunk))
        total_pairs = len(pair_specs)
        completed_pairs = 0
        candidates_so_far = 0

        async with httpx.AsyncClient(timeout=timeout) as client:
            async def _run_pair(src_amt, src_chunk, dest_chunk):
                nonlocal completed_pairs, candidates_so_far
                out = await self._call_llm_chunk(
                    client=client,
                    semaphore=semaphore,
                    src_chunk=src_chunk,
                    dest_chunk=dest_chunk,
                    chunk_label=f"Amount[{src_amt}]",
                    max_retries=MAX_RETRIES,
                )
                completed_pairs += 1
                candidates_so_far += len(out or [])
                if progress_callback:
                    await progress_callback(
                        completed=completed_pairs,
                        total=total_pairs,
                        matched_count=candidates_so_far,
                        pct=round(completed_pairs / total_pairs * 100, 1) if total_pairs else 100,
                    )
                return out

            tasks = [asyncio.ensure_future(_run_pair(*spec)) for spec in pair_specs]
            if tasks:
                remaining = max(0.0, LAYER5_TIMEOUT - (time.time() - layer5_start))
                _done, pending = await asyncio.wait(tasks, timeout=remaining)
                if pending:
                    logging.warning(
                        f"⚠️ Layer5 overall timeout ({LAYER5_TIMEOUT:.0f}s, LLM_TIMEOUT) reached: "
                        f"{len(pending)}/{total_pairs} amount groups did not finish and were skipped"
                    )
                    for t in pending:
                        t.cancel()
                    await asyncio.gather(*pending, return_exceptions=True)

            # Accept in the fixed pair order (not completion order) → deterministic result.
            for t in tasks:
                if t.cancelled():
                    continue
                exc = t.exception()
                if exc is not None:
                    logging.error(f"❌ Layer5 async chunk task failure: {exc}")
                    continue
                chunk_results = t.result() or []
                if not chunk_results:
                    continue
                accepted_pairs = self._accept_chunk_matches(chunk_results, matched_src_abs, matched_dest_abs)
                accepted_output_rows.extend(self._expand_llm_pairs_to_rows(accepted_pairs))

        logging.info(
            f"Layer 5 (LLM): {total_pairs} amount groups sent, {completed_pairs} answered, "
            f"{len(accepted_output_rows)} matched pairs"
        )

        if progress_callback:
            await progress_callback(
                completed=total_pairs,
                total=total_pairs,
                matched_count=len(accepted_output_rows),
                completed_all=True,
            )

        return pd.DataFrame(accepted_output_rows)

    async def _call_llm_chunk(self, client, semaphore, src_chunk, dest_chunk, chunk_label, max_retries=2):
        """
        Make one async LLM API call for a src_chunk × dest_chunk pair.
        Returns a list of enriched match dicts (with absolute index maps for dedup).
        """
        async with semaphore:
            start = time.time()

            # Remove internal index tracking columns before sending to LLM
            src_prompt_df = src_chunk.drop(columns=["__abs_src_idx"], errors="ignore").copy()
            dest_prompt_df = dest_chunk.drop(columns=["__abs_dest_idx"], errors="ignore").copy()

            src_json = self._make_json_safe(src_prompt_df)
            dest_json = self._make_json_safe(dest_prompt_df)

            prompt = self._build_llm_prompt(src_json, dest_json)

            attempt = 0
            while True:
                try:
                    attempt += 1

                    llm_url = os.environ.get("LLM_URL", "https://litellm.osourceglobal.com/v1/chat/completions")
                    llm_model = os.environ.get("LLM_MODEL", "qwen2.5:14b")
                    api_key = os.environ.get("API_KEY", "").strip()
                    
                    headers = {
                        "Content-Type": "application/json",
                    }
                    if api_key:
                        headers["Authorization"] = f"Bearer {api_key}"

                    res = await client.post(
                        llm_url,
                        headers = headers,
                        json = {
                        "model": llm_model,
                        "messages": [
                            {"role": "user", "content": prompt}
                        ],
                        "stream": False,
                        # Deterministic decoding: without these the server samples with its
                        # default temperature and the same data gives different matches per run.
                        "temperature": 0,
                        "top_p": 1,
                        "seed": int(os.environ.get("LLM_SEED", "42")),
                    }
                    )
                    # A 4xx/5xx body has no "choices" and would silently parse as "no matches";
                    # raise so it goes through the retry path instead.
                    res.raise_for_status()

                    payload = res.json()
                    raw_text = payload.get("response", "") or payload.get("choices", [{}])[0].get("message", {}).get("content", "[]")
                    matches = self._parse_llm_json(raw_text)

                    # Enrich each match with absolute index maps for cross-chunk deduplication
                    src_abs_map = src_chunk["__abs_src_idx"].tolist()
                    dest_abs_map = dest_chunk["__abs_dest_idx"].tolist()

                    enriched = []
                    for m in matches:
                        enriched.append({
                            "chunk_label": chunk_label,
                            "match_type": m.get("match_type", "unknown"),
                            "source_indices": m.get("source_indices", []),
                            "dest_indices": m.get("dest_indices", []),
                            "confidence_score": m.get("confidence_score", 0.7),
                            "reason": m.get("reason", ""),
                            "src_abs_map": src_abs_map,
                            "dest_abs_map": dest_abs_map,
                            "src_chunk": src_chunk,
                            "dest_chunk": dest_chunk,
                        })

                    return enriched

                except Exception as e:
                    if attempt <= max_retries:
                        wait_secs = 1.5 * attempt
                        logging.warning(
                            f"⚠️ Layer5 chunk {chunk_label} retry {attempt}/{max_retries} "
                            f"after error: {type(e).__name__}: {e} | waiting {wait_secs} sec"
                        )
                        await asyncio.sleep(wait_secs)
                        continue

                    elapsed = time.time() - start
                    logging.error(
                        f"❌ Layer5 chunk {chunk_label} failed after retries | "
                        f"time={round(elapsed, 2)} sec | error={type(e).__name__}: {e}"
                    )
                    return []

    def _accept_chunk_matches(self, chunk_results, matched_src_abs, matched_dest_abs):
        """
        Greedy global deduplication for LLM results.

        For each candidate match returned by the LLM:
          1. Convert local chunk indices to absolute dataset indices
          2. Skip if ANY source OR destination row was already matched
          3. Accept and register the match (update matched sets)

        This ensures each row appears in at most one match across all chunks.
        """
        accepted = []

        def _conf(m):
            try:
                return float(m.get("confidence_score", 0.7))
            except (TypeError, ValueError):
                return 0.0

        # Highest confidence first (stable), so acceptance doesn't depend on the order
        # the LLM happened to list candidates in.
        for m in sorted(chunk_results, key=_conf, reverse=True):
            src_loc = m.get("source_indices", [])
            dest_loc = m.get("dest_indices", [])

            src_abs_map = m.get("src_abs_map", [])
            dest_abs_map = m.get("dest_abs_map", [])

            try:
                # Map local chunk indices → absolute dataset indices
                src_abs_indices = [src_abs_map[i] for i in src_loc if i < len(src_abs_map)]
                dest_abs_indices = [dest_abs_map[i] for i in dest_loc if i < len(dest_abs_map)]
            except Exception:
                continue

            if not src_abs_indices or not dest_abs_indices:
                continue

            # Reject if any row already matched
            if any(i in matched_src_abs for i in src_abs_indices):
                continue

            if any(i in matched_dest_abs for i in dest_abs_indices):
                continue

            # Accept and register
            matched_src_abs.update(src_abs_indices)
            matched_dest_abs.update(dest_abs_indices)

            accepted.append({
                "match_type": m.get("match_type", "unknown"),
                "confidence_score": m.get("confidence_score", 0.7),
                "reason": m.get("reason", ""),
                "src_abs_indices": src_abs_indices,
                "dest_abs_indices": dest_abs_indices,
                "src_chunk": m.get("src_chunk"),
                "dest_chunk": m.get("dest_chunk"),
            })

        return accepted

    def _expand_llm_pairs_to_rows(self, accepted_pairs):
        """
        Expand accepted LLM match pairs from (group → group) to (row × row) pairs.
        Each accepted pair may cover N src rows × M dest rows.
        Output is one row per src × dest combination (same structure as other layers).
        """
        rows = []

        for item in accepted_pairs:
            src_chunk = item["src_chunk"]
            dest_chunk = item["dest_chunk"]
            match_type = item["match_type"]
            score = item["confidence_score"]

            src_rows = src_chunk[src_chunk["__abs_src_idx"].isin(item["src_abs_indices"])]
            dest_rows = dest_chunk[dest_chunk["__abs_dest_idx"].isin(item["dest_abs_indices"])]

            if src_rows.empty or dest_rows.empty:
                continue

            for _, s in src_rows.iterrows():
                s_dict = s.drop(labels=["__abs_src_idx"], errors="ignore").to_dict()

                for _, d in dest_rows.iterrows():
                    d_dict = d.drop(labels=["__abs_dest_idx"], errors="ignore").to_dict()

                    reason = self._generate_match_reason("LLM Match", s, d, score)

                    rows.append({
                        **{f"{k}_x": v for k, v in s_dict.items()},
                        **{f"{k}_y": v for k, v in d_dict.items()},
                        "score": score,
                        "match_type": match_type,
                        "reason": reason,
                        "index_x": s["__abs_src_idx"],
                        "index_y": d["__abs_dest_idx"],
                    })

        return rows

    # ============================================================
    # ORCHESTRATOR — run_all_layers
    # ============================================================
    # PURPOSE:
    #   Execute all matching layers in sequence (waterfall pattern).
    #   After each layer, matched rows are REMOVED from both src and dest
    #   before the next layer runs.
    #
    # WATERFALL PRINCIPLE:
    #   Layer N only sees rows that were NOT matched by Layers 0 through N-1.
    #   This guarantees:
    #     - No double-matching
    #     - Strictest match wins (layers run from most to least strict)
    #     - Each layer only processes genuinely difficult records
    #
    # PROGRESS TRACKING:
    #   Optional progress_callback receives dict payloads with:
    #     {"status": str, "progress": int 0-100, "layer": str, "count": int, ...}
    #   These are broadcast via WebSocket to the frontend live tracking view.
    #
    # PARAMETERS:
    #   src_df         — Source DataFrame with columns: record_id, datetime, amount, refs...
    #   dest_df        — Destination DataFrame with same structure
    #   progress_callback — Optional callable for WebSocket progress updates
    #   skip_llm       — If True, Layer 5 is skipped (use on personal PC without LLM server)
    #
    # RETURNS dict:
    #   {
    #     "layers": {
    #       "Self Knock": {"matches": DataFrame, "count": int, "time_sec": float},
    #       "Exact Match": {...},
    #       ...
    #     },
    #     "unmatched_src": DataFrame,   ← rows that no layer matched
    #     "unmatched_dest": DataFrame,  ← rows that no layer matched
    #     "total_matched": int,
    #   }
    # ============================================================
    def run_selected_layers(
        self,
        src_df: pd.DataFrame,
        dest_df: pd.DataFrame,
        include_subset: bool = False,
    ) -> dict:
        import time

        results = {}
        src_work = src_df.copy()
        dest_work = dest_df.copy()
        total_matched = 0

        def drop_matched_src(df, matches):
            if matches.empty or "record_id_x" not in matches.columns:
                return df
            ids = matches["record_id_x"].dropna().tolist()
            return df[~df["record_id"].isin(ids)]

        def drop_matched_dest(df, matches):
            if matches.empty or "record_id_y" not in matches.columns:
                return df
            ids = matches["record_id_y"].dropna().tolist()
            return df[~df["record_id"].isin(ids)]

        # Layer 0: Self Knock
        t0 = time.time()
        l0_src = self.layer0_self_knock(src_work)
        l0_dest = self.layer0_self_knock_dest(dest_work)
        l0_combined = pd.concat([l0_src, l0_dest], ignore_index=True)
        t0_time = round(time.time() - t0, 2)
        count0 = len(l0_src) + len(l0_dest)
        results["Self Knock"] = {"matches": l0_combined, "count": count0, "time_sec": t0_time}
        if not l0_src.empty and "record_id" in l0_src.columns:
            src_work = src_work[~src_work["record_id"].isin(l0_src["record_id"].tolist())]
        if not l0_dest.empty and "record_id" in l0_dest.columns:
            dest_work = dest_work[~dest_work["record_id"].isin(l0_dest["record_id"].tolist())]
        total_matched += count0

        # Layer 1: Exact Match
        t1 = time.time()
        l1 = self.layer1_exact(src_work, dest_work)
        t1_time = round(time.time() - t1, 2)
        count1 = len(l1)
        results["Exact Match"] = {"matches": l1, "count": count1, "time_sec": t1_time}
        src_work = drop_matched_src(src_work, l1)
        dest_work = drop_matched_dest(dest_work, l1)
        total_matched += count1

        # Layer 2: Tolerance Match
        t2 = time.time()
        l2 = self.layer2_tolerance(src_work, dest_work)
        t2_time = round(time.time() - t2, 2)
        count2 = len(l2)
        results["Tolerance Match"] = {"matches": l2, "count": count2, "time_sec": t2_time}
        src_work = drop_matched_src(src_work, l2)
        dest_work = drop_matched_dest(dest_work, l2)
        total_matched += count2

        # Layer 3: Subset (only if include_subset=True)
        if include_subset:
            t3 = time.time()
            l3 = self.layer3_subset(src_work, dest_work)
            t3_time = round(time.time() - t3, 2)
            count3 = len(l3)
            results["Subset Match"] = {"matches": l3, "count": count3, "time_sec": t3_time}
            src_work = drop_matched_src(src_work, l3)
            dest_work = drop_matched_dest(dest_work, l3)
            total_matched += count3

        return {
            "layers": results,
            "unmatched_src": src_work,
            "unmatched_dest": dest_work,
            "total_matched": total_matched,
        }

    # ============================================================
    # ORCHESTRATOR — run_all_layers
    # ============================================================
    def run_all_layers(
        self,
        src_df: pd.DataFrame,
        dest_df: pd.DataFrame,
        progress_callback=None,
        skip_llm: bool = False,
    ) -> dict:
        import time

        def push(msg, pct, extra=None):
            """Send progress update via WebSocket callback if registered."""
            if progress_callback:
                payload = {"status": msg, "progress": pct}
                if extra:
                    payload.update(extra)
                progress_callback(payload)

        results = {}
        src_work = src_df.copy()   # working copy — rows removed as they are matched
        dest_work = dest_df.copy() # working copy — rows removed as they are matched
        total_matched = 0

        def drop_matched_src(df, matches):
            """Remove source rows that appear in a layer's match results."""
            if matches.empty or "record_id_x" not in matches.columns:
                return df
            ids = matches["record_id_x"].dropna().tolist()
            return df[~df["record_id"].isin(ids)]

        def drop_matched_dest(df, matches):
            """Remove dest rows that appear in a layer's match results."""
            if matches.empty or "record_id_y" not in matches.columns:
                return df
            ids = matches["record_id_y"].dropna().tolist()
            return df[~df["record_id"].isin(ids)]

        # ── Layer 0: Self Knock ──────────────────────────────────────────
        # Matches internal +/- reversals within source AND within destination.
        # These rows are excluded from all cross-side matching layers.
        push("Running Layer 0: Self Knock...", 10)
        t0 = time.time()
        l0_src = self.layer0_self_knock(src_work)
        l0_dest = self.layer0_self_knock_dest(dest_work)
        l0_combined = pd.concat([l0_src, l0_dest], ignore_index=True)
        t0_time = round(time.time() - t0, 2)
        count0 = len(l0_src) + len(l0_dest)
        results["Self Knock"] = {"matches": l0_combined, "raw_src": l0_src, "raw_dest": l0_dest, "count": count0, "time_sec": t0_time}
        # Remove self-knocked rows from working sets
        if not l0_src.empty and "record_id" in l0_src.columns:
            src_work = src_work[~src_work["record_id"].isin(l0_src["record_id"].tolist())]
        if not l0_dest.empty and "record_id" in l0_dest.columns:
            dest_work = dest_work[~dest_work["record_id"].isin(l0_dest["record_id"].tolist())]
        total_matched += count0
        push("Layer 0 done", 18, {"layer": "Self Knock", "count": count0, "time_sec": t0_time})

        # ── Layer 1: Exact Match ─────────────────────────────────────────
        # Strictest cross-side match: refs + datetime + amount all identical.
        push("Running Layer 1: Exact Match...", 25)
        t1 = time.time()
        l1 = self.layer1_exact(src_work, dest_work)
        t1_time = round(time.time() - t1, 2)
        count1 = len(l1)
        results["Exact Match"] = {"matches": l1, "count": count1, "time_sec": t1_time}
        src_work = drop_matched_src(src_work, l1)
        dest_work = drop_matched_dest(dest_work, l1)
        total_matched += count1
        push("Layer 1 done", 35, {"layer": "Exact Match", "count": count1, "time_sec": t1_time})

        # ── Layer 2: Tolerance Match ─────────────────────────────────────
        # Exact refs, but amount and/or datetime within configured tolerance bands.
        push("Running Layer 2: Tolerance Match...", 42)
        t2 = time.time()
        l2 = self.layer2_tolerance(src_work, dest_work)
        t2_time = round(time.time() - t2, 2)
        count2 = len(l2)
        results["Tolerance Match"] = {"matches": l2, "count": count2, "time_sec": t2_time}
        src_work = drop_matched_src(src_work, l2)
        dest_work = drop_matched_dest(dest_work, l2)
        total_matched += count2
        push("Layer 2 done", 52, {"layer": "Tolerance Match", "count": count2, "time_sec": t2_time})

        # ── Layer 3: N:M Subset / Group Match ───────────────────────────
        # Many-to-many grouped matching: groups of rows with same refs whose
        # SUMMED amounts match. Covers 1:N, N:1, and N:M patterns.
        # 1:1 pairs are explicitly skipped (handled by Layer 1/2 above).
        push("Running Layer 3: N:M Subset Match...", 58)
        t3 = time.time()
        l3 = self.layer3_subset(src_work, dest_work)
        t3_time = round(time.time() - t3, 2)
        count3 = len(l3)
        results["Subset Match"] = {"matches": l3, "count": count3, "time_sec": t3_time}
        src_work = drop_matched_src(src_work, l3)
        dest_work = drop_matched_dest(dest_work, l3)
        total_matched += count3
        push("Layer 3 done", 68, {"layer": "Subset Match", "count": count3, "time_sec": t3_time})

        # ── Layer 4: Fuzzy Match ─────────────────────────────────────────
        # Same amount (exact), datetime within tolerance, but references
        # are only SIMILAR (fuzzy scored >= 80/100) rather than exact.
        push("Running Layer 4: Fuzzy Match...", 74)
        t4 = time.time()
        l4 = self.layer4_fuzzy(src_work, dest_work)
        t4_time = round(time.time() - t4, 2)
        count4 = len(l4)
        results["Fuzzy Match"] = {"matches": l4, "count": count4, "time_sec": t4_time}
        src_work = drop_matched_src(src_work, l4)
        dest_work = drop_matched_dest(dest_work, l4)
        total_matched += count4
        push("Layer 4 done", 83, {"layer": "Fuzzy Match", "count": count4, "time_sec": t4_time})

        # ── Layer 5: LLM Match ───────────────────────────────────────────
        # AI-powered matching for genuinely complex remaining records.
        # Disabled on personal PC (skip_llm=True) — requires LLM API server.
        count5, t5_time = 0, 0.0
        if not skip_llm:
            push("Running Layer 5: LLM Match...", 88)
            t5 = time.time()
            try:
                l5 = self.layer5_llm(src_work, dest_work)
                t5_time = round(time.time() - t5, 2)
                count5 = len(l5)
                results["LLM Match"] = {"matches": l5, "count": count5, "time_sec": t5_time}
                src_work = drop_matched_src(src_work, l5)
                dest_work = drop_matched_dest(dest_work, l5)
                total_matched += count5
            except Exception as e:
                logging.warning(f"Layer 5 (LLM) skipped: {e}")
                results["LLM Match"] = {"matches": pd.DataFrame(), "count": 0, "time_sec": 0.0}
            push("Layer 5 done", 95, {"layer": "LLM Match", "count": count5, "time_sec": t5_time})
        else:
            logging.info("Layer 5 (LLM) skipped — skip_llm=True")
            results["LLM Match"] = {"matches": pd.DataFrame(), "count": 0, "time_sec": 0.0}

        push("Reconciliation complete!", 100)

        # ── Generate match reasons for all matched records ──────────────
        for layer_name, layer_data in results.items():
            matches_df = layer_data.get("matches")
            if matches_df is None or matches_df.empty:
                continue
            
            for idx, row in matches_df.iterrows():
                if "reason" not in row or not row["reason"]:
                    score = row.get("score")
                    reason = self._generate_match_reason(layer_name, row, row, score)
                    matches_df.at[idx, "reason"] = reason

        return {
            "layers": results,
            "unmatched_src": src_work,    # rows from source with no match found
            "unmatched_dest": dest_work,  # rows from dest with no match found
            "total_matched": total_matched,
        }