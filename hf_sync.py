"""Hugging Face Parquet sync with idempotent legacy migration & Pre-Write Schema Quality Gate."""

from __future__ import annotations

import os
import re
import tempfile
import time
from pathlib import Path
from typing import Callable, Iterable, Tuple

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

CJK_RE = re.compile(r"[\u3400-\u9fff\uf900-\ufaff]")
TZ_HINT_RE = re.compile(r"(?:Z|[+-]\d{2}:?\d{2}|\b(?:GMT|UTC)\b)\s*$", re.IGNORECASE)
HKO_12_RE = re.compile(r"^\d{12}(?:\.0)?$")
YMD_8_RE = re.compile(r"^\d{8}(?:\.0)?$")
NUMERIC_DTYPE_NAMES = {"float64", "float32", "int64", "Int64", "int32", "Int32"}
BOOL_DTYPE_NAMES = {"bool", "boolean"}
UTC_TS_DTYPE_NAMES = {"timestamp_utc", "datetime64[us, UTC]", "datetime64[ns, UTC]"}


def has_cjk(text: str) -> bool:
    return bool(CJK_RE.search(str(text)))


def to_snake_case(name: str) -> str:
    s = str(name).replace("\r", " ").replace("\n", " ").strip()
    s = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", s)
    s = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", s)
    s = re.sub(r"[^a-zA-Z0-9]+", "_", s)
    s = re.sub(r"_+", "_", s).strip("_").lower()
    return s


def drop_cjk_and_unnamed_cols(df: pd.DataFrame) -> pd.DataFrame:
    keep = [
        c
        for c in df.columns
        if not has_cjk(str(c)) and not str(c).strip().lower().startswith("unnamed:")
    ]
    return df[keep].copy()


def _clean_string_series(series: pd.Series) -> pd.Series:
    if isinstance(series.dtype, pd.DatetimeTZDtype) or pd.api.types.is_datetime64_any_dtype(series):
        return series.astype("string")
    out = series.astype("string").str.strip()
    return out


def parse_numeric_series(series: pd.Series) -> pd.Series:
    if pd.api.types.is_numeric_dtype(series) and not pd.api.types.is_bool_dtype(series):
        return pd.to_numeric(series, errors="coerce").astype("float64")
    cleaned = (
        series.astype("string")
        .str.strip()
        .str.replace(",", "", regex=False)
        .str.replace("%", "", regex=False)
    )
    cleaned = cleaned.replace({"": pd.NA, "-": pd.NA, "--": pd.NA, "N/A": pd.NA, "n/a": pd.NA, "None": pd.NA, "null": pd.NA, "nan": pd.NA})
    return pd.to_numeric(cleaned, errors="coerce").astype("float64")


def parse_int_series(series: pd.Series, allow_nullable: bool = True) -> pd.Series:
    num = parse_numeric_series(series).round()
    if not allow_nullable and not num.isna().any():
        return num.astype("int64")
    return num.astype("Int64")


def parse_bool_series(series: pd.Series) -> pd.Series:
    if pd.api.types.is_bool_dtype(series):
        return series.astype("boolean")
    mapping = {
        "true": True,
        "t": True,
        "1": True,
        "1.0": True,
        "y": True,
        "yes": True,
        "false": False,
        "f": False,
        "0": False,
        "0.0": False,
        "n": False,
        "no": False,
    }
    norm = series.astype("string").str.strip().str.lower()
    mapped = norm.map(mapping)
    return pd.Series(mapped, index=series.index, dtype="boolean")


def _as_utc_us(dt: pd.Series) -> pd.Series:
    if hasattr(dt.dt, "as_unit"):
        return dt.dt.as_unit("us")
    return dt


def to_hkt_and_utc_columns(
    series: pd.Series,
    default_tz: str = "Asia/Hong_Kong",
    dayfirst: bool = False,
) -> Tuple[pd.Series, pd.Series]:
    """Parse timestamps of heterogeneous legacy/raw formats into canonical HKT ISO & UTC timestamp[us]."""
    if len(series) == 0:
        empty_hkt = pd.Series(pd.array([], dtype="string"), index=series.index)
        empty_utc = pd.Series(pd.DatetimeIndex([], tz="UTC").as_unit("us"), index=series.index)
        return empty_hkt, empty_utc

    if isinstance(series.dtype, pd.DatetimeTZDtype):
        dt_utc = _as_utc_us(series.dt.tz_convert("UTC"))
    elif pd.api.types.is_datetime64_any_dtype(series):
        dt_utc = _as_utc_us(
            series.dt.tz_localize(default_tz, ambiguous="NaT", nonexistent="NaT").dt.tz_convert("UTC")
        )
    else:
        raw = series.astype("string").str.strip()
        raw = raw.replace({"": pd.NA, "None": pd.NA, "nan": pd.NA, "NaT": pd.NA, "<NA>": pd.NA})
        dt_utc = pd.Series(pd.NaT, index=series.index, dtype="datetime64[us, UTC]")

        non_null_mask = raw.notna()
        if non_null_mask.any():
            vals = raw[non_null_mask]

            # 1) HKO compact 12-digit timestamps: YYYYMMDDHHMM(.0)
            m12 = vals.str.match(HKO_12_RE)
            if m12.any():
                c12 = vals[m12].str.replace(r"\.0$", "", regex=True)
                p12 = pd.to_datetime(c12, format="%Y%m%d%H%M", errors="coerce")
                p12 = p12.dt.tz_localize(default_tz, ambiguous="NaT", nonexistent="NaT").dt.tz_convert("UTC")
                dt_utc.loc[c12.index] = _as_utc_us(p12)

            # 2) Compact 8-digit dates: YYYYMMDD(.0)
            rem_mask = ~m12
            m8 = pd.Series(False, index=vals.index)
            if rem_mask.any():
                m8.loc[rem_mask] = vals[rem_mask].str.match(YMD_8_RE)
            if m8.any():
                c8 = vals[m8].str.replace(r"\.0$", "", regex=True)
                p8 = pd.to_datetime(c8, format="%Y%m%d", errors="coerce")
                p8 = p8.dt.tz_localize(default_tz, ambiguous="NaT", nonexistent="NaT").dt.tz_convert("UTC")
                dt_utc.loc[c8.index] = _as_utc_us(p8)

            # 3) General strings: split tz-aware vs naive
            rem2 = vals[~(m12 | m8)]
            if len(rem2) > 0:
                tz_mask = rem2.str.contains(TZ_HINT_RE)
                if tz_mask.any():
                    p_tz = pd.to_datetime(rem2[tz_mask], utc=True, format="mixed", dayfirst=dayfirst, errors="coerce")
                    dt_utc.loc[p_tz.index] = _as_utc_us(p_tz)
                if (~tz_mask).any():
                    p_naive = pd.to_datetime(rem2[~tz_mask], format="mixed", dayfirst=dayfirst, errors="coerce")
                    if isinstance(p_naive.dtype, pd.DatetimeTZDtype):
                        p_naive = p_naive.dt.tz_convert("UTC")
                    else:
                        p_naive = p_naive.dt.tz_localize(default_tz, ambiguous="NaT", nonexistent="NaT").dt.tz_convert("UTC")
                    dt_utc.loc[p_naive.index] = _as_utc_us(p_naive)

    dt_hkt = dt_utc.dt.tz_convert("Asia/Hong_Kong")
    ts_hkt = dt_hkt.dt.strftime("%Y-%m-%dT%H:%M:%S+08:00").astype("string")
    ts_hkt = ts_hkt.where(dt_utc.notna(), pd.NA)
    return ts_hkt, dt_utc


def _apply_dtypes(df: pd.DataFrame, enforce_dtypes: dict[str, str]) -> pd.DataFrame:
    out = df.copy()
    for col, dtype in enforce_dtypes.items():
        if col not in out.columns:
            continue
        if dtype in ("float64", "float32"):
            out[col] = parse_numeric_series(out[col]).astype(dtype)
        elif dtype == "int64":
            out[col] = parse_int_series(out[col], allow_nullable=False)
        elif dtype in ("Int64", "Int32", "int32"):
            out[col] = parse_int_series(out[col], allow_nullable=True)
        elif dtype in BOOL_DTYPE_NAMES:
            out[col] = parse_bool_series(out[col])
        elif dtype in UTC_TS_DTYPE_NAMES:
            _, dt_utc = to_hkt_and_utc_columns(out[col], default_tz="UTC")
            out[col] = dt_utc
        elif dtype == "string":
            out[col] = _clean_string_series(out[col])
        else:
            out[col] = out[col].astype(dtype)
    return out


def validate_schema_quality_gate(
    df: pd.DataFrame,
    repo_id: str,
    enforce_dtypes: dict[str, str] | None = None,
    numeric_cols: Iterable[str] | None = None,
) -> None:
    """Pre-write Quality Gate: blocks CJK headers, malformed headers, and string-typed numerics."""
    if df.columns.duplicated().any():
        dups = df.columns[df.columns.duplicated()].tolist()
        raise ValueError(f"[QualityGate] {repo_id}: duplicate columns detected: {dups}")

    cjk_cols = [str(c) for c in df.columns if has_cjk(str(c))]
    if cjk_cols:
        raise ValueError(f"[QualityGate] {repo_id}: CJK characters in column names: {cjk_cols[:10]}")

    bad_headers = [
        str(c)
        for c in df.columns
        if str(c).strip().lower().startswith("unnamed:")
        or "\n" in str(c)
        or "\r" in str(c)
        or "|" in str(c)
    ]
    if bad_headers:
        raise ValueError(f"[QualityGate] {repo_id}: malformed column names: {bad_headers[:10]}")

    declared_numeric = set(numeric_cols or [])
    declared_bool: set[str] = set()
    declared_utc_ts: set[str] = set()
    if enforce_dtypes:
        for col, dtype in enforce_dtypes.items():
            if dtype in NUMERIC_DTYPE_NAMES:
                declared_numeric.add(col)
            elif dtype in BOOL_DTYPE_NAMES:
                declared_bool.add(col)
            elif dtype in UTC_TS_DTYPE_NAMES:
                declared_utc_ts.add(col)

    for col in sorted(declared_numeric):
        if col not in df.columns:
            continue
        ser = df[col]
        if not (pd.api.types.is_numeric_dtype(ser) and not pd.api.types.is_bool_dtype(ser)):
            raise TypeError(
                f"[QualityGate] {repo_id}: numeric column '{col}' has non-numeric dtype '{ser.dtype}'"
            )

    for col in sorted(declared_bool):
        if col not in df.columns:
            continue
        ser = df[col]
        if not pd.api.types.is_bool_dtype(ser):
            raise TypeError(
                f"[QualityGate] {repo_id}: boolean column '{col}' has non-boolean dtype '{ser.dtype}'"
            )

    for col in sorted(declared_utc_ts):
        if col not in df.columns:
            continue
        ser = df[col]
        if not isinstance(ser.dtype, pd.DatetimeTZDtype):
            raise TypeError(
                f"[QualityGate] {repo_id}: timestamp column '{col}' is not tz-aware datetime64 ('{ser.dtype}')"
            )


def _finalize_string_columns(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    for col in out.columns:
        if out[col].dtype == "object" or str(out[col].dtype) in ("str", "large_string"):
            out[col] = out[col].astype("string")
    return out


def merge_and_validate_df(
    old_df: pd.DataFrame | None,
    new_df: pd.DataFrame,
    repo_id: str,
    pk_cols: list[str] | None = None,
    enforce_dtypes: dict[str, str] | None = None,
    normalizer: Callable[[pd.DataFrame], pd.DataFrame] | None = None,
    numeric_cols: list[str] | None = None,
    sort_by_pk: bool = False,
    assert_unique_pk: bool = False,
) -> pd.DataFrame:
    """Idempotently migrate historical DataFrame, merge with new rows, assert zero row loss, and run Quality Gate."""
    clean_new = new_df.loc[:, ~new_df.columns.duplicated()].copy()
    if normalizer is not None:
        clean_new = normalizer(clean_new)
    clean_new = clean_new.loc[:, ~clean_new.columns.duplicated()].copy()

    existing_unique_rows = 0
    if old_df is not None and not old_df.empty:
        clean_old = old_df.loc[:, ~old_df.columns.duplicated()].copy()
        orig_old_len = len(clean_old)
        if normalizer is not None:
            clean_old = normalizer(clean_old)
        clean_old = clean_old.loc[:, ~clean_old.columns.duplicated()].copy()
        assert len(clean_old) >= orig_old_len, (
            f"Legacy migration dropped rows in {repo_id}: {orig_old_len} -> {len(clean_old)}"
        )

        if enforce_dtypes:
            clean_old = _apply_dtypes(clean_old, enforce_dtypes)
            clean_new = _apply_dtypes(clean_new, enforce_dtypes)

        clean_old = _finalize_string_columns(clean_old)
        clean_new = _finalize_string_columns(clean_new)

        old_dedupe_cols = [c for c in (pk_cols or []) if c in clean_old.columns]
        if not old_dedupe_cols:
            old_dedupe_cols = [c for c in clean_old.columns if c not in ("ingested_utc", "ingested_hkt")]
        existing_unique_rows = len(clean_old.drop_duplicates(subset=old_dedupe_cols, keep="last"))

        # Align columns cleanly to avoid all-NA concat dtype drift
        all_cols = list(dict.fromkeys(list(clean_new.columns) + [c for c in clean_old.columns if c not in clean_new.columns]))
        clean_old = clean_old.reindex(columns=all_cols)
        clean_new = clean_new.reindex(columns=all_cols)
        combined = pd.concat([clean_old, clean_new], ignore_index=True)
    else:
        combined = clean_new

    combined = combined.loc[:, ~combined.columns.duplicated()].copy()

    if enforce_dtypes:
        combined = _apply_dtypes(combined, enforce_dtypes)

    combined = _finalize_string_columns(combined)

    active_pk_cols = [c for c in (pk_cols or []) if c in combined.columns]
    dedupe_cols = active_pk_cols if active_pk_cols else [
        c for c in combined.columns if c not in ("ingested_utc", "ingested_hkt")
    ]
    combined = combined.drop_duplicates(subset=dedupe_cols, keep="last")

    if sort_by_pk and active_pk_cols:
        combined = combined.sort_values(by=active_pk_cols, na_position="last")
    combined = combined.reset_index(drop=True)

    # Zero historical row loss check (allows deduplicating exact duplicates in legacy data)
    if existing_unique_rows > 0:
        assert len(combined) >= existing_unique_rows, (
            f"Historical row loss in {repo_id}: existing unique rows={existing_unique_rows}, merged={len(combined)}"
        )

    if assert_unique_pk and active_pk_cols:
        dup_count = int(combined.duplicated(subset=active_pk_cols).sum())
        assert dup_count == 0, f"Primary key violation in {repo_id}: {dup_count} duplicate rows found."

    validate_schema_quality_gate(
        combined,
        repo_id=repo_id,
        enforce_dtypes=enforce_dtypes,
        numeric_cols=numeric_cols,
    )
    return combined


def sync_monthly_parquet_to_hf(
    new_df: pd.DataFrame,
    repo_id: str,
    month_str: str,
    pk_cols: list[str] | None = None,
    enforce_dtypes: dict[str, str] | None = None,
    normalizer: Callable[[pd.DataFrame], pd.DataFrame] | None = None,
    numeric_cols: list[str] | None = None,
    sort_by_pk: bool = False,
    assert_unique_pk: bool = False,
) -> int:
    """Auto-create repo if needed -> Pull -> Migrate & Merge -> Validate -> Atomic Push to HF."""
    if new_df is None or new_df.empty:
        return 0

    from huggingface_hub import HfApi, hf_hub_download
    from huggingface_hub.errors import RepositoryNotFoundError

    hf_token = os.environ["HF_TOKEN"]
    remote_path = f"data/{month_str}.parquet"
    api = HfApi(token=hf_token)

    # Auto-create brand-new dataset repos and wait briefly for Hub propagation
    if not api.repo_exists(repo_id=repo_id, repo_type="dataset"):
        api.create_repo(repo_id=repo_id, repo_type="dataset", exist_ok=True)
        time.sleep(2.5)

    old_df: pd.DataFrame | None = None
    if api.file_exists(repo_id=repo_id, filename=remote_path, repo_type="dataset"):
        cached_path = hf_hub_download(
            repo_id=repo_id,
            filename=remote_path,
            repo_type="dataset",
            token=hf_token,
        )
        old_df = pd.read_parquet(cached_path)

    combined = merge_and_validate_df(
        old_df=old_df,
        new_df=new_df,
        repo_id=repo_id,
        pk_cols=pk_cols,
        enforce_dtypes=enforce_dtypes,
        normalizer=normalizer,
        numeric_cols=numeric_cols,
        sort_by_pk=sort_by_pk,
        assert_unique_pk=assert_unique_pk,
    )

    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_file = Path(tmpdir) / f"{month_str}.parquet"
        table = pa.Table.from_pandas(combined, preserve_index=False)
        pq.write_table(table, tmp_file, compression="snappy")

        for attempt in range(1, 4):
            try:
                api.upload_file(
                    path_or_fileobj=str(tmp_file),
                    path_in_repo=remote_path,
                    repo_id=repo_id,
                    repo_type="dataset",
                    commit_message=f"Update {remote_path} ({len(combined)} rows)",
                )
                break
            except RepositoryNotFoundError:
                if attempt == 3:
                    raise
                time.sleep(2.5 * attempt)

    print(f"[HF Sync OK] {repo_id}/{remote_path} -> {len(combined)} rows")
    return len(combined)
