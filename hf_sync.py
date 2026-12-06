import os
import tempfile
import time
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


def _apply_dtypes(df: pd.DataFrame, enforce_dtypes: dict[str, str]) -> pd.DataFrame:
    out = df.copy()
    for col, dtype in enforce_dtypes.items():
        if col not in out.columns:
            continue
        if dtype == "float64":
            out[col] = pd.to_numeric(out[col], errors="coerce").astype("float64")
        elif dtype == "boolean":
            out[col] = out[col].astype("boolean")
        else:
            out[col] = out[col].astype(dtype)
    return out


def sync_monthly_parquet_to_hf(
    new_df: pd.DataFrame,
    repo_id: str,
    month_str: str,
    pk_cols: list[str] | None = None,
    enforce_dtypes: dict[str, str] | None = None,
    sort_by_pk: bool = False,
    assert_unique_pk: bool = False,
) -> int:
    """Auto-create repo if needed -> Pull -> Merge -> Deduplicate -> Atomic Push to HF."""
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

    # Guard against duplicate column names from raw CSVs (e.g. WSD)
    clean_new = new_df.loc[:, ~new_df.columns.duplicated()].copy()

    if api.file_exists(repo_id=repo_id, filename=remote_path, repo_type="dataset"):
        cached_path = hf_hub_download(
            repo_id=repo_id,
            filename=remote_path,
            repo_type="dataset",
            token=hf_token,
        )
        old_df = pd.read_parquet(cached_path)
        old_df = old_df.loc[:, ~old_df.columns.duplicated()]
        combined = pd.concat([old_df, clean_new], ignore_index=True)
    else:
        combined = clean_new

    combined = combined.loc[:, ~combined.columns.duplicated()]

    if enforce_dtypes:
        combined = _apply_dtypes(combined, enforce_dtypes)

    if pk_cols and (sort_by_pk or assert_unique_pk):
        for col in pk_cols:
            if col in combined.columns:
                combined[col] = combined[col].astype("string")

    for col in combined.columns:
        if combined[col].dtype == "object":
            combined[col] = combined[col].astype("string")

    dedupe_cols = pk_cols if pk_cols else [
        c for c in combined.columns if c not in ("ingested_utc", "ingested_hkt")
    ]
    combined = combined.drop_duplicates(subset=dedupe_cols, keep="last")
    if sort_by_pk and pk_cols:
        combined = combined.sort_values(by=pk_cols)
    combined = combined.reset_index(drop=True)

    if assert_unique_pk and pk_cols:
        dup_count = int(combined.duplicated(subset=pk_cols).sum())
        assert dup_count == 0, f"Primary key violation in {repo_id}: {dup_count} duplicate rows found."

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
