import os
import tempfile
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from huggingface_hub import HfApi, hf_hub_download


def sync_monthly_parquet_to_hf(
    new_df: pd.DataFrame,
    repo_id: str,
    month_str: str,
    pk_cols: list[str] | None = None,
) -> int:
    """Pull -> Merge -> Deduplicate -> Atomic Write -> Push to Hugging Face."""
    if new_df is None or new_df.empty:
        return 0

    hf_token = os.environ["HF_TOKEN"]
    remote_path = f"data/{month_str}.parquet"
    api = HfApi(token=hf_token)

    if api.file_exists(repo_id=repo_id, filename=remote_path, repo_type="dataset"):
        cached_path = hf_hub_download(
            repo_id=repo_id,
            filename=remote_path,
            repo_type="dataset",
            token=hf_token,
        )
        old_df = pd.read_parquet(cached_path)
        combined = pd.concat([old_df, new_df], ignore_index=True)
    else:
        combined = new_df.copy()

    # 統一 object 欄位為 string，避免跨小時合併觸發 PyArrow 型別衝突
    for col in combined.columns:
        if combined[col].dtype == "object":
            combined[col] = combined[col].astype("string")

    dedupe_cols = pk_cols if pk_cols else [
        c for c in combined.columns if c not in ("ingested_utc", "ingested_hkt")
    ]
    combined = combined.drop_duplicates(subset=dedupe_cols, keep="last").reset_index(drop=True)

    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_file = Path(tmpdir) / f"{month_str}.parquet"
        table = pa.Table.from_pandas(combined, preserve_index=False)
        pq.write_table(table, tmp_file, compression="snappy")

        api.upload_file(
            path_or_fileobj=str(tmp_file),
            path_in_repo=remote_path,
            repo_id=repo_id,
            repo_type="dataset",
            commit_message=f"Update {remote_path} ({len(combined)} rows)",
        )

    print(f"[HF Sync OK] {repo_id}/{remote_path} -> {len(combined)} rows")
    return len(combined)
