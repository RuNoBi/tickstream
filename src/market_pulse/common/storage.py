"""Write Parquet to a local folder or a GCS bucket with the same code path."""

from __future__ import annotations

import pyarrow as pa
import pyarrow.parquet as pq
from pyarrow import fs as pafs

from market_pulse.common.config import settings


def _filesystem(root: str) -> tuple[pafs.FileSystem, str]:
    if root.startswith("gs://"):
        import gcsfs

        return pafs.PyFileSystem(pafs.FSSpecHandler(gcsfs.GCSFileSystem())), root.removeprefix("gs://")
    return pafs.LocalFileSystem(), root


def write_parquet(table: pa.Table, relative_path: str, root: str | None = None) -> str:
    """Write one Parquet file (zstd) and return its full path. Overwrites, so reruns are idempotent."""
    fs, base = _filesystem(root or settings.storage_root)
    path = f"{base.rstrip('/')}/{relative_path}"
    fs.create_dir(path.rsplit("/", 1)[0], recursive=True)
    pq.write_table(table, path, filesystem=fs, compression="zstd")
    return path


def exists(relative_path: str, root: str | None = None) -> bool:
    fs, base = _filesystem(root or settings.storage_root)
    return fs.get_file_info(f"{base.rstrip('/')}/{relative_path}").type != pafs.FileType.NotFound


def delete_glob(pattern: str, root: str | None = None) -> int:
    """Delete files matching a glob under the root. Returns how many were removed."""
    import fsspec

    root = root or settings.storage_root
    fs, _ = fsspec.core.url_to_fs(root)
    paths = fs.glob(f"{root.rstrip('/')}/{pattern}")
    for p in paths:
        fs.rm(p)
    return len(paths)
