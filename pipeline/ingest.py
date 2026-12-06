"""Download the public NYC TLC files for one month. Idempotent: skips files already on disk."""
from __future__ import annotations

import argparse
import os
import shutil
import urllib.request

from pipeline.config import PipelineConfig


def download(url: str, dest: str, force: bool = False) -> str:
    if os.path.exists(dest) and os.path.getsize(dest) > 0 and not force:
        print(f"skip (exists): {dest}")
        return dest
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    tmp = dest + ".part"
    print(f"downloading {url} -> {dest}")
    req = urllib.request.Request(url, headers={"User-Agent": "dq-pipeline-demo"})
    with urllib.request.urlopen(req, timeout=120) as resp, open(tmp, "wb") as out:
        shutil.copyfileobj(resp, out)
    os.replace(tmp, dest)  # atomic: a half-written file is never picked up
    return dest


def fetch_month(cfg: PipelineConfig, force: bool = False) -> None:
    download(cfg.trips_url, cfg.raw_trips_path, force)
    download(cfg.zones_url, cfg.raw_zones_path, force)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--year", type=int, required=True)
    p.add_argument("--month", type=int, required=True)
    p.add_argument("--data-dir", default=os.environ.get("PIPELINE_DATA_DIR", "data"))
    p.add_argument("--force", action="store_true")
    a = p.parse_args()
    fetch_month(PipelineConfig(a.year, a.month, data_dir=a.data_dir), a.force)
