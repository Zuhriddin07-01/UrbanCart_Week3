"""T1-T2: find the POS files of a business day and decide whether enough stores have arrived."""
from __future__ import annotations

import csv
import datetime as dt
import re
from pathlib import Path

# S03.csv (version 1) or S03_v3.csv (version 3). Anything else (.part, README.txt) doesn't match.
FILE_NAME = re.compile(r"([A-Za-z]+[0-9]+)(?:_v([0-9]+))?\.csv", re.IGNORECASE)


def list_sales_files(landing_dir, business_date: dt.date) -> dict[str, Path]:
    """T1. {store_id: path} of the files that count for this business day (DATASET.md §2)."""
    folder = Path(landing_dir) / "sales" / business_date.isoformat()
    if not folder.is_dir():
        return {}

    best: dict[str, tuple[int, Path]] = {}            # store_id -> (version, path)
    for path in sorted(folder.iterdir()):
        match = FILE_NAME.fullmatch(path.name)
        # an empty file is a failed upload, so it is skipped BEFORE versions are compared
        if not match or not path.is_file() or path.stat().st_size == 0:
            continue
        store_id = match.group(1).upper()
        version = int(match.group(2) or 1)
        if store_id not in best or version > best[store_id][0]:
            best[store_id] = (version, path)
    return {store_id: path for store_id, (_, path) in sorted(best.items())}


def expected_stores(landing_dir, business_date: dt.date) -> list[str]:
    """T2. Sorted ids of the stores that are open on this business day (landing/stores.csv)."""
    stores = []
    with open(Path(landing_dir) / "stores.csv", newline="", encoding="utf-8-sig") as f:
        for row in csv.DictReader(f):
            opened = dt.date.fromisoformat(row["opened_on"].strip())
            closed_text = (row["closed_on"] or "").strip()
            closed = dt.date.fromisoformat(closed_text) if closed_text else None
            # closed_on is the first day the store is closed
            if opened <= business_date and (closed is None or business_date < closed):
                stores.append(row["store_id"].strip().upper())
    return sorted(stores)


def sales_ready(landing_dir, business_date: dt.date, min_share: float) -> bool:
    """T2. True when files from at least `min_share` of the expected stores have arrived."""
    expected = expected_stores(landing_dir, business_date)
    if not expected:
        return True
    arrived = set(expected) & set(list_sales_files(landing_dir, business_date))
    return len(arrived) / len(expected) >= min_share
