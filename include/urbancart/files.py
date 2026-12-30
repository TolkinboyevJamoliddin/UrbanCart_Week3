"""T1-T2: find the POS files of a business day and decide whether enough stores have arrived."""
from __future__ import annotations

import datetime as dt
import csv
import re
from pathlib import Path


def list_sales_files(landing_dir, business_date: dt.date) -> dict[str, Path]:
    """T1. {store_id: path} of the files that count for this business day (DATASET.md §2)."""
    folder = Path(landing_dir) / "sales" / business_date.isoformat()
    if not folder.is_dir():
        return {}
    found = {}
    for path in sorted(folder.iterdir()):
        match = re.fullmatch(r"([a-z0-9]+)(?:_v(\d+))?\.csv", path.name, re.IGNORECASE)
        if not match or not path.is_file() or path.stat().st_size == 0:
            continue
        store = match.group(1).upper()
        version = int(match.group(2) or 1)
        if store not in found or version > found[store][0]:
            found[store] = (version, path)
    return {store: item[1] for store, item in sorted(found.items())}


def expected_stores(landing_dir, business_date: dt.date) -> list[str]:
    """T2. Sorted ids of the stores that are open on this business day (landing/stores.csv)."""
    stores = []
    with (Path(landing_dir) / "stores.csv").open(encoding="utf-8", newline="") as stream:
        for row in csv.DictReader(stream):
            opened = dt.date.fromisoformat(row["opened_on"].strip())
            closed_text = (row["closed_on"] or "").strip()
            closed = dt.date.fromisoformat(closed_text) if closed_text else None
            if opened <= business_date and (closed is None or business_date < closed):
                stores.append(row["store_id"].strip().upper())
    return sorted(stores)


def sales_ready(landing_dir, business_date: dt.date, min_share: float) -> bool:
    """T2. True when files from at least `min_share` of the expected stores have arrived."""
    expected = set(expected_stores(landing_dir, business_date))
    if not expected:
        return True
    available = set(list_sales_files(landing_dir, business_date))
    return len(expected & available) / len(expected) >= min_share
