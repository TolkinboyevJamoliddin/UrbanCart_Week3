"""T7: the daily report that operations reads every morning."""
from __future__ import annotations

import datetime as dt
from decimal import Decimal


def build_report(conn, business_date: dt.date, expected: list[str], files: dict) -> dict:
    """T7. The report dict of DATASET.md §5."""
    try:
        with conn.cursor() as cur:
            cur.execute(
                """SELECT store_id, rows_loaded, rows_rejected, duplicates
                FROM urbancart.load_audit WHERE business_date = %s ORDER BY store_id""",
                (business_date,),
            )
            audits = cur.fetchall()
            cur.execute(
                """SELECT reason, COUNT(*) FROM urbancart.rejects
                WHERE business_date = %s GROUP BY reason ORDER BY reason""",
                (business_date,),
            )
            reasons = dict(cur.fetchall())
            cur.execute(
                """SELECT COALESCE(SUM(net_amount), 0) FROM urbancart.daily_store_sales
                WHERE business_date = %s""",
                (business_date,),
            )
            net = cur.fetchone()[0]
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    loaded = {row[0] for row in audits}
    expected_set = set(expected)
    return {
        "business_date": business_date.isoformat(),
        "expected_stores": sorted(expected_set),
        "loaded_stores": sorted(loaded),
        "missing_stores": sorted(expected_set - loaded),
        "ignored_files": sorted(path.name for store, path in files.items() if store not in expected_set),
        "rows_loaded": sum(row[1] for row in audits),
        "rows_rejected": sum(row[2] for row in audits),
        "duplicates": sum(row[3] for row in audits),
        "rejects_by_reason": reasons,
        "net_amount": format(Decimal(net), ".2f"),
    }
