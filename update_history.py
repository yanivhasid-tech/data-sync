#!/usr/bin/env python3
"""Upsert helper for history.csv

One row per lot. Primary key: (auction_int_key, lot_id_in_app),
fallback (auction_int_key, lot).

Usage:
  from update_history import upsert_rows, CSV_PATH
  upsert_rows([...dicts...])

  # or CLI with JSON rows on stdin:
  python3 update_history.py < rows.json
"""

from __future__ import annotations

import csv
import fcntl
import json
import os
import sys
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

IL = ZoneInfo("Asia/Jerusalem")
DIR = Path(os.environ.get("HAMMER_DATA") or Path(__file__).resolve().parent / "data")
CSV_PATH = DIR / "history.csv"

CORE_FIELDS = [
    "date",
    "house",
    "auction_int_key",
    "lot",
    "make",
    "model",
    "year",
    "km",
    "hand",
    "type",
    "opening",
    "tariff",
    "appraiser",
    "final_bid",
    "bids_count",
    "sold",
]

EXTRA_FIELDS = [
    "time",
    "house_code",
    "auction_title",
    "lot_id_in_app",
    "lot_mongo_id",
    "currency",
    "captured_at",
    "source",
    "auction_url",
    "auction_state",
    "plate",
    "vin",
    "bidders_count",
    "auction_unique_bidders",
    "auction_connected_users",
    "approved_participants_peak",
    "first_bid_offset_sec",
    "first_bidder_seen_offset_sec",
    "ownership_current",
    "ownership_previous",
    "ownership_gov",
    "ownership_history",
    "has_keys",
    "photos_count",
    "docs_present",
    "condition_notes",
    "test_valid_until",
    "last_test_date",
    "gov_km",
    "structural_change",
    "originality",
    "first_reg_date",
    "vehicle_id",
    "vehicle_match_method",
    "listing_seq",
    "prior_unsold_count",
    "prev_auction_int_key",
    "prev_opening",
    "opening_change_pct",
    "prev_final_bid",
]

FIELDS = CORE_FIELDS + EXTRA_FIELDS

# Once set, these must not be wiped by a later catalog-only pull.
PROTECTED = {"final_bid", "bids_count", "sold", "bidders_count",
             "first_bid_offset_sec", "first_bidder_seen_offset_sec"}

# Prefer the more complete observation when both sides have a number.
MERGE_MAX = {
    "bidders_count",
    "auction_unique_bidders",
    "auction_connected_users",
    "approved_participants_peak",
    "bids_count",
    "photos_count",
}
MERGE_MIN = {
    "first_bid_offset_sec",
    "first_bidder_seen_offset_sec",
}

BLANK_NUMERIC_ZEROS = {
    "opening",
    "tariff",
    "appraiser",
    "final_bid",
    "bids_count",
    "km",
    "bidders_count",
    "auction_unique_bidders",
    "auction_connected_users",
    "approved_participants_peak",
}


def now_iso() -> str:
    return datetime.now(IL).strftime("%Y-%m-%dT%H:%M:%S%z")


def _blank(value):
    if value is None:
        return ""
    if isinstance(value, bool):
        return "yes" if value else "no"
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    return str(value).strip()


def normalize_row(row: dict) -> dict:
    out = {k: "" for k in FIELDS}
    for k, v in row.items():
        if k not in out:
            continue
        if k in BLANK_NUMERIC_ZEROS and v in (0, 0.0, "0", "0.0"):
            out[k] = ""
            continue
        out[k] = _blank(v)
    if not out["currency"]:
        out["currency"] = "ILS"
    if not out["captured_at"]:
        out["captured_at"] = now_iso()
    if out["auction_int_key"] and out["house_code"] and not out["auction_url"]:
        out["auction_url"] = (
            "https://cars.bidspirit.com/ui/catalog/auction/"
            f"{out['house_code']}/{out['auction_int_key']}?lang=he"
        )
    sold = out["sold"].lower()
    if sold in {"yes", "true", "1", "y"}:
        out["sold"] = "yes"
    elif sold in {"no", "false", "0", "n"}:
        out["sold"] = "no"
    elif sold in {"", "unknown", "none"}:
        out["sold"] = ""
    return out


def row_key(row: dict) -> tuple:
    aik = str(row.get("auction_int_key") or "").strip()
    lid = str(row.get("lot_id_in_app") or "").strip()
    lot = str(row.get("lot") or "").strip()
    if aik and lid:
        return ("id", aik, lid)
    return ("lot", aik, lot)


def read_csv(path: Path = CSV_PATH) -> list[dict]:
    if not path.exists():
        return []
    with path.open("r", encoding="utf-8-sig", newline="") as f:
        return [{k: (row.get(k) or "") for k in FIELDS} for row in csv.DictReader(f)]


def write_csv(rows: list[dict], path: Path = CSV_PATH) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    rows = [normalize_row(r) for r in rows]

    def sort_key(r):
        def to_int(x):
            try:
                return int(float(x))
            except (TypeError, ValueError):
                return 0

        return (r.get("date") or "", r.get("time") or "", r.get("house_code") or "",
                to_int(r.get("auction_int_key")), to_int(r.get("lot")))

    rows.sort(key=sort_key)
    tmp = path.with_suffix(".csv.tmp")
    with tmp.open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS, extrasaction="ignore")
        w.writeheader()
        for r in rows:
            w.writerow({k: r.get(k, "") for k in FIELDS})
    tmp.replace(path)


def merge_row(existing: dict, incoming: dict) -> dict:
    existing = normalize_row(existing)
    incoming = normalize_row(incoming)
    merged = dict(existing)
    for k in FIELDS:
        new = incoming.get(k, "")
        old = existing.get(k, "")
        if k == "captured_at":
            merged[k] = incoming.get("captured_at") or old or now_iso()
            continue
        if k == "source":
            parts = []
            for src in (old + ";" + new).split(";"):
                src = src.strip()
                if src and src not in parts:
                    parts.append(src)
            merged[k] = ";".join(parts)
            continue
        if k in MERGE_MAX or k in MERGE_MIN:
            if new == "":
                continue
            if old == "":
                merged[k] = new
                continue
            try:
                a, b = float(old), float(new)
                merged[k] = old if (a >= b if k in MERGE_MAX else a <= b) else new
                # keep integer formatting when both are ints
                if float(merged[k]).is_integer():
                    merged[k] = str(int(float(merged[k])))
            except (TypeError, ValueError):
                merged[k] = new
            continue
        if k in PROTECTED:
            # Never replace a known result with blank.
            if new == "":
                continue
            # Never replace a real final_bid with a later 0/blank (already blanked).
            if old and new != old:
                # Prefer the incoming live/account value over an older one.
                merged[k] = new
            elif not old:
                merged[k] = new
            continue
        if new != "":
            merged[k] = new
    return normalize_row(merged)


def upsert_rows(incoming_rows: list[dict], path: Path = CSV_PATH) -> dict:
    path.parent.mkdir(parents=True, exist_ok=True)
    lock_path = path.with_suffix(path.suffix + ".lock")
    with lock_path.open("a+", encoding="utf-8") as lf:
        fcntl.flock(lf.fileno(), fcntl.LOCK_EX)
        return _upsert_rows_locked(incoming_rows, path)


def _upsert_rows_locked(incoming_rows: list[dict], path: Path) -> dict:
    current = read_csv(path)
    index = {}
    for i, r in enumerate(current):
        index[row_key(r)] = i
        # also index fallback so a later row with lot_id can match an earlier lot-only key
        fb = ("lot", str(r.get("auction_int_key") or ""), str(r.get("lot") or ""))
        index.setdefault(fb, i)

    added = updated = 0
    for raw in incoming_rows:
        row = normalize_row(raw)
        key = row_key(row)
        fb = ("lot", str(row.get("auction_int_key") or ""), str(row.get("lot") or ""))
        i = index.get(key)
        if i is None and key[0] == "id":
            i = index.get(fb)
        if i is None:
            index[key] = len(current)
            if fb[2]:
                index.setdefault(fb, len(current))
            current.append(row)
            added += 1
        else:
            current[i] = merge_row(current[i], row)
            # refresh id key if we just learned lot_id_in_app
            index[row_key(current[i])] = i
            updated += 1

    write_csv(current, path)
    result = {"path": str(path), "rows": len(current), "added": added, "updated": updated}
    try:
        from relist import apply_relist
        result["relist"] = apply_relist(path, backup=False, already_locked=True)
    except Exception as exc:
        # Relist is best-effort: never fail the upsert that just succeeded.
        print(f"relist after upsert failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        result["relist_error"] = f"{type(exc).__name__}: {exc}"
    return result


def main():
    if sys.stdin.isatty() and len(sys.argv) == 1:
        rows = read_csv()
        print(f"{CSV_PATH}: {len(rows)} rows")
        return
    data = json.load(sys.stdin)
    if isinstance(data, dict):
        data = data.get("rows") or data.get("data") or [data]
    result = upsert_rows(data)
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
