#!/usr/bin/env python3
"""Extract opportunity fields from Bidspirit catalog items and data.gov.il vehicle registry.

No login. Does not write bidder names or other personal names.
"""

from __future__ import annotations

import json
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

IL = ZoneInfo("Asia/Jerusalem")
CACHE_PATH = (Path(os.environ.get("HAMMER_DATA") or Path(__file__).resolve().parent / "data")) / "gov_cache.json"
UA = "Mozilla/5.0 (compatible; BidspiritHistoryCapture/1.0)"

# Current private+commercial vehicles (maagar klei rechev)
REG_RESOURCES = [
    "053cea08-09bc-40ec-8f7a-156f0677aff3",
    "0866573c-40cd-4ca8-91d2-9dd2d7a492e5",
    # public vehicles (taxis, buses, etc.)
    "cf29862d-ca25-4691-84f6-1be60dcb4a1e",
]
# "היסטוריית כלי רכב פרטיים" — technical history, not a baalut transfer log
HISTORY_RESOURCES = [
    "56063a99-8a3e-4ff4-912e-5966c0279bad",
    "bb2355dc-9ec7-4f06-9c3f-3344672171da",
]


def digits_plate(value: Any) -> str:
    if value is None:
        return ""
    return re.sub(r"\D", "", str(value))


def _blank(v: Any) -> str:
    if v is None:
        return ""
    return str(v).strip()


def parse_start_dt(auction: dict | None, date: str = "", tm: str = "") -> datetime | None:
    auction = auction or {}
    ms = auction.get("startTimeMillis") or auction.get("startTime")
    if isinstance(ms, str) and ms.isdigit():
        ms = int(ms)
    if isinstance(ms, (int, float)) and ms > 1_000_000:
        if ms < 10_000_000_000:
            ms *= 1000
        return datetime.fromtimestamp(ms / 1000, tz=IL)
    date = (date or str(auction.get("date") or ""))[:19]
    tm = tm or str(auction.get("time") or "")
    if date:
        dpart = date[:10].replace("/", "-")
        try:
            if re.match(r"\d{2}-\d{2}-\d{4}", dpart):
                dd, mm, yy = dpart.split("-")
                dpart = f"{yy}-{mm}-{dd}"
            hh, mi = (0, 0)
            m = re.search(r"(\d{1,2}):(\d{2})", tm or date)
            if m:
                hh, mi = int(m.group(1)), int(m.group(2))
            return datetime(int(dpart[0:4]), int(dpart[5:7]), int(dpart[8:10]), hh, mi, tzinfo=IL)
        except (ValueError, TypeError, IndexError):
            return None
    return None


def event_dt(event_time: Any, fallback: datetime | None = None) -> datetime | None:
    if event_time in (None, ""):
        return fallback
    try:
        ms = int(event_time)
        if ms < 10_000_000_000:
            ms *= 1000
        return datetime.fromtimestamp(ms / 1000, tz=IL)
    except (TypeError, ValueError, OSError):
        return fallback


def offset_sec(start: datetime | None, when: datetime | None) -> str:
    if not start or not when:
        return ""
    return str(int((when - start).total_seconds()))


def photos_count(item: dict) -> str:
    images = item.get("imagesList")
    if isinstance(images, list):
        return str(len(images))
    return ""


def docs_present(car: dict) -> str:
    docs = (car or {}).get("documents") or {}
    if not isinstance(docs, dict):
        return ""
    names = []
    for k, v in docs.items():
        if v not in (None, "", [], {}):
            # documents keys sometimes include bidi marks
            names.append(str(k).replace("\u202c", "").replace("\u202d", "").strip())
    return ";".join(names)


def condition_notes(car: dict, gov: dict | None = None) -> str:
    parts = []
    for k in ("importantNote", "notes", "overview", "additions"):
        v = _blank((car or {}).get(k))
        if v and v not in parts:
            parts.append(v)
    gov = gov or {}
    flags = []
    if str(gov.get("shinui_mivne_ind") or "") in {"1", "1.0", "true", "True"}:
        flags.append("שינוי מבנה במאגר הממשלתי")
    if str(gov.get("gapam_ind") or "") in {"1", "1.0", "true", "True"}:
        flags.append("גפ\"מ במאגר הממשלתי")
    if str(gov.get("shnui_zeva_ind") or "") in {"1", "1.0", "true", "True"}:
        flags.append("שינוי צבע במאגר הממשלתי")
    if str(gov.get("shinui_zmig_ind") or "") in {"1", "1.0", "true", "True"}:
        flags.append("שינוי זמיג במאגר הממשלתי")
    for f in flags:
        if f not in parts:
            parts.append(f)
    return " | ".join(parts)


def ownership_history_text(car: dict, gov: dict | None = None) -> str:
    parts = []
    prev = _blank((car or {}).get("previousOwnership"))
    if prev:
        parts.append(f"קודם באתר: {prev}")
    gov = gov or {}
    first = _blank(gov.get("rishum_rishon_dt"))
    if first:
        parts.append(f"רישום ראשון במאגר: {first[:10]}")
    # There is no public baalut-over-time series; do not imply one.
    return "; ".join(parts)


def extract_item_fields(item: dict) -> dict:
    """Catalog-only opportunity fields for one lot (no gov yet)."""
    car = item.get("carInfo") or {}
    plate = _blank(car.get("carNumber"))
    return {
        "plate": plate,
        "vin": _blank(car.get("vin")),
        "ownership_current": _blank(car.get("ownership")),
        "ownership_previous": _blank(car.get("previousOwnership")),
        "has_keys": _blank(car.get("hasKeys")),
        "photos_count": photos_count(item),
        "docs_present": docs_present(car),
        "condition_notes": condition_notes(car),
        "year": car.get("modelYear") or car.get("modelYearOrYearOnRoad") or "",
        "km": car.get("mileage") if car.get("mileage") not in (None, "") else "",
        "hand": _blank(car.get("hand")),
        "type": _blank(car.get("carType") or car.get("vehicleClass")),
        "opening": item.get("directSalePrice") or item.get("startPrice"),
        "tariff": car.get("tariffPrice"),
        "appraiser": car.get("appraiserEstimate"),
        "make": _blank(car.get("manufacturer")),
        "model": _blank(car.get("model") or item.get("name")),
        "lot": item.get("itemIndex"),
        "lot_id_in_app": item.get("idInApp"),
        "lot_mongo_id": item.get("id"),
    }


def apply_gov(row: dict, gov: dict | None) -> dict:
    if not gov:
        return row
    baalut = _blank(gov.get("baalut"))
    if baalut:
        row["ownership_gov"] = baalut
    tokef = _blank(gov.get("tokef_dt"))
    if tokef:
        row["test_valid_until"] = tokef[:10]
    last = _blank(gov.get("mivchan_acharon_dt"))
    if last:
        row["last_test_date"] = last[:10]
    if gov.get("kilometer_test_aharon") not in (None, ""):
        row["gov_km"] = gov.get("kilometer_test_aharon")
    if gov.get("shinui_mivne_ind") not in (None, ""):
        row["structural_change"] = "yes" if str(gov.get("shinui_mivne_ind")) in {"1", "1.0", "true", "True"} else "no"
    orig = _blank(gov.get("mkoriut_nm"))
    if orig:
        row["originality"] = orig
    first = _blank(gov.get("rishum_rishon_dt"))
    if first:
        row["first_reg_date"] = first[:10]
    # rebuild notes/history with gov flags
    car = {"previousOwnership": row.get("ownership_previous"),
           "importantNote": "", "notes": "", "overview": "", "additions": ""}
    # keep existing condition notes and append flags only if not already there
    base_notes = row.get("condition_notes") or ""
    flags_only = condition_notes({}, gov)
    if flags_only:
        extra = [p for p in flags_only.split(" | ") if p and p not in base_notes]
        if extra:
            row["condition_notes"] = (base_notes + " | " + " | ".join(extra)).strip(" |")
    hist = ownership_history_text({"previousOwnership": row.get("ownership_previous")}, gov)
    if hist:
        row["ownership_history"] = hist
    return row


def _http_json(url: str, timeout: int = 25):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            if not raw:
                return None
            return json.loads(raw.decode("utf-8"))
    except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError, json.JSONDecodeError):
        return None


def _datastore_by_plate(resource_id: str, plate_int: int) -> dict | None:
    q = urllib.parse.urlencode({
        "resource_id": resource_id,
        "filters": json.dumps({"mispar_rechev": plate_int}, separators=(",", ":")),
        "limit": 5,
    })
    url = f"https://data.gov.il/api/3/action/datastore_search?{q}"
    data = _http_json(url)
    if not data or not data.get("success"):
        return None
    recs = (data.get("result") or {}).get("records") or []
    if not recs:
        return None
    rec = recs[0]
    # continuation resource can return a stub with all nulls
    useful = any(rec.get(k) not in (None, "") for k in (
        "baalut", "tokef_dt", "mivchan_acharon_dt", "kilometer_test_aharon",
        "rishum_rishon_dt", "mkoriut_nm", "shinui_mivne_ind",
    ))
    return rec if useful else None


def load_gov_cache() -> dict:
    if CACHE_PATH.exists():
        try:
            return json.loads(CACHE_PATH.read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            return {}
    return {}


def save_gov_cache(cache: dict) -> None:
    tmp = CACHE_PATH.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(cache, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(CACHE_PATH)


def lookup_plate(plate: str, cache: dict | None = None, sleep_s: float = 0.05) -> dict:
    """Return merged registry + technical-history record. Cached by digit plate."""
    digs = digits_plate(plate)
    if not digs:
        return {}
    cache = cache if cache is not None else load_gov_cache()
    if digs in cache:
        return cache[digs] or {}
    try:
        plate_int = int(digs)
    except ValueError:
        cache[digs] = {}
        return {}
    merged: dict = {}
    for rid in REG_RESOURCES:
        rec = _datastore_by_plate(rid, plate_int)
        if rec:
            for k, v in rec.items():
                if v not in (None, "") and (k not in merged or merged[k] in (None, "")):
                    merged[k] = v
            if merged.get("baalut") or merged.get("tokef_dt"):
                break
        if sleep_s:
            time.sleep(sleep_s)
    for rid in HISTORY_RESOURCES:
        rec = _datastore_by_plate(rid, plate_int)
        if rec:
            for k, v in rec.items():
                if v not in (None, "") and (k not in merged or merged[k] in (None, "")):
                    merged[k] = v
            break
        if sleep_s:
            time.sleep(sleep_s)
    cache[digs] = merged
    return merged


def _datastore_sql(resource_id: str, plate_ints: list[int], columns: str) -> list[dict]:
    if not plate_ints:
        return []
    ids = ",".join(str(int(x)) for x in plate_ints)
    sql = f'SELECT {columns} FROM "{resource_id}" WHERE mispar_rechev IN ({ids})'
    q = urllib.parse.urlencode({"sql": sql})
    url = f"https://data.gov.il/api/3/action/datastore_search_sql?{q}"
    data = _http_json(url, timeout=60)
    if not data or not data.get("success"):
        return []
    return (data.get("result") or {}).get("records") or []


REG_COLUMNS = "mispar_rechev, baalut, tokef_dt, mivchan_acharon_dt, shnat_yitzur, tozeret_nm, kinuy_mishari, sug_delek_nm"
HIST_COLUMNS = (
    "mispar_rechev, kilometer_test_aharon, shinui_mivne_ind, gapam_ind, "
    "shnui_zeva_ind, shinui_zmig_ind, rishum_rishon_dt, mkoriut_nm"
)


def lookup_plates_batch(plates: list[str], cache: dict | None = None, batch_size: int = 80) -> dict:
    """Look up many plates via CKAN SQL. Returns map of digit-plate -> merged record."""
    cache = cache if cache is not None else load_gov_cache()
    wanted = []
    for p in plates:
        digs = digits_plate(p)
        if digs and digs not in cache:
            try:
                wanted.append(int(digs))
            except ValueError:
                cache[digs] = {}
    # unique, keep order
    seen = set()
    ordered = []
    for n in wanted:
        if n not in seen:
            seen.add(n)
            ordered.append(n)
    for i in range(0, len(ordered), batch_size):
        chunk = ordered[i:i + batch_size]
        merged: dict[str, dict] = {str(n): {} for n in chunk}
        for rid in REG_RESOURCES:
            recs = _datastore_sql(rid, chunk, REG_COLUMNS)
            for rec in recs:
                digs = digits_plate(rec.get("mispar_rechev"))
                if not digs:
                    continue
                cur = merged.setdefault(digs, {})
                for k, v in rec.items():
                    if v not in (None, "") and (k not in cur or cur[k] in (None, "")):
                        cur[k] = v
            # stop registry pass early only if we already cover later; still try other rids for misses
        missing_reg = [n for n in chunk if not merged.get(str(n), {}).get("baalut") and not merged.get(str(n), {}).get("tokef_dt")]
        # history for the whole chunk (technical history is useful even when baalut was found)
        for rid in HISTORY_RESOURCES:
            recs = _datastore_sql(rid, chunk, HIST_COLUMNS)
            for rec in recs:
                digs = digits_plate(rec.get("mispar_rechev"))
                if not digs:
                    continue
                cur = merged.setdefault(digs, {})
                for k, v in rec.items():
                    if v not in (None, "") and (k not in cur or cur[k] in (None, "")):
                        cur[k] = v
            if recs:
                break
        for n in chunk:
            cache[str(n)] = merged.get(str(n), {})
    save_gov_cache(cache)
    return {digits_plate(p): (cache.get(digits_plate(p)) or {}) for p in plates if digits_plate(p)}
