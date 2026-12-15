#!/usr/bin/env python3
"""Hammer data store (SQLite, staging at <HAMMER_HOME>/data/hammer.db).

Rules enforced in the schema itself:
  * outcome_class IN (visible_close, hidden_price, unsold, unknown, subject_to_approval)
  * final_price / bid_price / opening_price are NULL or > 0  (0 is never a price)
  * opening_events is append-only: triggers abort every UPDATE and DELETE
  * lot_fields_obs / auction_terms_obs / outcome_obs are append-only (same triggers)
Upserts are keyed, so re-running any ingest gives 0 new rows.
"""
from __future__ import annotations

import json
import os
import sqlite3
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

IL = ZoneInfo("Asia/Jerusalem")
DATA = Path(os.environ.get("HAMMER_DATA") or Path(__file__).resolve().parent / "data")
DB_PATH = Path(os.environ.get("HAMMER_DB", str(DATA / "hammer.db")))
OUTCOMES = ("visible_close", "hidden_price", "unsold", "unknown", "subject_to_approval")
SYMBOLIC_MAX = 100          # an opening below 100 ILS is symbolic: stored as flag/text, never a price
CATALOG_URL = "https://cars.bidspirit.com/ui/catalog/auction/{house}/{key}?lang=he"
TRUCK_MARKERS = ("משא", "משאית", "גרור", "תומך", "נתמך", "משאבת", "ציוד מכני", "טרקטור", "מלגזה")
LOT_FIELDS = {  # stored with collection time, append-on-change
    "vatRule": ("carInfo", "vatRule"), "tariffPrice": ("carInfo", "tariffPrice"),
    "finish": ("carInfo", "finish"), "engine": ("carInfo", "engine"), "hand": ("carInfo", "hand"),
    "ownership": ("carInfo", "ownership"), "previousOwnership": ("carInfo", "previousOwnership"),
    "numberOfOwners": ("carInfo", "numberOfOwners"), "keys": ("carInfo", "hasKeys"),
    "condition_notes": ("carInfo", "notes"), "conditionReport": ("item", "conditionReport"),
    "itemCondition": ("item", "itemCondition"), "test": ("carInfo", "certificate"),
    "importantNote": ("carInfo", "importantNote"), "specialBuyersPremium": ("item", "specialBuyersPremium"),
    "fullPriceVat": ("item", "fullPriceVat"), "mileage": ("carInfo", "mileage"),
    "documents": ("carInfo", "documents"), "removedFromAuction": ("item", "removedFromAuction"),
}
AUCTION_TERM_FIELDS = ("commissionFee", "commissionText", "commissionVatRule", "itemsPriceIncludesVat",
                       "minimumItemCommission", "itemPriceForMinimumCommission", "hideTerms",
                       "startPriceHidden", "approvalRequired", "buyersPremium", "longDetails", "documents")

SCHEMA = r"""
PRAGMA journal_mode=WAL;
CREATE TABLE IF NOT EXISTS auctions(
  int_key INTEGER PRIMARY KEY, auction_id TEXT, house_code TEXT, title TEXT, date TEXT, time TEXT,
  start_ms INTEGER, state TEXT, content_type TEXT, auction_url TEXT, terms_url TEXT,
  n_lots INTEGER, n_vehicle_lots INTEGER, n_truck_lots INTEGER, live_eligible INTEGER,
  first_seen TEXT, last_seen TEXT);
CREATE TABLE IF NOT EXISTS lots(
  int_key INTEGER NOT NULL, lot_id TEXT NOT NULL, lot_index INTEGER, lot_mongo_id TEXT, house_code TEXT,
  make TEXT, model TEXT, year TEXT, km INTEGER, plate TEXT, vin TEXT, car_type TEXT,
  is_vehicle INTEGER, is_truck INTEGER, vehicle_id TEXT, terms_url TEXT,
  first_seen TEXT, last_seen TEXT, PRIMARY KEY(int_key, lot_id));
CREATE TABLE IF NOT EXISTS vehicles(
  vehicle_id TEXT PRIMARY KEY, plate TEXT, vin TEXT, make TEXT, model TEXT, year TEXT,
  first_int_key INTEGER, first_lot_id TEXT, n_listings INTEGER, last_int_key INTEGER, updated_at TEXT);
CREATE TABLE IF NOT EXISTS lot_fields_obs(
  int_key INTEGER, lot_id TEXT, field TEXT, value TEXT, collected_at TEXT);
CREATE INDEX IF NOT EXISTS ix_lfo ON lot_fields_obs(int_key, lot_id, field);
CREATE TABLE IF NOT EXISTS auction_terms_obs(int_key INTEGER, field TEXT, value TEXT, collected_at TEXT);
CREATE INDEX IF NOT EXISTS ix_ato ON auction_terms_obs(int_key, field);
CREATE TABLE IF NOT EXISTS opening_events(
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  auction_id TEXT, int_key INTEGER NOT NULL, lot_id TEXT NOT NULL, ts_observed TEXT NOT NULL,
  opening_price REAL CHECK(opening_price IS NULL OR opening_price >= 100),
  source TEXT NOT NULL, collected_at TEXT NOT NULL, note TEXT,
  opening_source TEXT CHECK(opening_source IS NULL OR opening_source IN ('observed','catalog')),
  event_type TEXT NOT NULL CHECK(event_type IN ('first','drop','raise','change','relist_drop','relist_raise','relist_same')),
  opening_flag TEXT, opening_text TEXT, vehicle_id TEXT, prev_int_key INTEGER, prev_opening REAL,
  CHECK(opening_price IS NOT NULL OR opening_flag IS NOT NULL));
CREATE INDEX IF NOT EXISTS ix_oe ON opening_events(int_key, lot_id, seq);
CREATE TRIGGER IF NOT EXISTS oe_no_update BEFORE UPDATE ON opening_events
  BEGIN SELECT RAISE(ABORT, 'opening_events is append-only: UPDATE rejected'); END;
CREATE TRIGGER IF NOT EXISTS oe_no_delete BEFORE DELETE ON opening_events
  BEGIN SELECT RAISE(ABORT, 'opening_events is append-only: DELETE rejected'); END;
CREATE TABLE IF NOT EXISTS outcomes(
  int_key INTEGER NOT NULL, lot_id TEXT NOT NULL,
  outcome_class TEXT NOT NULL CHECK(outcome_class IN ('visible_close','hidden_price','unsold','unknown','subject_to_approval')),
  final_price REAL CHECK(final_price IS NULL OR final_price > 0),
  bid_price REAL CHECK(bid_price IS NULL OR bid_price > 0),
  bids_count INTEGER, bidders_count INTEGER, source TEXT, evidence_ts TEXT, note TEXT, updated_at TEXT,
  CHECK(outcome_class = 'visible_close' OR final_price IS NULL),
  CHECK(outcome_class != 'visible_close' OR final_price IS NOT NULL),
  PRIMARY KEY(int_key, lot_id));
CREATE TABLE IF NOT EXISTS outcome_obs(
  int_key INTEGER, lot_id TEXT, outcome_class TEXT, price REAL CHECK(price IS NULL OR price > 0),
  source TEXT, evidence_ts TEXT, note TEXT, UNIQUE(int_key, lot_id, outcome_class, price, source, evidence_ts));
CREATE TABLE IF NOT EXISTS capture_runs(
  run_id TEXT PRIMARY KEY, started_at TEXT, ended_at TEXT, mode TEXT, auctions TEXT, minutes REAL, note TEXT);
"""
APPEND_ONLY = ("lot_fields_obs", "auction_terms_obs", "outcome_obs")


def now_iso() -> str:
    return datetime.now(IL).strftime("%Y-%m-%dT%H:%M:%S%z")


def connect(path: Path | str | None = None) -> sqlite3.Connection:
    p = Path(path or DB_PATH)
    p.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(p), timeout=60)
    conn.row_factory = sqlite3.Row
    conn.executescript(SCHEMA)
    for t in APPEND_ONLY:
        conn.execute(f"CREATE TRIGGER IF NOT EXISTS {t}_no_update BEFORE UPDATE ON {t} "
                     f"BEGIN SELECT RAISE(ABORT, '{t} is append-only'); END;")
        conn.execute(f"CREATE TRIGGER IF NOT EXISTS {t}_no_delete BEFORE DELETE ON {t} "
                     f"BEGIN SELECT RAISE(ABORT, '{t} is append-only'); END;")
    conn.commit()
    return conn


def count_rows(conn) -> dict:
    tabs = ["auctions", "lots", "vehicles", "lot_fields_obs", "auction_terms_obs", "opening_events",
            "outcomes", "outcome_obs"]
    return {t: conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] for t in tabs}


# ---------- value helpers ----------
def pos_price(v):
    """A real positive price or None. 0, '', None, garbage -> None (missing stays missing)."""
    if v is None or isinstance(v, bool):
        return None
    try:
        f = float(str(v).replace(",", "").strip())
    except (TypeError, ValueError):
        return None
    return f if f > 0 else None


def norm_opening(v):
    """-> (price|None, flag|None, text|None). 0/symbolic stored as flag+text, never as a price."""
    if v is None or (isinstance(v, str) and not v.strip()):
        return None, "missing", None
    p = pos_price(v)
    if p is None:
        return None, "zero_or_invalid", str(v)
    if p < SYMBOLIC_MAX:
        return None, "symbolic", str(v)
    return p, None, None


def _txt(v):
    if v is None:
        return None
    if isinstance(v, (dict, list)):
        return json.dumps(v, ensure_ascii=False, sort_keys=True)
    return str(v)


def is_truck(car_type: str | None) -> bool:
    t = car_type or ""
    return any(m in t for m in TRUCK_MARKERS)


def is_vehicle_item(it: dict) -> bool:
    c = it.get("carInfo") or {}
    if it.get("removedFromAuction"):
        return False
    return bool(c.get("manufacturer") or c.get("carType") or c.get("carNumber") or c.get("model"))


# ---------- buyer fee (never inferred, 0 is never a fee) ----------
import re as _re
FEE_TEXT_RE = _re.compile(r"(עמל[הת][^.\n]{0,160}|פרמי[הת][^.\n]{0,160}|דמי (?:טיפול|קני[הי]|רכישה)[^.\n]{0,160}|buyer'?s? premium[^.\n]{0,160})", _re.I)
HOUSE_TERM_FIELDS = ("vatOnCommission", "houseCommissionVatRule", "bidspiritPlatformFee", "hasTerms", "hideSoldPrice", "vat")


def _strip_html(t: str) -> str:
    return _re.sub(r"\s+", " ", _re.sub(r"<[^>]+>", " ", t or "")).strip()


def derive_fee(auction: dict, house: dict | None, item: dict | None) -> dict:
    """Per-lot buyer-fee fields exactly as published. Returns dict of field -> value (None = missing).
    commissionFee 0/0.0 is recorded as commissionFee_raw with fee_status 'zero_sentinel_not_a_fee' (never a fee)."""
    out = {"commissionFee": None, "commissionFee_raw": None, "commissionText": None, "buyersPremium": None,
           "fee_text": None, "fee_text_source": None, "fee_text_only": None, "fee_status": None}
    cf = auction.get("commissionFee")
    if pos_price(cf) is not None:
        out["commissionFee"] = cf
    elif cf is not None:
        out["commissionFee_raw"] = str(cf)
    ct = _strip_html(auction.get("commissionText") if isinstance(auction.get("commissionText"), str) else "")
    out["commissionText_invalid"] = None
    if ct in ("[object Object]", "null", "undefined"):
        out["commissionText_invalid"] = ct          # source bug: kept verbatim, never treated as a fee
        ct = ""
    if ct:
        out["commissionText"] = ct
    sbp = (item or {}).get("specialBuyersPremium")
    if pos_price(sbp) is not None:
        out["buyersPremium"] = sbp
    texts = [("auction.longDetails", auction.get("longDetails")), ("auction.shortDetails", auction.get("shortDetails")),
             ("house.bidInstructions", (house or {}).get("bidInstructions")),
             ("house.commonAuctionText", (house or {}).get("commonAuctionText")),
             ("item.carInfo.importantNote", ((item or {}).get("carInfo") or {}).get("importantNote")),
             ("item.carInfo.notes", ((item or {}).get("carInfo") or {}).get("notes"))]
    for src, t in texts:
        m = FEE_TEXT_RE.search(_strip_html(t if isinstance(t, str) else ""))
        if m:
            out["fee_text"], out["fee_text_source"] = m.group(0)[:300], src
            break
    if out["commissionFee"] is not None or out["buyersPremium"] is not None:
        out["fee_status"] = "numeric"
    elif out["commissionText"] or out["fee_text"]:
        out["fee_status"], out["fee_text_only"] = "text_only", "true"
    elif out["commissionText_invalid"]:
        out["fee_status"] = "invalid_source_text"
    elif out["commissionFee_raw"] is not None:
        out["fee_status"] = "zero_sentinel_not_a_fee"
    else:
        out["fee_status"] = "none_published"
    return out


# ---------- append-on-change observations ----------
def _obs_change(conn, table: str, keycols: dict, field: str, value, collected_at: str) -> int:
    where = " AND ".join(f"{k}=?" for k in keycols)
    row = conn.execute(f"SELECT value FROM {table} WHERE {where} AND field=? ORDER BY rowid DESC LIMIT 1",
                       (*keycols.values(), field)).fetchone()
    val = _txt(value)
    if row is not None and row[0] == val:
        return 0
    if row is None and val is None:
        return 0
    cols = ", ".join([*keycols, "field", "value", "collected_at"])
    conn.execute(f"INSERT INTO {table}({cols}) VALUES ({','.join('?' * (len(keycols) + 3))})",
                 (*keycols.values(), field, val, collected_at))
    return 1


# ---------- opening events ----------
def last_opening(conn, int_key: int, lot_id: str):
    return conn.execute("SELECT * FROM opening_events WHERE int_key=? AND lot_id=? ORDER BY seq DESC LIMIT 1",
                        (int(int_key), str(lot_id))).fetchone()


def record_opening(conn, *, auction_id, int_key, lot_id, value, source: str, collected_at: str,
                   ts_observed: str | None = None, note: str | None = None) -> str | None:
    """Append a row only if this lot has no event yet ('first') or the opening changed (drop/raise).
    Returns the event_type written, or None when nothing changed (idempotent)."""
    price, flag, text = norm_opening(value)
    prev = last_opening(conn, int_key, lot_id)
    if prev is not None and prev["opening_price"] == price and (prev["opening_flag"] or None) == flag:
        return None
    if prev is None:
        ev, osrc = "first", ("catalog" if source.startswith("catalog") else "observed")
    else:
        osrc = None
        pp = prev["opening_price"]
        if price is not None and pp is not None:
            ev = "drop" if price < pp else "raise"
        else:
            ev = "change"
    conn.execute("""INSERT INTO opening_events(auction_id,int_key,lot_id,ts_observed,opening_price,source,
                    collected_at,note,opening_source,event_type,opening_flag,opening_text,prev_opening)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                 (_txt(auction_id), int(int_key), str(lot_id), ts_observed or collected_at, price, source,
                  collected_at, note, osrc, ev, flag, text, prev["opening_price"] if prev is not None else None))
    return ev


# ---------- catalog ingest ----------
def ingest_catalog(conn, auction: dict, items: list, collected_at: str | None = None,
                   source: str = "catalog", page: dict | None = None) -> dict:
    """auction = home-page/getAuctionPageData auction object; items = catalogs/getItems list."""
    collected_at = collected_at or now_iso()
    house_obj = None
    if page:   # getAuctionPageData: its auction fields (commissionFee/Text, longDetails...) override the home-page copy
        auction = {**auction, **{k: v for k, v in (page.get("auction") or {}).items() if v is not None}}
        house_obj = page.get("house") or None
    key = int(auction["intKey"])
    house = auction.get("houseCode") or ""
    url = CATALOG_URL.format(house=house, key=key)
    terms_url = url + "#terms"
    stats = {"lots_new": 0, "lot_obs": 0, "term_obs": 0, "opening_events": {}, "vehicle_lots": 0, "truck_lots": 0}
    veh = [it for it in items if is_vehicle_item(it)]
    trucks = [it for it in veh if is_truck((it.get("carInfo") or {}).get("carType"))]
    stats["vehicle_lots"], stats["truck_lots"] = len(veh), len(trucks)
    eligible = int(len(veh) >= 5 and len(trucks) < len(veh))
    ex = conn.execute("SELECT first_seen FROM auctions WHERE int_key=?", (key,)).fetchone()
    conn.execute("""INSERT INTO auctions(int_key,auction_id,house_code,title,date,time,start_ms,state,content_type,
                    auction_url,terms_url,n_lots,n_vehicle_lots,n_truck_lots,live_eligible,first_seen,last_seen)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                    ON CONFLICT(int_key) DO UPDATE SET auction_id=excluded.auction_id, house_code=excluded.house_code,
                    title=excluded.title, date=excluded.date, time=excluded.time, start_ms=excluded.start_ms,
                    state=excluded.state, content_type=excluded.content_type, auction_url=excluded.auction_url,
                    terms_url=excluded.terms_url, n_lots=excluded.n_lots, n_vehicle_lots=excluded.n_vehicle_lots,
                    n_truck_lots=excluded.n_truck_lots, live_eligible=excluded.live_eligible, last_seen=excluded.last_seen""",
                 (key, _txt(auction.get("auctionIdInApp")), house, auction.get("name"), auction.get("date"),
                  auction.get("time"), auction.get("startTimeMillis"), auction.get("state"),
                  auction.get("contentType"), url, terms_url, len(items), len(veh), len(trucks), eligible,
                  ex["first_seen"] if ex else collected_at, collected_at))
    for f in AUCTION_TERM_FIELDS:
        stats["term_obs"] += _obs_change(conn, "auction_terms_obs", {"int_key": key}, f, auction.get(f), collected_at)
    stats["term_obs"] += _obs_change(conn, "auction_terms_obs", {"int_key": key}, "terms_url", terms_url, collected_at)
    if house_obj:
        for f in HOUSE_TERM_FIELDS:
            stats["term_obs"] += _obs_change(conn, "auction_terms_obs", {"int_key": key}, "house." + f, house_obj.get(f), collected_at)
    stats["term_obs"] += _obs_change(conn, "auction_terms_obs", {"int_key": key}, "page_data_fetched",
                                     "true" if page else "false", collected_at)
    for it in items:
        lot_id = it.get("idInApp")
        if lot_id is None:
            lot_id = it.get("id")
        if lot_id is None:
            continue
        lot_id = str(lot_id)
        c = it.get("carInfo") or {}
        yr = c.get("modelYear") or (c.get("dateOnRoad") or "")[:4] or None
        exists = conn.execute("SELECT 1 FROM lots WHERE int_key=? AND lot_id=?", (key, lot_id)).fetchone()
        if not exists:
            stats["lots_new"] += 1
        conn.execute("""INSERT INTO lots(int_key,lot_id,lot_index,lot_mongo_id,house_code,make,model,year,km,plate,vin,
                        car_type,is_vehicle,is_truck,terms_url,first_seen,last_seen) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                        ON CONFLICT(int_key,lot_id) DO UPDATE SET lot_index=excluded.lot_index, lot_mongo_id=excluded.lot_mongo_id,
                        make=COALESCE(excluded.make,make), model=COALESCE(excluded.model,model), year=COALESCE(excluded.year,year),
                        km=COALESCE(excluded.km,km), plate=COALESCE(excluded.plate,plate), vin=COALESCE(excluded.vin,vin),
                        car_type=COALESCE(excluded.car_type,car_type), is_vehicle=excluded.is_vehicle, is_truck=excluded.is_truck,
                        terms_url=excluded.terms_url, last_seen=excluded.last_seen""",
                     (key, lot_id, it.get("itemIndex"), it.get("id"), house, c.get("manufacturer"),
                      c.get("model") or it.get("name"), _txt(yr), pos_price(c.get("mileage")),
                      c.get("carNumber") or None, c.get("vin") or None, c.get("carType"),
                      int(is_vehicle_item(it)), int(is_truck(c.get("carType"))), terms_url, collected_at, collected_at))
        for fname, (where, k) in LOT_FIELDS.items():
            v = (c if where == "carInfo" else it).get(k)
            stats["lot_obs"] += _obs_change(conn, "lot_fields_obs", {"int_key": key, "lot_id": lot_id}, fname, v, collected_at)
        for fname, v in {**derive_fee(auction, house_obj, it), "terms_url": terms_url}.items():
            stats["lot_obs"] += _obs_change(conn, "lot_fields_obs", {"int_key": key, "lot_id": lot_id}, fname, v, collected_at)
        opening = it.get("directSalePrice") or it.get("startPrice")
        if auction.get("startPriceHidden") and not opening:
            opening = None
        ev = record_opening(conn, auction_id=auction.get("auctionIdInApp"), int_key=key, lot_id=lot_id,
                            value=opening, source=source, collected_at=collected_at,
                            note=("startPriceHidden" if auction.get("startPriceHidden") else None))
        if ev:
            stats["opening_events"][ev] = stats["opening_events"].get(ev, 0) + 1
    conn.commit()
    return stats


# ---------- outcomes ----------
RANK = {"unknown": 0, "unsold": 1, "hidden_price": 2, "subject_to_approval": 3, "visible_close": 4}


def record_outcome(conn, int_key, lot_id, cls: str, *, price=None, bid_price=None, bids_count=None,
                   bidders_count=None, source: str, evidence_ts: str, note: str | None = None) -> bool:
    """Upsert one outcome. price only counts for visible_close; 0 never stored.
    A weaker class never overwrites a stronger one; a newer visible price replaces an older one."""
    assert cls in OUTCOMES, cls
    price = pos_price(price)
    bid_price = pos_price(bid_price)
    if cls == "visible_close" and price is None:
        cls = "hidden_price"           # a "close" with no positive price is a hidden price, never 0
    if cls != "visible_close":
        bid_price = bid_price or price
        price = None
    key = (int(int_key), str(lot_id))
    obs_price = price or bid_price
    seen_obs = conn.execute("SELECT 1 FROM outcome_obs WHERE int_key=? AND lot_id=? AND outcome_class=? AND source=? "
                            "AND (price IS ? OR price=?) LIMIT 1", (*key, cls, source, obs_price, obs_price)).fetchone()
    if seen_obs is None:
        conn.execute("INSERT OR IGNORE INTO outcome_obs VALUES (?,?,?,?,?,?,?)",
                     (*key, cls, price or bid_price, source, evidence_ts, note))   # observation log: on change only
    cur = conn.execute("SELECT * FROM outcomes WHERE int_key=? AND lot_id=?", key).fetchone()
    if cur is not None:
        better = RANK[cls] > RANK[cur["outcome_class"]] or (
            RANK[cls] == RANK[cur["outcome_class"]] and (evidence_ts or "") >= (cur["evidence_ts"] or ""))
        same = (cur["outcome_class"] == cls and cur["final_price"] == price
                and (cur["bid_price"] == (bid_price or cur["bid_price"]))
                and (bids_count is None or cur["bids_count"] == bids_count)
                and (bidders_count is None or cur["bidders_count"] == bidders_count))
        if same:
            return False
        if not better:
            # still fill counts if missing
            if (bids_count is not None and cur["bids_count"] is None) or (bidders_count is not None and cur["bidders_count"] is None) \
                    or (bid_price is not None and cur["bid_price"] is None):
                conn.execute("UPDATE outcomes SET bids_count=COALESCE(bids_count,?), bidders_count=COALESCE(bidders_count,?), "
                             "bid_price=COALESCE(bid_price,?) WHERE int_key=? AND lot_id=?", (bids_count, bidders_count, bid_price, *key))
                return True
            return False
        conn.execute("""UPDATE outcomes SET outcome_class=?, final_price=?, bid_price=COALESCE(?,bid_price),
                        bids_count=COALESCE(?,bids_count), bidders_count=COALESCE(?,bidders_count), source=?,
                        evidence_ts=?, note=?, updated_at=? WHERE int_key=? AND lot_id=?""",
                     (cls, price, bid_price, bids_count, bidders_count, source, evidence_ts, note, now_iso(), *key))
        return True
    conn.execute("INSERT INTO outcomes VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                 (*key, cls, price, bid_price, bids_count, bidders_count, source, evidence_ts, note, now_iso()))
    return True


def classify_purchase(p: dict) -> tuple[str, float | None]:
    price = pos_price(p.get("price", p.get("amount")))
    if p.get("sold") is False:
        return "unsold", price
    if price is None:
        return "hidden_price", None
    if p.get("underReserved"):
        return "subject_to_approval", price
    return "visible_close", price


def poll_purchases(rec: dict) -> tuple[list, list, bool, str]:
    raw = rec.get("raw") or {}
    pub = raw.get("publicInfo") if isinstance(raw, dict) else None
    if isinstance(pub, dict):
        return pub.get("purchases") or [], pub.get("leadingBids") or [], bool(pub.get("isAuctionRunning")), rec.get("page_state") or ""
    return rec.get("purchases") or [], rec.get("leading") or [], bool(rec.get("running")), rec.get("page_state") or rec.get("state") or ""


def iter_jsonl(path: Path, start: int = 0, end: int | None = None):
    """Yield (offset_after_line, record) for complete, parseable lines only."""
    with open(path, "rb") as f:
        f.seek(start)
        pos = start
        for line in f:
            if end is not None and pos >= end:
                break
            pos += len(line)
            if not line.endswith(b"\n"):
                break                      # partial tail from a killed writer: ignored
            try:
                yield pos, json.loads(line)
            except Exception:
                continue


class TestDataRefused(RuntimeError):
    """Raised when an ingest is asked to read branch test-data or a record flagged test_injected."""


def is_test_data_path(path) -> bool:
    """True for any path inside a test-data checkout/ref. Nothing on the box ever ingests test-data."""
    parts = [x.lower() for x in Path(path).resolve().parts]
    return any(x in ("test-data", "test_data", "gh_test_data", "testdata") for x in parts)


def refuse_test_data(path) -> None:
    if is_test_data_path(path):
        raise TestDataRefused(f"refusing to ingest test-data path: {path}")


def ingest_poll_file(conn, path: Path, int_key: int, source: str = "account_poll") -> dict:
    refuse_test_data(path)
    stats = {"lines": 0, "outcome_changes": 0}
    last_purchased, last_state, last_ts = set(), "", None
    for _, rec in iter_jsonl(Path(path)):
        stats["lines"] += 1
        if rec.get("test_injected") or any(isinstance(x, dict) and x.get("test_injected") for x in (rec.get("purchases") or []) + (rec.get("leading") or [])):
            stats["test_injected_skipped"] = stats.get("test_injected_skipped", 0) + 1
            continue                                   # synthetic test record: never ingested
        if rec.get("http") not in (200, "200", None) and not rec.get("raw") and not rec.get("purchases"):
            continue
        purchases, leading, running, state = poll_purchases(rec)
        ts = rec.get("ts")
        lead = {str(b.get("lotIdInApp")): pos_price(b.get("price")) for b in leading if isinstance(b, dict)}
        for p in purchases:
            if not isinstance(p, dict) or p.get("lotIdInApp") is None:
                continue
            lid = str(p["lotIdInApp"])
            cls, price = classify_purchase(p)
            if record_outcome(conn, int_key, lid, cls, price=price, bid_price=lead.get(lid), source=source,
                              evidence_ts=ts, note=("underReserved" if p.get("underReserved") else None)):
                stats["outcome_changes"] += 1
            last_purchased.add(lid)
        last_state, last_ts = state or last_state, ts
    conn.commit()
    stats["last_state"], stats["purchased"] = last_state, len(last_purchased)
    return stats


def mark_unsold_after_end(conn, int_key: int, evidence_ts: str, purchased: set, source="account_poll_end") -> int:
    """Only after an ENDED poll with a published purchases list: vehicle lots absent from it are unsold."""
    if not purchased:
        return 0
    n = 0
    for r in conn.execute("SELECT lot_id FROM lots WHERE int_key=? AND is_vehicle=1", (int_key,)).fetchall():
        if r["lot_id"] not in purchased:
            n += record_outcome(conn, int_key, r["lot_id"], "unsold", source=source, evidence_ts=evidence_ts,
                                note="absent from purchases after ENDED")
    conn.commit()
    return n


def ingest_live_state(conn, state_path: Path, source: str = "live_pusher") -> dict:
    """bids_count / bidders_count / last bid from a live_capture state file (bidder ids are counted, never stored)."""
    st = json.loads(Path(state_path).read_text(encoding="utf-8"))
    key = int(st["int_key"])
    n = 0
    for lid, info in (st.get("lots") or {}).items():
        pp = pos_price(info.get("purchase_price"))
        cls = "visible_close" if pp else ("unknown" if not info.get("finalized") else "unknown")
        n += record_outcome(conn, key, lid, cls, price=pp, bid_price=info.get("last_amount"),
                            bids_count=info.get("count"), bidders_count=len(info.get("bidder_ids") or []) or None,
                            source=source, evidence_ts=info.get("updated_at") or st.get("saved_at") or now_iso())
    conn.commit()
    return {"int_key": key, "outcome_changes": n}
