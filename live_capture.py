#!/usr/bin/env python3
"""Capture live Bidspirit auction bids from public Pusher + account polling. No login.

Live floor events on BidSpirit_{house_code}:
  Auction.newBidAndPending       confirmed bid (arg.bid.price, lotItemId, id, status,
                                 bidderUserId, bidderNumber)
  Auction.unconfirmedPendingBid  not-yet-approved bid (do not count)
  Auction.bidStatusChanged       GOING_ONCE / GOING_TWICE / possibly SOLD
  Auction.directPurchase
  Auction.stateChanged
  Auction.soldAndNext            hammer + next lot (soldBid may be a JSON string)
  Auction.moveToLot
  Auction.updateApprovedConnectedParticipants
  Users.publicUserInfoUpdate / Users.userLogin / Users.portalUserUpdated
  Messages.text                  lot_start system messages

Catalog.leadingBidUpdate is NOT used on these live car sales.

Backup (and source of hammers for already-closed lots while the sale is still
RUNNING): GET /account/getAccountActionsForAuction?auctionKey=&withLeadingBids=true
publicInfo.purchases[].price is populated during the live sale after a lot closes.
Those prices have been observed to be zeroed after the auction ends.

Raw events: $HAMMER_LIVE_DIR/{intKey}_raw.jsonl (default <code dir>/data/live)
"""

from __future__ import annotations

import argparse
import json
import os
import queue
import signal
import subprocess
import sys
import threading
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).resolve().parent))
import hammer_source as hs  # noqa: E402  (Hammer: guarded, logged source access)
from update_history import upsert_rows  # noqa: E402
from opportunity import (  # noqa: E402
    extract_item_fields,
    ownership_history_text,
    parse_start_dt,
    event_dt,
    offset_sec,
)

IL = ZoneInfo("Asia/Jerusalem")
DIR = Path(os.environ.get("HAMMER_LIVE_DIR") or Path(__file__).resolve().parent / "data" / "live")
BASE = hs.BASE
UA = "Mozilla/5.0 (compatible; BidspiritHistoryCapture/1.0)"
PUSHER_PROTOCOL = 7
PUSHER_HOSTS = ["ws.pusherapp.com", "ws-mt1.pusher.com"]
DEFAULT_KEY_FALLBACK = "59db88470a8b5db31e45"
POLL_SECONDS = 2.5                                   # live in-auction cadence (unchanged)
# Low-rate HTTP state check while not RUNNING (live_capture), used when the backup_poller signal is missing or stale.
IDLE_CHECK_SECONDS = 70.0            # far before the scheduled start
PRESTART_CHECK_SECONDS = 25.0        # from 10 min before the scheduled start until RUNNING is seen
PRESTART_WINDOW_SECONDS = 600.0
SIGNAL_MAX_AGE_SECONDS = 100.0
POLLER_SIGNAL_PATH = os.environ.get("HAMMER_STATE_SIGNAL") or (
    str(Path(os.environ["HAMMER_POLL_DIR"]) / "state_signal.json") if os.environ.get("HAMMER_POLL_DIR") else "")
IDLE_POLL_SECONDS = max(30.0, min(60.0, float(os.environ.get("HAMMER_IDLE_POLL_SECONDS", "45"))))
LIVE_RECENT_EVENT_SECONDS = 120                      # any push event keeps the fast cadence for this long
# Auction-state strings observed on the box (legacy live files, hammer.db, data branch): PENDING, READY, PRE_AUCTION (not yet),
# RUNNING (live), PAUSED (brief in-auction pause, seconds, followed by RUNNING), POST_AUCTION, ENDED, ARCHIVED (ended).
# Anything else is UNKNOWN: never treated as ENDED, and it keeps the low-rate HTTP state check.
LIVE_STATES = {"RUNNING", "PAUSED", "LIVE", "STARTED", "IN_PROGRESS"}
NOT_YET_STATES = {"PENDING", "READY", "PRE_AUCTION", "SCHEDULED", "UPCOMING"}
ENDED_STATES = {"ENDED", "POST_SALE", "CLOSED", "CANCELLED", "CANCELED", "POST_AUCTION", "ARCHIVED"}
PUSHER_PING_EVERY = 30
STALE_AFTER = 75
RECONNECT_DELAY = 1
WATCHDOG_TICK = 5

EVENT_LEADING = "Catalog.leadingBidUpdate"
EVENT_NEW_BID = "Auction.newBidAndPending"
EVENT_UNCONFIRMED = "Auction.unconfirmedPendingBid"
EVENT_BID_STATUS = "Auction.bidStatusChanged"
EVENT_PURCHASE = "Auction.directPurchase"
EVENT_STATE = "Auction.stateChanged"
EVENT_SOLD_NEXT = "Auction.soldAndNext"
EVENT_MOVE_LOT = "Auction.moveToLot"
EVENT_PARTICIPANTS = "Auction.updateApprovedConnectedParticipants"
EVENT_USER_INFO = "Users.publicUserInfoUpdate"
EVENT_USER_LOGIN = "Users.userLogin"
EVENT_USER_PORTAL = "Users.portalUserUpdated"
EVENT_MESSAGE = "Messages.text"

USER_EVENTS = {EVENT_USER_INFO, EVENT_USER_LOGIN, EVENT_USER_PORTAL}


def now_il() -> datetime:
    return datetime.now(IL)


def iso_now() -> str:
    return now_il().strftime("%Y-%m-%dT%H:%M:%S%z")


def log(msg: str) -> None:
    print(f"{iso_now()} {msg}", flush=True)


def http_get_json(url: str, timeout: int = 25):
    """Hammer: every source request goes through hammer_source (request log + block rule).
    On 429/403/CAPTCHA the whole process exits cleanly (rc 0, so the supervisor does NOT restart)
    and no further request is made by any collector today."""
    try:
        return hs.get_json(url, "live_capture", timeout=timeout)
    except hs.SourceBlocked as e:
        log(f"SOURCE BLOCKED: {e}; stopping live capture for the day (no retry, no fallback)")
        os._exit(0)


def get_pusher_key() -> str:
    data, status = http_get_json(
        f"{BASE}/portal/getPortalInfo?region=IL&contentType=CARS&tzOffetInMinutes=-120"
    )
    try:
        key = data["sessionInfo"]["settings"]["pusherApiKey"]
        if key:
            log(f"pusherApiKey from getPortalInfo (HTTP {status})")
            return key
    except Exception:
        pass
    log(f"getPortalInfo missing pusherApiKey (HTTP {status}); using fallback")
    return DEFAULT_KEY_FALLBACK


def discover_running() -> list[dict]:
    hb, _ = http_get_json(f"{BASE}/portal/heartBeat?region=IL&contentType=CARS&page=/ui/live_capture")
    running = (hb or {}).get("runningAuctions") or {}
    found = []
    for key, info in running.items():
        page, status = http_get_json(
            f"{BASE}/portal/getAuctionPageData?intKey={key}&withHouseData=true&lang=he"
        )
        auction = (page or {}).get("auction") or {}
        house = (page or {}).get("house") or {}
        rec = {
            "intKey": int(key) if str(key).isdigit() else key,
            "house_code": auction.get("houseCode") or house.get("code"),
            "house": house.get("name") or "",
            "state": auction.get("state") or "",
            "date": auction.get("date") or "",
            "time": auction.get("time") or "",
            "title": auction.get("name") or "",
            "content": auction.get("contentType") or "",
            "region": auction.get("region") or "",
            "auctionIdInApp": auction.get("auctionIdInApp"),
            "stream": (info or {}).get("stream") if isinstance(info, dict) else None,
            "page_status": status,
        }
        found.append(rec)
        log(f"running auction {rec}")
    return found


def load_catalog(int_key: int) -> dict:
    items, _ = http_get_json(
        f"{BASE}/catalogs/getItems?catalogKey={int_key}&lang=he&allowEro=true&cdnSubDomain=cars"
    )
    page, _ = http_get_json(
        f"{BASE}/portal/getAuctionPageData?intKey={int_key}&withHouseData=true&lang=he"
    )
    auction = (page or {}).get("auction") or {}
    house = (page or {}).get("house") or {}
    mapping = {}
    for it in items or []:
        rec = {
            "lot": it.get("itemIndex"),
            "lot_id_in_app": it.get("idInApp"),
            "lot_mongo_id": it.get("id"),
            "make": (it.get("carInfo") or {}).get("manufacturer") or "",
            "model": (it.get("carInfo") or {}).get("model") or it.get("name") or "",
            "opening": it.get("directSalePrice") or it.get("startPrice"),
            "item": it,
        }
        if it.get("idInApp") is not None:
            mapping[str(it["idInApp"])] = rec
        if it.get("id"):
            mapping[str(it["id"])] = rec
    return {
        "int_key": int_key,
        "house_code": auction.get("houseCode") or house.get("code") or "",
        "house": house.get("name") or "",
        "auction_title": auction.get("name") or "",
        "auctionIdInApp": auction.get("auctionIdInApp"),
        "state": auction.get("state") or "",
        "date": auction.get("date") or "",
        "time": auction.get("time") or "",
        "start_time_millis": auction.get("startTimeMillis"),
        "auction_start": parse_start_dt(auction),
        "lots": mapping,
        "items": items or [],
    }


def extract_event(message: dict) -> dict | None:
    ev = message.get("event") or ""
    data = message.get("data")
    if ev.startswith("pusher"):
        return None
    if isinstance(data, str):
        try:
            data = json.loads(data)
        except json.JSONDecodeError:
            data = {"_unparsed": data}
    if not isinstance(data, dict):
        data = {"_data": data}
    return {
        "name": data.get("name") or ev,
        "houseCode": data.get("houseCode"),
        "arg": data.get("arg"),
        "id": data.get("id"),
        "eventTime": data.get("eventTime"),
        "channel": message.get("channel"),
        "pusher_event": ev,
        "data": data,
    }


def price_of(obj):
    if obj is None:
        return None
    if isinstance(obj, (int, float)):
        return None if obj in (0, 0.0) else (int(obj) if float(obj) == int(obj) else obj)
    if isinstance(obj, dict):
        for k in ("price", "actionPrice", "soldPrice"):
            if obj.get(k) not in (None, "", 0, 0.0, "0"):
                try:
                    v = obj[k]
                    return int(v) if float(v) == int(float(v)) else float(v)
                except (TypeError, ValueError):
                    continue
    return None


def bid_from_arg(arg) -> tuple[str | None, dict]:
    if not isinstance(arg, dict):
        return None, {}
    bid = arg.get("bid") if isinstance(arg.get("bid"), dict) else {}
    lot_id = arg.get("lotId") or arg.get("lotItemId") or bid.get("lotItemId") or bid.get("lotIdInApp")
    if arg.get("preBid") and isinstance(arg.get("preBid"), dict):
        bid = bid or arg["preBid"]
        lot_id = lot_id or arg.get("lotId") or arg["preBid"].get("lotItemId")
    return (str(lot_id) if lot_id not in (None, "") else None), bid


def parse_maybe_json(value):
    if isinstance(value, str):
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return value
    return value


def bidder_key(bid: dict | None) -> str:
    if not isinstance(bid, dict):
        return ""
    uid = bid.get("bidderUserId")
    if uid not in (None, "", 0, "0"):
        return str(uid)
    paddle = bid.get("bidderNumber")
    if paddle not in (None, ""):
        return f"paddle:{paddle}"
    return ""


def ev_ms(ev: dict, bid: dict | None = None) -> int | None:
    for src in ((bid or {}).get("bidTime"), ev.get("eventTime"), ev.get("id")):
        if src in (None, ""):
            continue
        try:
            v = int(src)
            if v < 10_000_000_000:
                v *= 1000
            return v
        except (TypeError, ValueError):
            continue
    return None


class AuctionTracker:
    def __init__(self, int_key: int, house_code: str, catalog: dict | None = None):
        self.int_key = int_key
        self.house_code = house_code
        self.catalog = catalog or {}
        self.current_lot_id: str | None = None
        self.lots: dict[str, dict] = {}
        self.seen_event_ids: set[str] = set()
        self.seen_bid_ids: dict[str, set] = {}
        self.ended = False
        self.state = self.catalog.get("state") or ""
        self.lock = threading.RLock()
        self.auction_start = self.catalog.get("auction_start")
        self.auction_bidder_ids: set[str] = set()
        self.connected_users: set[str] = set()
        self.user_first_seen: dict[str, int] = {}
        self.approved_peak = 0
        self.approved_last = 0
        self._last_flush_at = 0.0
        self.running_flag: bool | None = None      # last isAuctionRunning seen from the account poll
        self.last_event_ts = 0.0                   # last push event for this auction
        self.next_poll_at = 0.0
        self.checked_once = False                  # at least one HTTP state check done by live_capture
        self.last_signal_polls = None              # poll counter of the backup_poller seen last (signal change detection)
        self.detected_running_at: float | None = None
        self._load_state()

    def state_path(self) -> Path:
        return DIR / f"{self.int_key}_state.json"

    def raw_path(self) -> Path:
        return DIR / f"{self.int_key}_raw.jsonl"

    def _load_state(self) -> None:
        p = self.state_path()
        if not p.exists():
            return
        try:
            data = json.loads(p.read_text(encoding="utf-8"))
            self.current_lot_id = data.get("current_lot_id")
            self.lots = data.get("lots") or {}
            self.ended = bool(data.get("ended"))
            self.state = data.get("state") or self.state
            self.seen_event_ids = set((data.get("seen_event_ids") or [])[-8000:])
            raw_bids = data.get("seen_bid_ids") or {}
            self.seen_bid_ids = {k: set(v) for k, v in raw_bids.items()}
            self.auction_bidder_ids = set(data.get("auction_bidder_ids") or [])
            self.connected_users = set(data.get("connected_users") or [])
            raw_seen = data.get("user_first_seen") or {}
            self.user_first_seen = {str(k): int(v) for k, v in raw_seen.items() if v not in (None, "")}
            self.approved_peak = int(data.get("approved_peak") or 0)
            self.approved_last = int(data.get("approved_last") or 0)
            log(f"[{self.int_key}] loaded state lots={len(self.lots)} current={self.current_lot_id} "
                f"connected={len(self.connected_users)} bidders={len(self.auction_bidder_ids)} peak={self.approved_peak}")
        except Exception as e:
            log(f"[{self.int_key}] failed to load state: {e}")

    def save_state(self) -> None:
        payload = {
            "int_key": self.int_key,
            "house_code": self.house_code,
            "current_lot_id": self.current_lot_id,
            "lots": self.lots,
            "ended": self.ended,
            "state": self.state,
            "seen_event_ids": list(self.seen_event_ids)[-8000:],
            "seen_bid_ids": {k: list(v)[-4000:] for k, v in self.seen_bid_ids.items()},
            "auction_bidder_ids": list(self.auction_bidder_ids),
            "connected_users": list(self.connected_users)[-8000:],
            "user_first_seen": dict(list(self.user_first_seen.items())[-8000:]),
            "approved_peak": self.approved_peak,
            "approved_last": self.approved_last,
            "saved_at": iso_now(),
        }
        tmp = self.state_path().with_suffix(".json.tmp")
        tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        tmp.replace(self.state_path())

    def append_raw(self, frame: dict, parsed: dict | None) -> None:
        rec = {"ts": iso_now(), "frame": frame, "parsed": parsed}
        with self.raw_path().open("a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")

    def _lot_meta(self, lot_id: str) -> dict:
        return (self.catalog.get("lots") or {}).get(str(lot_id)) or {}

    def _lot_opportunity_fields(self, lot_id: str, info: dict) -> dict:
        meta = self._lot_meta(lot_id)
        item = meta.get("item") or {}
        row = {}
        if item:
            extracted = extract_item_fields(item)
            for k in ("plate", "vin", "ownership_current", "ownership_previous", "has_keys",
                      "photos_count", "docs_present", "condition_notes"):
                if extracted.get(k) not in (None, ""):
                    row[k] = extracted[k]
            if extracted.get("ownership_previous"):
                row["ownership_history"] = ownership_history_text(item.get("carInfo") or {})
        bidders = info.get("bidder_ids") or []
        if bidders:
            row["bidders_count"] = len(set(bidders))
        if self.auction_bidder_ids:
            row["auction_unique_bidders"] = len(self.auction_bidder_ids)
        if self.connected_users:
            row["auction_connected_users"] = len(self.connected_users)
        if self.approved_peak:
            row["approved_participants_peak"] = self.approved_peak
        first_ms = info.get("first_bid_ms")
        if first_ms and self.auction_start:
            row["first_bid_offset_sec"] = offset_sec(self.auction_start, event_dt(first_ms))
        seen_offsets = []
        for uid in bidders:
            ms = self.user_first_seen.get(str(uid))
            if ms and self.auction_start:
                seen_offsets.append(int((event_dt(ms) - self.auction_start).total_seconds()))
        if seen_offsets:
            row["first_bidder_seen_offset_sec"] = str(min(seen_offsets))
        return row

    def note_user(self, uid: str, when_ms: int | None) -> None:
        if not uid:
            return
        uid = str(uid)
        self.connected_users.add(uid)
        if when_ms:
            prev = self.user_first_seen.get(uid)
            if prev is None or when_ms < prev:
                self.user_first_seen[uid] = when_ms

    def flush_auction_fields(self, source: str = "live_pusher") -> None:
        rows = []
        seen = set()
        for it in self.catalog.get("items") or []:
            lid = str(it.get("idInApp") or "")
            if not lid or lid in seen:
                continue
            seen.add(lid)
            info = self.lots.get(lid) or self.lots.get(str(it.get("id") or "")) or {}
            row = {
                "auction_int_key": self.int_key,
                "house_code": self.house_code,
                "house": self.catalog.get("house") or "",
                "auction_title": self.catalog.get("auction_title") or "",
                "lot_id_in_app": it.get("idInApp"),
                "lot": it.get("itemIndex"),
                "lot_mongo_id": it.get("id"),
                "date": self.catalog.get("date") or "",
                "time": self.catalog.get("time") or "",
                "source": source,
            }
            row.update(self._lot_opportunity_fields(lid, info))
            rows.append(row)
        if rows:
            result = upsert_rows(rows)
            self._last_flush_at = time.time()
            log(f"[{self.int_key}] flush opportunity fields n={len(rows)} connected="
                f"{len(self.connected_users)} unique_bidders={len(self.auction_bidder_ids)} "
                f"peak={self.approved_peak} result={result}")

    def maybe_flush_auction_fields(self, source: str = "live_pusher", force: bool = False) -> None:
        if not force and self._last_flush_at and (time.time() - self._last_flush_at) < 120:
            return
        self.flush_auction_fields(source=source)

    def _upsert_lot(self, lot_id: str, *, finalize: bool, sold: str | None = None,
                    final_bid=None, source: str = "live_pusher") -> None:
        info = self.lots.get(lot_id) or {}
        meta = self._lot_meta(lot_id)
        amount = final_bid if final_bid not in (None, "", 0, "0") else info.get("last_amount")
        row = {
            "auction_int_key": self.int_key,
            "house_code": self.house_code,
            "house": self.catalog.get("house") or "",
            "auction_title": self.catalog.get("auction_title") or "",
            "lot_id_in_app": meta.get("lot_id_in_app") or (lot_id if str(lot_id).isdigit() else ""),
            "lot": meta.get("lot") or "",
            "lot_mongo_id": meta.get("lot_mongo_id") or "",
            "date": self.catalog.get("date") or "",
            "time": self.catalog.get("time") or "",
            "source": source,
        }
        row.update(self._lot_opportunity_fields(lot_id, info))
        if amount not in (None, "", 0, "0"):
            row["final_bid"] = amount
        if info.get("count"):
            row["bids_count"] = info.get("count")
        if sold:
            row["sold"] = sold
        if not row.get("lot_id_in_app") and not row.get("lot"):
            log(f"[{self.int_key}] skip upsert, unknown lot id {lot_id}")
            return
        result = upsert_rows([row])
        log(f"[{self.int_key}] upsert lot={row.get('lot')} id={row.get('lot_id_in_app')} "
            f"final_bid={row.get('final_bid')} bids_count={row.get('bids_count')} "
            f"sold={row.get('sold', '')} result={result}")
        if finalize:
            info["finalized"] = True
            if amount not in (None, "", 0, "0"):
                info["last_amount"] = amount
            self.lots[lot_id] = info

    def _finalize_lot(self, lot_id: str, reason: str, final_bid=None, sold: str | None = None,
                      source: str = "live_pusher") -> None:
        info = self.lots.setdefault(lot_id, {"count": 0, "last_amount": None, "finalized": False})
        if final_bid not in (None, "", 0, "0"):
            info["last_amount"] = final_bid
        log(f"[{self.int_key}] finalize lot {lot_id} reason={reason} "
            f"count={info.get('count')} last={info.get('last_amount')} sold={sold}")
        self._upsert_lot(lot_id, finalize=True, sold=sold, final_bid=final_bid, source=source)

    def _maybe_switch_lot(self, lot_id: str) -> None:
        if self.current_lot_id and self.current_lot_id != lot_id:
            prev = self.lots.get(self.current_lot_id) or {}
            if not prev.get("finalized"):
                self._finalize_lot(self.current_lot_id, "lot_change")
        self.current_lot_id = lot_id

    def record_confirmed_bid(self, lot_id: str, price, bid_id, status: str | None, ev_id=None,
                             bidder: str = "", when_ms: int | None = None) -> None:
        if ev_id and str(ev_id) in self.seen_event_ids:
            return
        if ev_id:
            self.seen_event_ids.add(str(ev_id))
        self._maybe_switch_lot(lot_id)
        info = self.lots.setdefault(lot_id, {"count": 0, "last_amount": None, "finalized": False})
        seen = self.seen_bid_ids.setdefault(lot_id, set())
        new_bid = False
        if bid_id not in (None, "", -1, "-1"):
            if str(bid_id) not in seen:
                seen.add(str(bid_id))
                new_bid = True
        else:
            # no stable id: count only if price moved
            if price is not None and price != info.get("last_amount"):
                new_bid = True
        if new_bid:
            info["count"] = int(info.get("count") or 0) + 1
        if price is not None:
            info["last_amount"] = price
        if bidder:
            ids = set(info.get("bidder_ids") or [])
            ids.add(str(bidder))
            info["bidder_ids"] = sorted(ids)
            self.auction_bidder_ids.add(str(bidder))
            self.note_user(str(bidder), when_ms)
        if when_ms and not info.get("first_bid_ms"):
            info["first_bid_ms"] = when_ms
        info["finalized"] = False
        info["status"] = status or info.get("status")
        info["updated_at"] = iso_now()
        self.lots[lot_id] = info
        log(f"[{self.int_key}] bid lot={lot_id} count={info['count']} last={info['last_amount']} "
            f"status={status} new={new_bid} bid_id={bid_id}")
        if status and str(status).upper() in {"SOLD", "SOLD_YES", "CLOSED", "FINISHED"}:
            self._finalize_lot(lot_id, f"status:{status}", final_bid=price, sold="yes")
            if self.current_lot_id == lot_id:
                self.current_lot_id = None

    def on_new_bid(self, ev: dict) -> None:
        arg = ev.get("arg") if isinstance(ev.get("arg"), dict) else {}
        lot_id, bid = bid_from_arg(arg)
        if not lot_id:
            log(f"[{self.int_key}] {ev.get('name')} missing lotId: {arg}")
            return
        self.record_confirmed_bid(
            lot_id, price_of(bid), bid.get("id"), bid.get("status") or arg.get("status"), ev.get("id"),
            bidder=bidder_key(bid), when_ms=ev_ms(ev, bid),
        )

    def on_unconfirmed(self, ev: dict) -> None:
        arg = ev.get("arg") if isinstance(ev.get("arg"), dict) else {}
        lot_id, bid = bid_from_arg(arg)
        if not lot_id:
            return
        # Preview only: switch current lot, do not increment count.
        self._maybe_switch_lot(lot_id)
        info = self.lots.setdefault(lot_id, {"count": 0, "last_amount": None, "finalized": False})
        price = price_of(bid)
        if price is not None:
            info["pending_amount"] = price
        info["updated_at"] = iso_now()
        self.lots[lot_id] = info

    def on_bid_status(self, ev: dict) -> None:
        arg = ev.get("arg") if isinstance(ev.get("arg"), dict) else {}
        lot_id, bid = bid_from_arg(arg)
        status = arg.get("status") or bid.get("status")
        if not lot_id:
            return
        price = price_of(bid)
        if status and str(status).upper() in {"SOLD", "SOLD_YES", "CLOSED", "FINISHED"}:
            self.record_confirmed_bid(
                lot_id, price, bid.get("id"), status, ev.get("id"),
                bidder=bidder_key(bid), when_ms=ev_ms(ev, bid),
            )
        else:
            self._maybe_switch_lot(lot_id)
            info = self.lots.setdefault(lot_id, {"count": 0, "last_amount": None, "finalized": False})
            if price is not None:
                info["last_amount"] = price
            info["status"] = status
            info["updated_at"] = iso_now()
            self.lots[lot_id] = info
            log(f"[{self.int_key}] bidStatus lot={lot_id} status={status} price={price}")

    def on_purchase_event(self, ev: dict) -> None:
        arg = ev.get("arg") if isinstance(ev.get("arg"), dict) else {}
        lot_id, bid = bid_from_arg(arg)
        if not lot_id:
            for k in ("lotItemId", "lotId", "lotIdInApp"):
                if arg.get(k) not in (None, ""):
                    lot_id = str(arg[k])
                    break
        amount = price_of(arg) or price_of(bid)
        if not lot_id:
            log(f"[{self.int_key}] directPurchase missing lot id: {arg}")
            return
        if self.current_lot_id and self.current_lot_id != lot_id:
            self._finalize_lot(self.current_lot_id, "lot_change_before_purchase")
        info = self.lots.setdefault(lot_id, {"count": 0, "last_amount": None, "finalized": False})
        if amount is not None:
            info["last_amount"] = amount
        if not info.get("count"):
            info["count"] = 1
        self.lots[lot_id] = info
        self._finalize_lot(lot_id, "directPurchase", final_bid=amount, sold="yes")
        if self.current_lot_id == lot_id:
            self.current_lot_id = None

    def on_sold_and_next(self, ev: dict) -> None:
        arg = ev.get("arg") if isinstance(ev.get("arg"), dict) else {}
        sold = parse_maybe_json(arg.get("soldBid"))
        if not isinstance(sold, dict):
            sold = {}
        lot_id = sold.get("lotItemId") or sold.get("lotId") or arg.get("lotItemId")
        if lot_id not in (None, ""):
            lot_id = str(lot_id)
            self.record_confirmed_bid(
                lot_id, price_of(sold), sold.get("id"), sold.get("status") or "SOLD", ev.get("id"),
                bidder=bidder_key(sold), when_ms=ev_ms(ev, sold),
            )
            self._finalize_lot(lot_id, "soldAndNext", final_bid=price_of(sold), sold="yes")
            if self.current_lot_id == lot_id:
                self.current_lot_id = None
        next_id = arg.get("nextLotId")
        if next_id not in (None, ""):
            self.current_lot_id = str(next_id)
            nxt = self.lots.setdefault(str(next_id), {"count": 0, "last_amount": None, "finalized": False})
            nxt["lot_started_ms"] = ev_ms(ev)
            self.lots[str(next_id)] = nxt
            log(f"[{self.int_key}] soldAndNext next={next_id} sold={lot_id} price={price_of(sold)}")

    def on_move_to_lot(self, ev: dict) -> None:
        arg = ev.get("arg") if isinstance(ev.get("arg"), dict) else {}
        lot_id = arg.get("lotId") or arg.get("currentLotId") or arg.get("nextLotId") or arg.get("lotItemId")
        prev = arg.get("previousLotId") or arg.get("fromLotId")
        if prev and not (self.lots.get(str(prev)) or {}).get("finalized"):
            self._finalize_lot(str(prev), "moveToLot")
        if lot_id not in (None, ""):
            if self.current_lot_id and self.current_lot_id != str(lot_id):
                prev_info = self.lots.get(self.current_lot_id) or {}
                if not prev_info.get("finalized"):
                    self._finalize_lot(self.current_lot_id, "moveToLot")
            self.current_lot_id = str(lot_id)
            info = self.lots.setdefault(str(lot_id), {"count": 0, "last_amount": None, "finalized": False})
            info["lot_started_ms"] = ev_ms(ev)
            self.lots[str(lot_id)] = info
            log(f"[{self.int_key}] moveToLot {lot_id}")

    def on_participants(self, ev: dict) -> None:
        arg = ev.get("arg") if isinstance(ev.get("arg"), dict) else {}
        n = arg.get("approvedConnectedParticipants")
        try:
            n = int(n)
        except (TypeError, ValueError):
            return
        self.approved_last = n
        if n > self.approved_peak:
            self.approved_peak = n
            log(f"[{self.int_key}] approvedConnectedParticipants peak={self.approved_peak}")

    def on_user_event(self, ev: dict) -> None:
        arg = ev.get("arg")
        uid = None
        when = ev_ms(ev)
        if isinstance(arg, int):
            uid = str(arg)
        elif isinstance(arg, dict):
            if arg.get("id") not in (None, ""):
                uid = str(arg.get("id"))
            login_ts = arg.get("lastLoginTimeStamp")
            # Use lastLogin only when it is close to this event (same session join).
            try:
                login_ms = int(login_ts)
                if login_ms < 10_000_000_000:
                    login_ms *= 1000
                if when and abs(when - login_ms) <= 6 * 3600 * 1000:
                    when = min(when, login_ms)
            except (TypeError, ValueError):
                pass
        if uid:
            self.note_user(uid, when)

    def on_message_text(self, ev: dict) -> None:
        arg = ev.get("arg") if isinstance(ev.get("arg"), dict) else {}
        lot_id = arg.get("currentLotId")
        if lot_id not in (None, ""):
            lot_id = str(lot_id)
            if arg.get("textKey") in {"lot_start_credit_card_message", "lot_start", "lotStart"} or arg.get("isSystemMessage"):
                if self.current_lot_id and self.current_lot_id != lot_id:
                    prev = self.lots.get(self.current_lot_id) or {}
                    # Do not finalize on every system message; soldAndNext handles hammer.
                    pass
                if not (self.lots.get(lot_id) or {}).get("lot_started_ms"):
                    info = self.lots.setdefault(lot_id, {"count": 0, "last_amount": None, "finalized": False})
                    info["lot_started_ms"] = ev_ms(ev) or arg.get("time")
                    self.lots[lot_id] = info

    def on_state_changed(self, ev: dict) -> None:
        arg = ev.get("arg") if isinstance(ev.get("arg"), dict) else {}
        state = (arg.get("state") or "").upper()
        self.state = state or self.state
        log(f"[{self.int_key}] auction state -> {state} arg={arg}")
        if state in ENDED_STATES:            # N2: shared ended list (incl. POST_AUCTION, ARCHIVED) so a websocket end still triggers the final refresh
            self.finish_auction(reason=f"state:{state}")

    def apply_purchases(self, purchases: list) -> int:
        """Upsert hammers from publicInfo.purchases. Returns number of new/updated sold lots."""
        if not purchases:
            return 0
        applied = 0
        sold_ids = set()
        for p in purchases:
            price = p.get("price")
            if price in (None, 0, 0.0, "0"):
                continue
            lot_id = None
            if p.get("lotIdInApp") not in (None, ""):
                lot_id = str(p["lotIdInApp"])
            elif p.get("lotId"):
                lot_id = str(p["lotId"])
            if not lot_id:
                continue
            sold_ids.add(lot_id)
            info = self.lots.setdefault(lot_id, {"count": 0, "last_amount": None, "finalized": False})
            already = info.get("purchase_price")
            if already == price and info.get("finalized"):
                continue
            info["purchase_price"] = price
            info["last_amount"] = price
            self.lots[lot_id] = info
            if self.current_lot_id == lot_id:
                self.current_lot_id = None
            self._finalize_lot(lot_id, "account_purchases", final_bid=price, sold="yes",
                               source="account_purchases;live_pusher")
            applied += 1
        return applied

    def refresh_sold(self) -> None:
        data, status = http_get_json(
            f"{BASE}/account/getAccountActionsForAuction?auctionKey={self.int_key}&withLeadingBids=true"
        )
        if not data:
            log(f"[{self.int_key}] getAccountActionsForAuction failed HTTP {status}")
            return
        pub = data.get("publicInfo") or {}
        purchases = pub.get("purchases") or []
        leading = pub.get("leadingBids") or []
        running = pub.get("isAuctionRunning")
        if isinstance(running, bool):
            self.running_flag = running
        self.checked_once = True
        if self.running_flag is True and self.detected_running_at is None:
            self.detected_running_at = time.time()
        log(f"[{self.int_key}] account poll purchases={len(purchases)} leading={len(leading)} running={running} HTTP {status}")
        with self.lock:
            self.apply_purchases(purchases)
            priced = [p for p in purchases if p.get("price") not in (None, 0, 0.0, "0")]
            self._refresh_sold_locked(priced)

    def _refresh_sold_locked(self, priced: list) -> None:
        # If the house published any priced purchases, mark remaining catalog lots unsold only after auction end.
        if self.ended and priced:
            sold_ids = set()
            for p in priced:
                if p.get("lotIdInApp") not in (None, ""):
                    sold_ids.add(str(p["lotIdInApp"]))
                if p.get("lotId"):
                    sold_ids.add(str(p["lotId"]))
            rows = []
            for it in self.catalog.get("items") or []:
                lid = str(it.get("idInApp") or "")
                mongo = str(it.get("id") or "")
                if lid in sold_ids or mongo in sold_ids:
                    continue
                rows.append({
                    "auction_int_key": self.int_key,
                    "house_code": self.house_code,
                    "lot": it.get("itemIndex"),
                    "lot_id_in_app": it.get("idInApp"),
                    "lot_mongo_id": it.get("id"),
                    "sold": "no",
                    "source": "account_purchases",
                })
            if rows:
                result = upsert_rows(rows)
                log(f"[{self.int_key}] unsold mark upsert={result} n={len(rows)}")
        self.maybe_flush_auction_fields(source="account_purchases;live_pusher")

    def finish_auction(self, reason: str) -> None:
        if self.current_lot_id:
            self._finalize_lot(self.current_lot_id, f"auction_end:{reason}")
            self.current_lot_id = None
        for lid, info in list(self.lots.items()):
            if not info.get("finalized") and (info.get("count") or info.get("last_amount")):
                self._finalize_lot(lid, f"auction_end_remaining:{reason}")
        self.ended = True
        self.refresh_sold()
        self.save_state()

    def state_class(self) -> str:
        """'ended' | 'live' | 'not_yet' | 'unknown'. Unknown is never 'ended'."""
        if self.ended:
            return "ended"
        st = (self.state or "").upper()
        if st in ENDED_STATES:
            return "ended"
        if self.running_flag is True or st in LIVE_STATES:
            return "live"
        if not st or st in NOT_YET_STATES:
            return "not_yet" if st else "unknown"
        return "unknown"

    def seconds_to_start(self, now: float) -> float | None:
        a = self.auction_start
        if a is None:
            return None
        try:
            if isinstance(a, (int, float)):
                return float(a) / (1000.0 if a > 1e11 else 1.0) - now
            if isinstance(a, str):
                a = datetime.fromisoformat(a)
            return a.timestamp() - now
        except Exception:
            return None

    def idle_check_interval(self, now: float) -> float:
        """Low-rate HTTP state check while not RUNNING: every 60-75 s, denser (20-30 s) from 10 min before the scheduled
        start until RUNNING is seen (also when the start is late)."""
        tts = self.seconds_to_start(now)
        if tts is not None and tts <= PRESTART_WINDOW_SECONDS:
            return PRESTART_CHECK_SECONDS
        return IDLE_CHECK_SECONDS

    def poll_interval(self, now: float | None = None):
        """HTTP poll cadence of live_capture.
        2.5 s while the auction is live (RUNNING/PAUSED, running flag true, or a push event in the last 2 min).
        Not-yet-RUNNING / unknown: a low-rate HTTP state check (idle_check_interval), so the RUNNING transition is detected
        from HTTP alone within one check interval even if no websocket event ever arrives.
        ENDED: None (no polling; backup_poller keeps the 60 min tail)."""
        now = time.time() if now is None else now
        cls = self.state_class()
        if cls == "ended":
            return None
        if cls == "live" or now - self.last_event_ts < LIVE_RECENT_EVENT_SECONDS:
            return POLL_SECONDS
        return self.idle_check_interval(now)

    def handle(self, ev: dict) -> None:
        self.last_event_ts = time.time()
        with self.lock:
            name = ev.get("name") or ""
            if name in (EVENT_NEW_BID, EVENT_LEADING):
                self.on_new_bid(ev)
            elif name == EVENT_UNCONFIRMED:
                self.on_unconfirmed(ev)
            elif name == EVENT_BID_STATUS:
                self.on_bid_status(ev)
            elif name == EVENT_PURCHASE:
                self.on_purchase_event(ev)
            elif name == EVENT_STATE:
                self.on_state_changed(ev)
            elif name == EVENT_SOLD_NEXT:
                self.on_sold_and_next(ev)
            elif name == EVENT_MOVE_LOT:
                self.on_move_to_lot(ev)
            elif name == EVENT_PARTICIPANTS:
                self.on_participants(ev)
            elif name in USER_EVENTS:
                self.on_user_event(ev)
            elif name == EVENT_MESSAGE:
                self.on_message_text(ev)
            else:
                log(f"[{self.int_key}] event {name}")
            self.save_state()


class PusherClient:
    """One independent Pusher websocket. Never share this across houses."""

    def __init__(self, key: str, channels: list[str], on_message, label: str = ""):
        self.key = key
        self.channels = list(dict.fromkeys(channels))
        self.on_message = on_message
        self.label = label or (",".join(self.channels) or "pusher")
        self.hosts = list(PUSHER_HOSTS)
        self.host_used: str | None = None
        self.connected = threading.Event()
        self.subscribed: set[str] = set()
        self.subscribe_ok = threading.Event()
        self.stop = threading.Event()
        self.socket = None
        self._thread = None
        self.socket_id = None
        self.last_error = None
        self.connect_ok = False
        self.ever_connected = False
        self.last_message_at = 0.0
        self.last_message_iso = ""
        self._host_index = 0
        self._send_lock = threading.Lock()
        self.gap_count = 0

    def url(self, host: str) -> str:
        qs = urllib.parse.urlencode({
            "protocol": PUSHER_PROTOCOL,
            "client": "js",
            "version": "3.2.1",
            "flash": "false",
        })
        return f"wss://{host}/app/{self.key}?{qs}"

    def start(self) -> None:
        import websocket  # type: ignore
        self._websocket_mod = websocket

        def runner():
            while not self.stop.is_set():
                host = self.hosts[self._host_index % len(self.hosts)]
                url = self.url(host)
                log(f"[{self.label}] connecting {url}")
                try:
                    self.socket = websocket.WebSocketApp(
                        url,
                        on_open=lambda ws, h=host: self._on_open(ws, h),
                        on_message=self._on_raw,
                        on_error=self._on_error,
                        on_close=self._on_close,
                    )
                    # No RFC websocket pings: they caused "ping/pong timed out"
                    # drops this morning and left the socket dead through the
                    # start of the 09:00 sale. Keepalive is pusher:ping below.
                    self.socket.run_forever()
                except Exception as e:
                    self.last_error = str(e)
                    log(f"[{self.label}] websocket loop error: {e}")
                if self.stop.is_set():
                    break
                if not self.ever_connected:
                    self._host_index += 1
                self._log_gap("socket_loop_ended")
                log(f"[{self.label}] reconnecting in {RECONNECT_DELAY}s")
                if self.stop.wait(RECONNECT_DELAY):
                    break

        def watchdog():
            last_ping = 0.0
            while not self.stop.wait(WATCHDOG_TICK):
                now = time.time()
                if not self.connected.is_set() and not self.socket:
                    continue
                if self.connected.is_set() and (now - last_ping) >= PUSHER_PING_EVERY:
                    last_ping = now
                    if not self._send({"event": "pusher:ping", "data": {}}):
                        log(f"[{self.label}] pusher:ping send failed; closing socket")
                        self._close_socket()
                        continue
                if self.last_message_at and (now - self.last_message_at) > STALE_AFTER:
                    self._log_gap("stale_no_messages")
                    self._close_socket()

        self._thread = threading.Thread(target=runner, name=f"pusher-{self.label}", daemon=True)
        self._thread.start()
        threading.Thread(target=watchdog, name=f"watchdog-{self.label}", daemon=True).start()

    def _log_gap(self, reason: str) -> None:
        if not self.last_message_at and not self.ever_connected:
            return
        silent = (time.time() - self.last_message_at) if self.last_message_at else -1
        # Only log a GAP when the hole is meaningful (not a clean shutdown).
        if silent < 5 and reason != "stale_no_messages":
            return
        self.gap_count += 1
        log(f"GAP house={self.label} reason={reason} silent_s={silent:.0f} "
            f"last_message={self.last_message_iso or 'never'} socket_id={self.socket_id} "
            f"host={self.host_used} connected={self.connected.is_set()}")

    def _close_socket(self) -> None:
        """Unblock run_forever quickly, even if send/recv is stuck."""
        app = self.socket
        self.connected.clear()
        self.subscribe_ok.clear()
        try:
            sock = getattr(app, "sock", None) if app is not None else None
            if sock is not None:
                try:
                    sock.settimeout(1)
                except Exception:
                    pass
                try:
                    sock.shutdown(2)
                except Exception:
                    pass
                try:
                    sock.close()
                except Exception:
                    pass
            if app is not None:
                try:
                    app.close()
                except Exception:
                    pass
        finally:
            pass

    def _send(self, payload: dict) -> bool:
        app = self.socket
        if not app:
            return False
        try:
            sock = getattr(app, "sock", None)
            if sock is not None:
                try:
                    sock.settimeout(5)
                except Exception:
                    pass
            with self._send_lock:
                app.send(json.dumps(payload))
            return True
        except Exception as e:
            log(f"[{self.label}] send failed: {e}")
            return False

    def _on_open(self, ws, host: str) -> None:
        log(f"[{self.label}] websocket open host={host}")
        self.host_used = host

    def _on_error(self, ws, error) -> None:
        self.last_error = str(error)
        log(f"[{self.label}] websocket error: {error}")

    def _on_close(self, ws, status, msg) -> None:
        was_connected = self.connected.is_set() or bool(self.socket_id)
        self.connected.clear()
        self.subscribe_ok.clear()
        self.subscribed.clear()
        self.connect_ok = False
        log(f"[{self.label}] websocket closed status={status} msg={msg}")
        if was_connected and not self.stop.is_set():
            self._log_gap("on_close")

    def _on_raw(self, ws, message: str) -> None:
        self.last_message_at = time.time()
        self.last_message_iso = iso_now()
        try:
            frame = json.loads(message)
        except json.JSONDecodeError:
            log(f"[{self.label}] non-json frame: {message[:300]}")
            return
        ev = frame.get("event") or ""
        data = frame.get("data")
        if isinstance(data, str):
            try:
                data_obj = json.loads(data)
            except json.JSONDecodeError:
                data_obj = data
        else:
            data_obj = data

        if ev == "pusher:connection_established":
            if isinstance(data_obj, dict):
                self.socket_id = data_obj.get("socket_id")
            self.connected.set()
            self.connect_ok = True
            self.ever_connected = True
            log(f"[{self.label}] pusher connected socket_id={self.socket_id} host={self.host_used}")
            self._subscribe_all()
            return
        if ev == "pusher:ping":
            self._send({"event": "pusher:pong", "data": {}})
            return
        if ev == "pusher:pong":
            return
        if ev == "pusher:error":
            log(f"[{self.label}] pusher:error {frame}")
            self.last_error = str(frame)
            return
        if ev == "pusher_internal:subscription_succeeded":
            ch = frame.get("channel")
            self.subscribed.add(ch)
            log(f"[{self.label}] subscribed {ch} ({len(self.subscribed)}/{len(self.channels)})")
            if self.channels and set(self.channels) <= self.subscribed:
                self.subscribe_ok.set()
            return
        # Hand off to the app worker immediately so this receive thread
        # never blocks on disk, locks, or HTTP.
        try:
            self.on_message(frame)
        except Exception:
            log(traceback.format_exc())

    def _subscribe_all(self) -> None:
        for ch in self.channels:
            log(f"[{self.label}] subscribing {ch}")
            self._send({"event": "pusher:subscribe", "data": {"channel": ch}})

    def wait_connected(self, timeout: float) -> bool:
        return self.connected.wait(timeout)

    def wait_subscribed(self, timeout: float) -> bool:
        if not self.channels:
            return self.connected.is_set()
        return self.subscribe_ok.wait(timeout)

    def shutdown(self) -> None:
        self.stop.set()
        self._close_socket()


class CaptureApp:
    def __init__(self, auctions: list[tuple[str, int]], until: datetime | None, also_channels: list[str],
                 verify: bool = False):
        self.trackers: dict[int, AuctionTracker] = {}
        self.house_to_keys: dict[str, list[int]] = {}
        self.unassigned_raw = DIR / "unassigned_raw.jsonl"
        self.until = until
        self.also_channels = also_channels
        self.verify = verify
        self.event_count = 0
        self.bidspirit_event_count = 0
        self.clients: list[PusherClient] = []
        self.client: PusherClient | None = None
        self.key = None
        self._stop = threading.Event()
        self._event_q: queue.Queue = queue.Queue(maxsize=5000)
        self._worker = None

        for house_code, int_key in auctions:
            log(f"loading catalog {house_code} {int_key}")
            catalog = load_catalog(int_key)
            if catalog.get("house_code"):
                house_code = catalog["house_code"]
            catalog.setdefault("house_code", house_code)
            tr = AuctionTracker(int_key, house_code, catalog)
            self.trackers[int_key] = tr
            self.house_to_keys.setdefault(house_code, []).append(int_key)
            log(f"watch {house_code}/{int_key} lots_mapped={len(catalog.get('lots') or {})} "
                f"auctionIdInApp={catalog.get('auctionIdInApp')} state={catalog.get('state')}")

    def channels(self) -> list[str]:
        ch = [f"BidSpirit_{code}" for code in self.house_to_keys]
        ch.extend(self.also_channels)
        return list(dict.fromkeys(ch))

    def _tracker_for(self, ev: dict, channel: str | None) -> list[AuctionTracker]:
        house = ev.get("houseCode") if ev else None
        if not house and channel and channel.startswith("BidSpirit_"):
            house = channel[len("BidSpirit_"):]
        keys = self.house_to_keys.get(house or "", [])
        arg = (ev or {}).get("arg") if ev else None
        auction_app_id = None
        if isinstance(arg, dict):
            auction_app_id = arg.get("auctionId") or arg.get("auctionIdInApp")
            bid = arg.get("bid") if isinstance(arg.get("bid"), dict) else {}
            auction_app_id = auction_app_id or bid.get("auctionId") or bid.get("auctionIdInApp")
            pre = arg.get("preBid")
            if auction_app_id is None and isinstance(pre, dict):
                auction_app_id = pre.get("auctionIdInApp") or pre.get("auctionId")
        matches = []
        for k in keys:
            tr = self.trackers[k]
            if auction_app_id is not None and tr.catalog.get("auctionIdInApp") is not None:
                if str(tr.catalog["auctionIdInApp"]) != str(auction_app_id):
                    continue
            matches.append(tr)
        if not matches and keys:
            matches = [self.trackers[k] for k in keys]
        return matches

    def enqueue_message(self, frame: dict) -> None:
        try:
            self._event_q.put_nowait(frame)
        except queue.Full:
            log("WARN: event queue full; dropping a frame (receiver still alive)")

    def _event_worker(self) -> None:
        while not self._stop.is_set():
            try:
                frame = self._event_q.get(timeout=0.5)
            except queue.Empty:
                continue
            try:
                self._dispatch(frame)
            except Exception:
                log(traceback.format_exc())

    def _dispatch(self, frame: dict) -> None:
        self.event_count += 1
        parsed = extract_event(frame)
        if parsed:
            self.bidspirit_event_count += 1
        if self.verify:
            name = (parsed or {}).get("name") or frame.get("event")
            ch = frame.get("channel")
            if self.event_count <= 8 or (parsed and parsed.get("name") in
                                         {EVENT_NEW_BID, EVENT_SOLD_NEXT, EVENT_BID_STATUS}):
                log(f"verify event #{self.event_count} {name} ch={ch}")
            return
        trackers = self._tracker_for(parsed, (parsed or {}).get("channel") or frame.get("channel"))
        if trackers:
            for tr in trackers:
                tr.append_raw(frame, parsed)
                if parsed:
                    tr.handle(parsed)
        else:
            rec = {"ts": iso_now(), "frame": frame, "parsed": parsed}
            with self.unassigned_raw.open("a", encoding="utf-8") as f:
                f.write(json.dumps(rec, ensure_ascii=False) + "\n")
            if parsed:
                log(f"unassigned event {parsed.get('name')} house={parsed.get('houseCode')} ch={frame.get('channel')}")

    def _apply_poller_signal(self, tr, now: float) -> bool:
        """Read the backup_poller's shared state signal (polls/state_signal.json). Returns True if a NEW observation for this
        auction was applied (then no HTTP request is needed now). A stale/missing signal returns False -> own HTTP check."""
        path = POLLER_SIGNAL_PATH
        if not path:
            return False
        try:
            sig = json.loads(Path(path).read_text())
            a = (sig.get("auctions") or {}).get(str(tr.int_key))
            if not a:
                return False
            age = now - float(a.get("epoch", 0))
            if age > SIGNAL_MAX_AGE_SECONDS or age < -5:
                return False                      # stale (or from the future): do our own HTTP check
            if a.get("polls") == tr.last_signal_polls:
                return True                       # fresh signal, nothing new: the poller is alive, no extra HTTP request
            tr.last_signal_polls = a.get("polls")
            tr.checked_once = True
            if isinstance(a.get("running"), bool):
                tr.running_flag = a["running"]
            st = str(a.get("state") or "").upper()
            if st:
                tr.state = st
                if st in ENDED_STATES and not tr.ended:
                    tr.finish_auction(reason=f"poller_signal:{st}")
            if (tr.running_flag is True or st in LIVE_STATES) and tr.detected_running_at is None:
                tr.detected_running_at = now
            return True
        except Exception:
            return False

    def _poll_once(self, now: float | None = None) -> int:
        now = time.time() if now is None else now
        n = 0
        for tr in list(self.trackers.values()):
            if tr.ended or now < tr.next_poll_at:
                continue
            iv = tr.poll_interval(now)
            if iv is None:                      # ENDED: left to backup_poller (60 min tail); nothing to poll here
                tr.next_poll_at = now + POLL_SECONDS
                continue
            if iv != POLL_SECONDS and self._apply_poller_signal(tr, now):
                # the backup_poller just made a state observation: use it instead of a second HTTP request
                iv2 = tr.poll_interval(now)
                tr.next_poll_at = now + (iv2 if iv2 is not None else POLL_SECONDS)
                continue
            try:
                # HTTP is done without the tracker lock so a slow poll cannot
                # stall the websocket receive path.
                tr.refresh_sold()
                with tr.lock:
                    tr.save_state()
                n += 1
            except Exception:
                log(traceback.format_exc())
            tr.next_poll_at = now + iv
        return n

    def _poll_loop(self) -> None:
        while not self._stop.wait(POLL_SECONDS):
            self._poll_once()

    def run(self, key: str, connect_timeout: float = 20, subscribe_timeout: float = 20) -> dict:
        self.key = key
        self._worker = threading.Thread(target=self._event_worker, name="event-worker", daemon=True)
        self._worker.start()
        channels = self.channels()
        self.clients = []
        for ch in channels:
            label = ch[len("BidSpirit_"):] if ch.startswith("BidSpirit_") else ch
            client = PusherClient(key, [ch], self.enqueue_message, label=label)
            client.start()
            self.clients.append(client)
        self.client = self.clients[0] if self.clients else None

        deadline = time.time() + connect_timeout
        for cl in self.clients:
            remain = max(0.1, deadline - time.time())
            cl.wait_connected(remain)
        deadline = time.time() + subscribe_timeout
        for cl in self.clients:
            remain = max(0.1, deadline - time.time())
            cl.wait_subscribed(remain)

        connected = all(cl.connected.is_set() for cl in self.clients) if self.clients else False
        subscribed = all(cl.subscribe_ok.is_set() for cl in self.clients) if self.clients else False
        report = {
            "connected": connected,
            "subscribed": subscribed,
            "hosts": {cl.label: cl.host_used for cl in self.clients},
            "socket_ids": {cl.label: cl.socket_id for cl in self.clients},
            "channels_requested": channels,
            "channels_subscribed": sorted({c for cl in self.clients for c in cl.subscribed}),
            "errors": {cl.label: cl.last_error for cl in self.clients if cl.last_error},
            "client_count": len(self.clients),
        }
        log(f"connection report: {report}")
        if self.trackers and not self.verify:
            threading.Thread(target=self._poll_loop, name="account-poller", daemon=True).start()
            for tr in self.trackers.values():
                try:
                    tr.refresh_sold()
                except Exception:
                    log(traceback.format_exc())
        return report

    def loop_until(self) -> None:
        while not self._stop.is_set():
            if self.until and now_il() >= self.until:
                log(f"until reached ({self.until.isoformat()}); flushing and exiting")
                break
            if self.trackers and all(t.ended for t in self.trackers.values()):
                log("all watched auctions ended; exiting")
                break
            self._stop.wait(5)

    def shutdown(self) -> None:
        log("shutdown: finalize open lots, refresh sold if any bids seen")
        self._stop.set()
        if not self.verify:
            for t in self.trackers.values():
                try:
                    if not t.ended:
                        if t.current_lot_id or any(not (i.get("finalized")) and i.get("count") for i in t.lots.values()):
                            t.finish_auction(reason="shutdown")
                        else:
                            t.save_state()
                except Exception:
                    log(traceback.format_exc())
        for cl in self.clients:
            cl.shutdown()


def parse_auctions(spec: str) -> list[tuple[str, int]]:
    out = []
    for part in spec.split(","):
        part = part.strip()
        if not part:
            continue
        if ":" not in part:
            raise SystemExit(f"auction spec must be house_code:intKey, got {part}")
        house, key = part.split(":", 1)
        out.append((house.strip(), int(key.strip())))
    return out


def parse_until(text: str | None):
    if not text:
        return None
    today = now_il().date()
    hh, mm = text.split(":")
    return datetime(today.year, today.month, today.day, int(hh), int(mm), tzinfo=IL)


def write_pid(path: Path | None = None) -> Path:
    path = path or (DIR / "capture.pid")
    path.write_text(str(os.getpid()), encoding="utf-8")
    return path


EXIT_CLEAN = 0
EXIT_RETRY = 75  # unexpected exit; supervisor should restart
EXIT_USAGE = 2


def _forward_and_wait(proc: subprocess.Popen) -> int:
    def _fwd(signum, _frame):
        try:
            proc.send_signal(signum)
        except OSError:
            pass
    signal.signal(signal.SIGTERM, _fwd)
    signal.signal(signal.SIGINT, _fwd)
    return proc.wait()


def run_supervisor(argv: list[str]) -> int:
    """Parent loop: restart the capture worker if it dies unexpectedly."""
    DIR.mkdir(parents=True, exist_ok=True)
    write_pid(DIR / "capture.pid")
    log(f"supervisor start pid={os.getpid()} argv={argv}")
    child_arg = [sys.executable, "-u", str(Path(__file__).resolve()), "--no-supervise", *argv]
    while True:
        log("supervisor launching worker")
        proc = subprocess.Popen(child_arg, cwd=str(Path(__file__).resolve().parent.parent))
        try:
            (DIR / "capture.worker.pid").write_text(str(proc.pid), encoding="utf-8")
        except OSError:
            pass
        rc = _forward_and_wait(proc)
        log(f"supervisor worker pid={proc.pid} exited rc={rc}")
        if rc == EXIT_CLEAN:
            log("supervisor clean worker exit; stopping")
            return EXIT_CLEAN
        if rc in (130, 143, -2, -15):  # SIGINT / SIGTERM
            log("supervisor stopped by signal; not restarting")
            return EXIT_CLEAN
        log(f"supervisor restarting worker in 2s (rc={rc})")
        time.sleep(2)


def replay_raw(tracker: AuctionTracker, path: Path) -> int:
    """Rebuild counts from an existing raw jsonl so a restart does not lose mid-lot bids."""
    if not path.exists():
        return 0
    n = 0
    with path.open(encoding="utf-8") as f:
        for line in f:
            try:
                rec = json.loads(line)
            except json.JSONDecodeError:
                continue
            parsed = rec.get("parsed")
            if parsed and parsed.get("name") in {
                EVENT_NEW_BID, EVENT_UNCONFIRMED, EVENT_BID_STATUS, EVENT_PURCHASE, EVENT_STATE, EVENT_LEADING,
                EVENT_SOLD_NEXT, EVENT_MOVE_LOT, EVENT_PARTICIPANTS, EVENT_USER_INFO, EVENT_USER_LOGIN,
                EVENT_USER_PORTAL, EVENT_MESSAGE,
            }:
                tracker.handle(parsed)
                n += 1
    tracker.flush_auction_fields()
    log(f"[{tracker.int_key}] replayed {n} bid-related raw events "
        f"connected={len(tracker.connected_users)} unique_bidders={len(tracker.auction_bidder_ids)} "
        f"peak={tracker.approved_peak}")
    return n


def main() -> int:
    DIR.mkdir(parents=True, exist_ok=True)
    parser = argparse.ArgumentParser(description="Bidspirit public Pusher + poll live capture")
    parser.add_argument("--auctions", default="", help="comma-separated house_code:intKey")
    parser.add_argument("--until", default="", help="local Asia/Jerusalem HH:MM to exit")
    parser.add_argument("--verify", action="store_true")
    parser.add_argument("--verify-seconds", type=int, default=25)
    parser.add_argument("--discover-live", action="store_true", default=False)
    parser.add_argument("--replay-raw", action="store_true", default=True)
    parser.add_argument("--no-supervise", action="store_true",
                        help="run as a single worker (the supervisor uses this)")
    parser.add_argument("--channels", default="",
                        help="extra Pusher channels, comma-separated (e.g. BidSpirit_ishtar)")
    args = parser.parse_args()

    raw_argv = sys.argv[1:]
    if hs.is_blocked():
        log("source blocked today (flag present); live capture not started")
        return EXIT_CLEAN
    if not args.no_supervise and not args.verify and os.environ.get("CAPTURE_SUPERVISED") != "1":
        return run_supervisor(raw_argv)

    signal.signal(signal.SIGTERM, lambda *a: (_ for _ in ()).throw(SystemExit(0)))
    signal.signal(signal.SIGINT, lambda *a: (_ for _ in ()).throw(SystemExit(0)))

    write_pid(DIR / ("capture.worker.pid" if args.no_supervise else "capture.pid"))
    log(f"live_capture start pid={os.getpid()} supervised={args.no_supervise}")
    key = get_pusher_key()
    log(f"pusher key={key} hosts={PUSHER_HOSTS}")

    live = []
    if args.discover_live:
        try:
            live = discover_running()
        except Exception:
            log(traceback.format_exc())

    auctions = parse_auctions(args.auctions) if args.auctions else []
    also = []
    if args.channels:
        also.extend(c.strip() for c in args.channels.split(",") if c.strip())
    if args.discover_live or args.verify:
        for rec in live:
            if rec.get("house_code"):
                also.append(f"BidSpirit_{rec['house_code']}")

    app = CaptureApp(auctions, parse_until(args.until) if args.until else None, also,
                     verify=bool(args.verify))
    if args.replay_raw:
        for tr in app.trackers.values():
            try:
                with tr.lock:
                    # Reset live tracking then replay so counts are exact.
                    tr.lots = {}
                    tr.current_lot_id = None
                    tr.seen_event_ids = set()
                    tr.seen_bid_ids = {}
                    tr.ended = False
                    tr.auction_bidder_ids = set()
                    tr.connected_users = set()
                    tr.user_first_seen = {}
                    tr.approved_peak = 0
                    tr.approved_last = 0
                    replay_raw(tr, tr.raw_path())
            except Exception:
                log(traceback.format_exc())
    if not app.channels():
        log("no channels to subscribe")
        return EXIT_USAGE

    report = app.run(key)
    if report["connected"] and not report["subscribed"]:
        for cl in app.clients:
            cl.wait_subscribed(10)
        report["subscribed"] = all(cl.subscribe_ok.is_set() for cl in app.clients)
        report["channels_subscribed"] = sorted({c for cl in app.clients for c in cl.subscribed})
        report["hosts"] = {cl.label: cl.host_used for cl in app.clients}

    if args.verify:
        log(f"verify: waiting {args.verify_seconds}s for events")
        time.sleep(max(1, args.verify_seconds))
        report["events_total"] = app.event_count
        report["bidspirit_events"] = app.bidspirit_event_count
        report["live_auctions_discovered"] = live
        report["verified_at"] = iso_now()
        report["pid"] = os.getpid()
        path = DIR / "verify.json"
        path.write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
        log(f"verify report written to {path}")
        app.shutdown()
        return 0 if report["connected"] and report["subscribed"] else 1

    if not report["connected"] or not report["subscribed"]:
        log("WARN: starting loop without confirmed subscription; will keep reconnecting and polling")

    rc = EXIT_CLEAN
    try:
        app.loop_until()
    except SystemExit:
        log("signal received")
        rc = EXIT_CLEAN
    except Exception:
        log(traceback.format_exc())
        rc = EXIT_RETRY
    finally:
        try:
            app.shutdown()
        except Exception:
            log(traceback.format_exc())
            rc = EXIT_RETRY if rc == EXIT_CLEAN else rc
        log(f"live_capture exit rc={rc}")
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
