#!/usr/bin/env python3
"""Generalized, checkpointed Bidspirit account poller (Hammer / פטיש).

Polls account/getAccountActionsForAuction?withLeadingBids=true (+ getAuctionPageData for state)
for several auctions every 30-60 s while RUNNING and for 60 min after ENDED.

Durability: after EVERY poll batch it (1) appends one sanitized JSON line per auction to
polls/<house>_<key>_poll.jsonl with fsync, (2) atomically writes polls/checkpoint.json with the
byte offset of the last complete line per auction + run state, (3) optionally runs --commit-cmd
(GitHub: commit+push to branch "data"). A restarted run resumes from checkpoint.json: it never
truncates, it rebuilds every earlier price from the jsonl, and continues polling.

Bidder names/ids are stripped before anything is written. 0 is never a price.
On 429/403/CAPTCHA: hammer_source raises SourceBlocked -> checkpoint saved, exit 3, no retry.
"""
from __future__ import annotations

import argparse
import json
import os
import random
import subprocess
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import hammer_source as hs  # noqa: E402
from hammer_store import classify_purchase, iter_jsonl, pos_price  # noqa: E402

ENDED_STATES = {"ENDED", "POST_SALE", "CLOSED", "CANCELLED", "CANCELED", "POST_AUCTION", "ARCHIVED"}
ENDED_GRACE_SEC = int(os.environ.get("HAMMER_ENDED_GRACE_SEC", 3600))
GAP_SEC = 120
KEEP_BID_KEYS = ("lotIdInApp", "lotId", "price", "amount", "currency", "sold", "buyout", "underReserved",
                 "time", "lastUpdate", "auctionIdInApp", "auctionDayIdInApp")
EXIT_OK, EXIT_BLOCKED, EXIT_USAGE = 0, 3, 2


def sanitize_bid(b: dict) -> dict:
    """Keep only public lot/price/time fields; drops userId, userIdInApp, isSelf, names, anything nested."""
    out = {k: b.get(k) for k in KEEP_BID_KEYS if k in b}
    for k in ("price", "amount"):                      # 0 is never a price: keep it as missing + a flag, nothing is lost
        v = out.get(k)
        if v is not None and not isinstance(v, bool):
            try:
                is_zero = float(str(v).replace(",", "").strip()) == 0.0
            except (TypeError, ValueError):
                is_zero = False
            if is_zero:
                out[k] = None
                out["raw_price_zero"] = True
    return out


def parse_until(text: str) -> datetime | None:
    if not text:
        return None
    if len(text) <= 5 and ":" in text:
        n = hs.now_il()
        hh, mm = text.split(":")
        return n.replace(hour=int(hh), minute=int(mm), second=0, microsecond=0)
    dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
    return dt if dt.tzinfo else dt.replace(tzinfo=hs.IL)


def parse_auctions(spec: str) -> list[tuple[str, int]]:
    out = []
    for part in (spec or "").split(","):
        part = part.strip()
        if part:
            h, k = part.split(":", 1)
            out.append((h.strip(), int(k)))
    return out


class Poller:
    def __init__(self, auctions, out_dir: Path, until, interval: float, commit_cmd: str | None,
                 run_id: str, max_polls: int | None = None):
        self.auctions = auctions
        self.out = out_dir
        self.out.mkdir(parents=True, exist_ok=True)
        self.until = until
        self.interval = max(30.0, min(60.0, interval)) if not os.environ.get("HAMMER_TEST_FAST") else interval
        self.commit_cmd = commit_cmd
        self.run_id = run_id
        self.max_polls = max_polls
        self.ckpt_path = self.out / "checkpoint.json"
        self.log_path = self.out / "poller.log"
        self.ck = {"run_id": run_id, "auctions": {}, "gaps": [], "resumes": []}
        self.prices: dict[str, dict] = {}

    def log(self, msg: str) -> None:
        line = f"{hs.iso_now()} [{self.run_id}] {msg}"
        with self.log_path.open("a", encoding="utf-8") as f:
            f.write(line + "\n")
        print(line, flush=True)

    def jsonl(self, house: str, key: int) -> Path:
        return self.out / f"{house}_{key}_poll.jsonl"

    # ---------- checkpoint ----------
    def load_checkpoint(self) -> None:
        if self.ckpt_path.exists():
            prev = json.loads(self.ckpt_path.read_text(encoding="utf-8"))
            self.ck["auctions"] = prev.get("auctions", {})
            self.ck["gaps"] = prev.get("gaps", [])
            self.ck["resumes"] = prev.get("resumes", []) + [{"ts": hs.iso_now(), "run_id": self.run_id,
                                                             "prev_run_id": prev.get("run_id"),
                                                             "prev_saved_at": prev.get("saved_at")}]
            self.log(f"resume from checkpoint saved_at={prev.get('saved_at')} prev_run={prev.get('run_id')}")
        for house, key in self.auctions:
            a = self.ck["auctions"].setdefault(str(key), {"house": house, "offset": 0, "polls": 0,
                                                          "seen_running": False, "ended_since": None,
                                                          "last_state": "", "last_running_ts": None,
                                                          "done": False})
            p = self.jsonl(house, key)
            if p.exists():
                size = p.stat().st_size
                if size > a["offset"]:
                    self.log(f"{key}: {size - a['offset']} bytes after checkpoint offset (written after last durable save); kept, re-read")
                with p.open("rb") as f:
                    if size:
                        f.seek(size - 1)
                        if f.read(1) != b"\n":
                            with p.open("a", encoding="utf-8") as g:   # terminate a partial line; never truncate
                                g.write("\n")
            self.prices[str(key)] = self.rebuild_prices(house, key)
            self.log(f"{key}: recovered {len(self.prices[str(key)])} lot outcomes from jsonl")

    def rebuild_prices(self, house: str, key: int) -> dict:
        res = {}
        p = self.jsonl(house, key)
        if not p.exists():
            return res
        for _, rec in iter_jsonl(p):
            for b in rec.get("purchases") or []:
                if isinstance(b, dict) and b.get("lotIdInApp") is not None:
                    cls, price = classify_purchase(b)
                    res[str(b["lotIdInApp"])] = [cls, price]
        return res

    def save_checkpoint(self) -> None:
        for house, key in self.auctions:
            p = self.jsonl(house, key)
            self.ck["auctions"][str(key)]["offset"] = p.stat().st_size if p.exists() else 0
        self.ck["run_id"] = self.run_id
        self.ck["saved_at"] = hs.iso_now()
        self.ck["prices"] = self.prices
        tmp = self.ckpt_path.with_suffix(".tmp")
        with tmp.open("w", encoding="utf-8") as f:
            json.dump(self.ck, f, ensure_ascii=False, indent=1)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.ckpt_path)
        if self.commit_cmd:
            r = subprocess.run(self.commit_cmd, shell=True, capture_output=True, text=True)
            if r.returncode != 0:
                self.log(f"commit-cmd failed rc={r.returncode}: {r.stderr.strip()[-300:]}")

    # ---------- polling ----------
    def poll_one(self, house: str, key: int) -> None:
        a = self.ck["auctions"][str(key)]
        url = f"{hs.BASE}/account/getAccountActionsForAuction?auctionKey={key}&withLeadingBids=true"
        page_url = f"{hs.BASE}/portal/getAuctionPageData?intKey={key}&withHouseData=true&lang=he"
        ts = hs.iso_now()
        data, status = hs.get_json(url, "backup_poller")
        page, page_status = hs.get_json(page_url, "backup_poller")
        auction = ((page or {}).get("auction") or {}) if isinstance(page, dict) else {}
        state = str(auction.get("state") or "").upper()
        if auction.get("startTimeMillis"):
            a["start_ms"] = auction.get("startTimeMillis")
        pub = ((data or {}).get("publicInfo") or {}) if isinstance(data, dict) else {}
        purchases = [sanitize_bid(b) for b in (pub.get("purchases") or []) if isinstance(b, dict)]
        leading = [sanitize_bid(b) for b in (pub.get("leadingBids") or []) if isinstance(b, dict)]
        running = bool(pub.get("isAuctionRunning"))
        inj = os.environ.get("HAMMER_TEST_INJECT", "")      # TEST ONLY, default off: "lot:price" appended once after a durable save
        # Guard: inject ONLY when INJECT_TEST_PRICE=true AND HAMMER_DATA_BRANCH=test-data AND the checkout really is on test-data.
        # Otherwise the injection is refused loudly and nothing is injected. (test-data is never ingested by the box.)
        if inj:
            why = []
            if os.environ.get("INJECT_TEST_PRICE", "false") != "true":
                why.append("INJECT_TEST_PRICE is not true")
            if os.environ.get("HAMMER_DATA_BRANCH", "") != "test-data":
                why.append(f"HAMMER_DATA_BRANCH={os.environ.get('HAMMER_DATA_BRANCH', '')!r} is not 'test-data'")
            try:
                br = subprocess.run(["git", "-C", str(self.out), "symbolic-ref", "--short", "-q", "HEAD"],
                                    capture_output=True, text=True, timeout=10).stdout.strip()
            except Exception:
                br = ""
            if br != "test-data":
                why.append(f"checkout branch {br!r} is not 'test-data'")
            if why:
                if not getattr(self, "_inject_refused_logged", False):
                    self.log("TEST injection REFUSED: " + "; ".join(why))
                    self._inject_refused_logged = True
                inj = ""
        if inj and ":" in inj and not a.get("test_injected") and a["polls"] >= 2:
            lot_s, price_s = inj.split(":", 1)
            purchases.append({"lotIdInApp": int(lot_s), "price": float(price_s), "sold": True, "test_injected": True})
            a["test_injected"] = True
            self.log(f"{key}: TEST injection of lot {lot_s} price {price_s} (not a real lot)")
        rec = {"ts": ts, "int_key": key, "house": house, "http": status, "page_http": page_status,
               "page_state": state, "running": running, "purchases": purchases, "leading": leading,
               "purchases_n": len(purchases),
               "purchases_priced_n": sum(1 for b in purchases if pos_price(b.get("price")) is not None)}
        p = self.jsonl(house, key)
        with p.open("a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False, default=str) + "\n")
            f.flush()
            os.fsync(f.fileno())
        for b in purchases:
            if b.get("lotIdInApp") is not None:
                self.prices[str(key)][str(b["lotIdInApp"])] = list(classify_purchase(b))
        a["polls"] += 1
        a["last_state"] = state
        a["last_running"] = running
        a["last_poll_epoch"] = time.time()
        now = time.time()
        if running:
            if a.get("last_running_ts") and now - a["last_running_ts"] > GAP_SEC:
                gap = {"int_key": key, "from": a.get("last_running_iso"), "to": ts,
                       "sec": round(now - a["last_running_ts"])}
                self.ck["gaps"].append(gap)
                self.log(f"in-auction gap >2 min: {gap}")
            a["seen_running"], a["ended_since"] = True, None
            a["last_running_ts"], a["last_running_iso"] = now, ts
        elif state in ENDED_STATES or (a["seen_running"] and not running and purchases):
            if a["ended_since"] is None:
                a["ended_since"] = now
                self.log(f"{key}: ended state={state}; polling {ENDED_GRACE_SEC}s more")
            elif now - a["ended_since"] >= ENDED_GRACE_SEC:
                a["done"] = True
                self.log(f"{key}: grace elapsed; done")
        if a["polls"] <= 2 or running or a["polls"] % 10 == 0 or status != 200:
            self.log(f"{key} poll#{a['polls']} http={status} state={state or '-'} running={running} "
                     f"purchases={len(purchases)} priced={rec['purchases_priced_n']} leading={len(leading)}")

    def write_signal(self) -> None:
        """Shared state signal for live_capture (polls/state_signal.json): last observed state/running per auction.
        live_capture uses it instead of sending its own HTTP state check, so idle auctions are not polled twice."""
        sig = {"saved_at": hs.iso_now(), "run_id": self.run_id, "auctions": {}}
        for k, a in self.ck["auctions"].items():
            sig["auctions"][k] = {"state": a.get("last_state", ""), "running": a.get("last_running"),
                                  "polls": a.get("polls", 0), "epoch": a.get("last_poll_epoch", 0), "start_ms": a.get("start_ms")}
        tmp = self.out / "state_signal.json.tmp"
        tmp.write_text(json.dumps(sig, ensure_ascii=False))
        os.replace(tmp, self.out / "state_signal.json")

    def next_sleep(self) -> float:
        """Cadence between poll batches:
        any auction RUNNING                      -> 30-60 s (unchanged)
        idle, within 10 min before a scheduled start or later but not yet RUNNING -> 30-35 s (denser, bounded)
        idle far before start, or all ENDED      -> 65-75 s (<= 2 requests/min in total)"""
        if os.environ.get("HAMMER_TEST_FAST"):
            return self.interval
        aucs = [self.ck["auctions"][str(k)] for _, k in self.auctions]
        if any(a.get("last_running") for a in aucs):
            return random.uniform(30, 60)
        now = time.time()
        dense = False
        for a in aucs:
            if a.get("ended_since") or str(a.get("last_state", "")).upper() in ENDED_STATES or a.get("seen_running"):
                continue
            st = a.get("start_ms")
            if st and now >= float(st) / 1000.0 - 600.0:
                dense = True
        return random.uniform(30, 35) if dense else random.uniform(65, 75)

    def run(self) -> int:
        if hs.is_blocked():
            self.log("source blocked today; not polling (no fallback)")
            return EXIT_BLOCKED
        self.load_checkpoint()
        batches = 0
        while True:
            if self.until and hs.now_il() >= self.until:
                self.log("until reached")
                break
            todo = [(h, k) for h, k in self.auctions if not self.ck["auctions"][str(k)]["done"]]
            if not todo:
                self.log("all auctions done")
                break
            try:
                for h, k in todo:
                    self.poll_one(h, k)
            except hs.SourceBlocked as e:
                self.log(f"SOURCE BLOCKED: {e}; saving checkpoint and stopping all polling for today")
                self.save_checkpoint()
                return EXIT_BLOCKED
            self.save_checkpoint()          # durable save after every poll batch
            self.write_signal()
            batches += 1
            if self.max_polls and batches >= self.max_polls:
                self.log(f"max-polls {self.max_polls} reached")
                break
            time.sleep(self.next_sleep())
        self.save_checkpoint()
        return EXIT_OK


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--auctions", required=True, help="house:intKey,house:intKey")
    ap.add_argument("--until", default="", help="ISO time or HH:MM (Asia/Jerusalem)")
    ap.add_argument("--out-dir", default=os.environ.get("HAMMER_POLL_DIR") or str(Path(__file__).resolve().parent / "data" / "polls"))
    ap.add_argument("--interval", type=float, default=40)
    ap.add_argument("--commit-cmd", default=os.environ.get("HAMMER_COMMIT_CMD") or None)
    ap.add_argument("--run-id", default=os.environ.get("GITHUB_RUN_ID") or f"local-{os.getpid()}")
    ap.add_argument("--max-polls", type=int, default=None)
    a = ap.parse_args()
    auctions = parse_auctions(a.auctions)
    if not auctions:
        return EXIT_USAGE
    return Poller(auctions, Path(a.out_dir), parse_until(a.until), a.interval, a.commit_cmd, a.run_id,
                  a.max_polls).run()


if __name__ == "__main__":
    sys.exit(main())
