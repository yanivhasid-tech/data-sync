#!/usr/bin/env python3
"""Guarded access to the Bidspirit public JSON endpoints (Hammer / פטיש).

Every request to the source goes through get_json():
  * logs one JSON line per request (ts, url, status, collector) to the request log
    (default <locks dir>/requests.jsonl; override HAMMER_REQUEST_LOG);
  * refuses to send ANY request when today's source-block flag exists;
  * on HTTP 429 / 403 or a CAPTCHA/challenge page: writes the block flag for the
    rest of the day, writes ONE deduplicated incident for the day, and raises
    SourceBlocked. There is no retry, no fallback, no other network.
No login, no cookies, no bypass.
"""
from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.request
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

IL = ZoneInfo("Asia/Jerusalem")
SOURCE = "bidspirit"
BASE = os.environ.get("HAMMER_SOURCE_BASE", "https://cars.bidspirit.com/services")
UA = "Mozilla/5.0 (compatible; HammerCapture/1.0; public-catalog-recorder)"
HAMMER = Path(os.environ.get("HAMMER_HOME") or Path(__file__).resolve().parent)
try:                      # box-only module (not part of the public repo) that points at the box's shared dirs
    import hammer_paths as _bp  # type: ignore
except ImportError:
    _bp = None
LOCKS = Path(os.environ.get("HAMMER_LOCKS_DIR") or (_bp.LOCKS if _bp else HAMMER / "state"))
REQUEST_LOG = Path(os.environ.get("HAMMER_REQUEST_LOG", str(LOCKS / "requests.jsonl")))
INBOX = Path(os.environ.get("HAMMER_INBOX_DIR") or (_bp.INBOX if _bp else HAMMER / "incidents"))
BLOCK_STATUSES = {403, 429}
CAPTCHA_MARKERS = ("captcha", "cf-chl", "challenge-platform", "attention required", "are you a robot",
                   "verify you are human", "access denied")


class SourceBlocked(RuntimeError):
    pass


def now_il() -> datetime:
    return datetime.now(IL)


def iso_now() -> str:
    return now_il().strftime("%Y-%m-%dT%H:%M:%S%z")


def today() -> str:
    return now_il().strftime("%Y-%m-%d")


def block_flag_path(day: str | None = None) -> Path:
    return LOCKS / f"{SOURCE}_blocked_{day or today()}.json"


def is_blocked(day: str | None = None) -> dict | None:
    p = block_flag_path(day)
    if p.exists():
        try:
            return json.loads(p.read_text(encoding="utf-8"))
        except Exception:
            return {"flag": str(p)}
    return None


def _append_jsonl(path: Path, rec: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")
        f.flush()
        os.fsync(f.fileno())


def log_request(url: str, status, collector: str, note: str | None = None) -> None:
    rec = {"ts": iso_now(), "url": url, "status": status, "collector": collector}
    if note:
        rec["note"] = note
    _append_jsonl(REQUEST_LOG, rec)


def _atomic_write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + f".tmp{os.getpid()}")
    with tmp.open("w", encoding="utf-8") as f:
        f.write(text)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def write_incident(kind: str, details: dict, day: str | None = None, key: str | None = None) -> Path:
    """One deduplicated incident file per day: INBOX/hammer_<day>.json.
    Entries are deduplicated on (kind, key). Never deletes earlier entries."""
    day = day or today()
    path = INBOX / f"hammer_{day}.json"
    doc = {"bot": "hammer", "to": "shamai", "date": day, "incidents": []}
    if path.exists():
        try:
            doc = json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            doc.setdefault("unparsed_previous", path.read_text(encoding="utf-8", errors="replace"))
    dedup = f"{kind}:{key or ''}"
    for inc in doc.get("incidents", []):
        if inc.get("dedup") == dedup:
            inc["last_seen"] = iso_now()
            inc["occurrences"] = int(inc.get("occurrences", 1)) + 1
            _atomic_write(path, json.dumps(doc, ensure_ascii=False, indent=2))
            return path
    doc.setdefault("incidents", []).append({
        "dedup": dedup, "kind": kind, "first_seen": iso_now(), "last_seen": iso_now(),
        "occurrences": 1, "details": details,
    })
    doc["updated_at"] = iso_now()
    _atomic_write(path, json.dumps(doc, ensure_ascii=False, indent=2))
    return path


def set_block(reason: str, url: str, status, collector: str) -> None:
    p = block_flag_path()
    if not p.exists():
        _atomic_write(p, json.dumps({"source": SOURCE, "date": today(), "since": iso_now(),
                                     "reason": reason, "status": status, "url": url,
                                     "collector": collector,
                                     "rule": "all collectors for this source stop for the rest of the day; "
                                             "no retry, no fallback, no other network"},
                                    ensure_ascii=False, indent=2))
    write_incident("source_block", {"source": SOURCE, "reason": reason, "status": status, "url": url,
                                    "collector": collector,
                                    "action": "all collectors stopped for the day; no fallback"},
                   key=SOURCE)


def _looks_like_captcha(body: bytes, ctype: str | None) -> bool:
    if ctype and "json" in ctype.lower():
        return False
    head = body[:20000].decode("utf-8", errors="ignore").lower()
    return any(m in head for m in CAPTCHA_MARKERS)


def get_json(url: str, collector: str, timeout: int = 25):
    """Return (data, status). Raises SourceBlocked if blocked (now or earlier today)."""
    if is_blocked():
        # Not sent; recorded so the zero-request rule is auditable.
        raise SourceBlocked(f"source blocked for {today()}; request not sent: {url}")
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
    status = None
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            status = resp.status
            body = resp.read()
            ctype = resp.headers.get("Content-Type")
    except urllib.error.HTTPError as e:
        status = e.code
        try:
            body = e.read()
        except Exception:
            body = b""
        ctype = e.headers.get("Content-Type") if e.headers else None
    except Exception as e:
        log_request(url, None, collector, note=f"network error: {type(e).__name__}")
        return None, None
    log_request(url, status, collector)
    if status in BLOCK_STATUSES:
        set_block(f"HTTP {status}", url, status, collector)
        raise SourceBlocked(f"HTTP {status} from source")
    if _looks_like_captcha(body, ctype):
        set_block("captcha/challenge page", url, status, collector)
        raise SourceBlocked("captcha/challenge page from source")
    if not body:
        return None, status
    try:
        return json.loads(body.decode("utf-8")), status
    except Exception:
        return None, status


def polite_sleep(sec: float = 1.0) -> None:
    time.sleep(sec)
