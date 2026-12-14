#!/usr/bin/env python3
"""live_raw/<key>_raw.jsonl + <key>_state.json -> live_public/ with NO bidder names or ids.
Events keep: ts, event name, eventTime, lot id, price/amount, status. State keeps per-lot counts only."""
import json
import re
import sys
from pathlib import Path

src, dst = Path(sys.argv[1]), Path(sys.argv[2])
dst.mkdir(parents=True, exist_ok=True)
DROP = re.compile(r"user|bidder|name|phone|email|nick|avatar|socket|paddle", re.I)
KEEP_EV = ("Auction.", "Catalog.")


def clean(o):
    if isinstance(o, dict):
        return {k: clean(v) for k, v in o.items() if not DROP.search(k)}
    if isinstance(o, list):
        return [clean(x) for x in o]
    return o


for raw in sorted(src.glob("*_raw.jsonl")):
    key = raw.name.split("_")[0]
    out = dst / f"{key}_events.jsonl"
    done = sum(1 for _ in out.open()) if out.exists() else 0
    n = 0
    with raw.open(encoding="utf-8") as f, out.open("a", encoding="utf-8") as g:
        for line in f:
            if not line.endswith("\n"):
                break
            try:
                rec = json.loads(line)
            except Exception:
                continue
            p = rec.get("parsed") or {}
            if not str(p.get("name", "")).startswith(KEEP_EV):
                continue
            n += 1
            if n <= done:
                continue
            arg = p.get("arg")
            if isinstance(arg, str):
                try:
                    arg = json.loads(arg)
                except Exception:
                    pass
            g.write(json.dumps({"ts": rec.get("ts"), "event": p.get("name"), "eventTime": p.get("eventTime"),
                                "arg": clean(arg) if isinstance(arg, (dict, list)) else (arg if isinstance(arg, (int, float)) else None)},
                               ensure_ascii=False) + "\n")
for stp in sorted(src.glob("*_state.json")):
    try:
        s = json.loads(stp.read_text(encoding="utf-8"))
    except Exception:
        continue
    lots = {lid: {"bids_count": i.get("count"), "bidders_count": len(i.get("bidder_ids") or []),
                  "last_amount": i.get("last_amount"), "purchase_price": i.get("purchase_price"),
                  "finalized": i.get("finalized"), "updated_at": i.get("updated_at")}
            for lid, i in (s.get("lots") or {}).items()}
    (dst / f"{s.get('int_key')}_counts.json").write_text(json.dumps(
        {"int_key": s.get("int_key"), "house_code": s.get("house_code"), "state": s.get("state"),
         "ended": s.get("ended"), "auction_unique_bidders": len(s.get("auction_bidder_ids") or []),
         "approved_peak": s.get("approved_peak"), "saved_at": s.get("saved_at"), "lots": lots},
        ensure_ascii=False, indent=1), encoding="utf-8")
