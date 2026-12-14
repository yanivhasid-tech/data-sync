#!/usr/bin/env python3
"""Hourly scheduled fallback (GitHub side). No source requests are made here.
1. Guard: list workflows; any capture/fallback workflow in state disabled_inactivity is re-enabled and
   recorded. A heartbeat line is committed to branch "data" every run (the box alarms if it is missing).
2. If today's source-block flag exists -> do nothing (a source block is never worked around).
3. If an eligible auction in schedule.json starts within 60 min (or is in progress) and no capture run
   is queued/in progress -> dispatch capture.yml with the schedule's auctions/until."""
import json
import os
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

IL = ZoneInfo("Asia/Jerusalem")
REPO = os.environ["REPO"]
DATA = Path(os.environ["GITHUB_WORKSPACE"]) / "datarepo"
now = datetime.now(IL)
hb = {"ts": now.isoformat(), "event": os.environ.get("EVENT"), "run_id": os.environ.get("GITHUB_RUN_ID"), "actions": []}


def gh(*args):
    r = subprocess.run(["gh", *args], capture_output=True, text=True, timeout=60)
    return r.returncode, r.stdout


rc, out = gh("api", f"repos/{REPO}/actions/workflows")
for wf in (json.loads(out).get("workflows", []) if rc == 0 else []):
    if wf.get("state") == "disabled_inactivity":
        rc2, _ = gh("api", "-X", "PUT", f"repos/{REPO}/actions/workflows/{wf['id']}/enable")
        hb["actions"].append({"reenabled": wf.get("path"), "rc": rc2})
    hb.setdefault("workflow_states", {})[wf.get("path")] = wf.get("state")

blocked = (DATA / "state" / f"bidspirit_blocked_{now:%Y-%m-%d}.json").exists()
sched_p = DATA / "schedule.json"
sched = json.loads(sched_p.read_text()) if sched_p.exists() else {}
disp = sched.get("dispatch") or {}
if blocked:
    hb["decision"] = "source blocked today; no dispatch"
elif sched.get("date") != f"{now:%Y-%m-%d}" or not disp.get("auctions"):
    hb["decision"] = f"no schedule for today (schedule date={sched.get('date')})"
else:
    first = datetime.fromisoformat(disp["first_start"])
    until = datetime.fromisoformat(disp["until"])
    if not (first - timedelta(minutes=60) <= now <= until):
        hb["decision"] = "no auction within 60 min"
    else:
        active = []
        for st in ("in_progress", "queued", "waiting", "pending"):
            rc, out = gh("run", "list", "--repo", REPO, "--workflow", "capture.yml", "--status", st, "--json", "databaseId")
            active += json.loads(out or "[]") if rc == 0 else []
        if active:
            hb["decision"] = f"capture already active ({len(active)})"
        else:
            rc, _ = gh("workflow", "run", "capture.yml", "--repo", REPO, "--ref", "main",
                       "-f", f"auctions={disp['auctions']}", "-f", f"until={disp['until']}", "-f", "hop=0")
            hb["decision"] = f"dispatched capture rc={rc} (scheduled fallback)"
(DATA / "logs").mkdir(parents=True, exist_ok=True)
with (DATA / "logs" / "fallback_heartbeat.jsonl").open("a") as f:
    f.write(json.dumps(hb, ensure_ascii=False) + "\n")
print(json.dumps(hb, ensure_ascii=False))
subprocess.run(["bash", str(Path(os.environ["GITHUB_WORKSPACE"]) / "code" / "scripts" / "commit_data.sh")])
