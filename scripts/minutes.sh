#!/usr/bin/env bash
# Log minutes used by this run; incident at 80% of monthly included minutes; mark exhaustion.
set -u
DATA="$GITHUB_WORKSPACE/datarepo"; CODE="$GITHUB_WORKSPACE/code"
mkdir -p "$DATA/logs" "$DATA/state" "$DATA/incidents"
START=$(cat "$RUNNER_TEMP/job_start_epoch" 2>/dev/null || date +%s)
export HAMMER_INBOX_DIR="$DATA/incidents" HAMMER_LOCKS_DIR="$DATA/state" HAMMER_REQUEST_LOG="$DATA/logs/requests.jsonl"
python3 - "$START" <<'PY'
import json, math, os, sys, time, subprocess
from pathlib import Path
sys.path.insert(0, os.path.join(os.environ["GITHUB_WORKSPACE"], "code"))
import hammer_source as hs
data = Path(os.environ["GITHUB_WORKSPACE"]) / "datarepo"
start = int(sys.argv[1]); mins = max(1, math.ceil((time.time() - start) / 60))
billable = None
try:
    out = subprocess.run(["gh", "api", f"repos/{os.environ['GITHUB_REPOSITORY']}/actions/runs/{os.environ['GITHUB_RUN_ID']}/timing"],
                         capture_output=True, text=True, timeout=30).stdout
    billable = json.loads(out).get("billable")
except Exception:
    pass
month = hs.now_il().strftime("%Y-%m")
mode = os.environ.get("REPO_MODE", "PRIVATE").upper()
rec = {"ts": hs.iso_now(), "month": month, "repo_mode": mode, "run_id": os.environ.get("GITHUB_RUN_ID"),
       "workflow": os.environ.get("GITHUB_WORKFLOW"), "minutes": mins, "billable": billable}
log = data / "logs" / "minutes.jsonl"
with log.open("a") as f:
    f.write(json.dumps(rec) + "\n")
used = sum(json.loads(l)["minutes"] for l in log.open() if json.loads(l).get("month") == month)
if mode == "PUBLIC":
    print(f"minutes this run={mins} month_total={used}; budget rule not applicable (REPO_MODE=PUBLIC, Actions free on public repos)")
    sys.exit(0)
included = int(os.environ.get("HAMMER_INCLUDED_MIN", "2000"))
print(f"minutes this run={mins} month_total={used} included={included}")
if used >= 0.8 * included:
    hs.write_incident("minute_budget_80pct", {"month": month, "used": used, "included": included,
                      "pct": round(100 * used / included, 1)}, key=month)
if used >= included:
    (data / "state" / f"budget_exhausted_{month}.json").write_text(json.dumps({"month": month, "used": used,
                      "included": included, "ts": hs.iso_now(), "action": "box switches to local fallback"}))
PY
bash "$CODE/scripts/commit_data.sh" || true
