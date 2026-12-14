#!/usr/bin/env bash
# Runs inside GitHub Actions. Never echoes secrets. Exits without any source request if today's
# source-block flag is on the data branch.
set -u
CODE="$GITHUB_WORKSPACE/code"; DATA="$GITHUB_WORKSPACE/datarepo"
export HAMMER_HOME="$CODE" HAMMER_DATA="$RUNNER_TEMP/hammerdata" HAMMER_LIVE_DIR="$DATA/live_raw"
export HAMMER_LOCKS_DIR="$DATA/state" HAMMER_REQUEST_LOG="$DATA/logs/requests.jsonl" HAMMER_INBOX_DIR="$DATA/incidents"
export HAMMER_POLL_DIR="$DATA/polls" HAMMER_COMMIT_CMD="bash $CODE/scripts/commit_data.sh"
mkdir -p "$HAMMER_DATA" "$HAMMER_LIVE_DIR" "$DATA/state" "$DATA/logs" "$DATA/incidents" "$DATA/polls"
date +%s > "$RUNNER_TEMP/job_start_epoch"
TODAY=$(date +%Y-%m-%d)
if [ -f "$DATA/state/bidspirit_blocked_$TODAY.json" ]; then
  echo "source blocked today; no capture (no fallback)"; exit 0
fi
START=$(date +%s)
LIMIT="${LIMIT_MIN:-340}"; case "$LIMIT" in (""|*[!0-9]*) LIMIT=340;; esac; [ "$LIMIT" -gt 340 ] && LIMIT=340
DEADLINE=$((START + LIMIT*60))
UNTIL_EPOCH=$(date -d "$UNTIL" +%s)
RUN_UNTIL=$UNTIL_EPOCH; NEED_HOP=0
if [ "$UNTIL_EPOCH" -gt "$DEADLINE" ]; then RUN_UNTIL=$((DEADLINE - 120)); NEED_HOP=1; fi
# TEST input simulate_near_timeout (default false): force the near-timeout path as if ~334 of 340 minutes were used.
# First hop only (hop limit 1): re-dispatch exactly once; the next run gets simulate_near_timeout=false.
if [ "${SIMULATE_NEAR_TIMEOUT:-false}" = "true" ] && [ "${HOP:-0}" = "0" ]; then
  RUN_UNTIL=$((START + 240)); NEED_HOP=1
  echo "TEST: simulate_near_timeout - near-timeout path forced (one re-dispatch, flag passed on as false)"
fi
RUN_UNTIL_ISO=$(date -d "@$RUN_UNTIL" --iso-8601=seconds)
echo "{\"ts\":\"$(date --iso-8601=seconds)\",\"run_id\":\"$GITHUB_RUN_ID\",\"hop\":\"$HOP\",\"auctions\":\"$AUCTIONS\",\"until\":\"$UNTIL\",\"run_until\":\"$RUN_UNTIL_ISO\",\"need_hop\":$NEED_HOP}" >> "$DATA/logs/runs.jsonl"
# Self re-dispatch ~5 min before this run stops (concurrency group "capture" queues the new run).
if [ "$NEED_HOP" = 1 ]; then
  ( S=$((RUN_UNTIL - START - 300)); [ "$S" -lt 0 ] && S=0; sleep $S && \
    gh workflow run capture.yml --repo "$GITHUB_REPOSITORY" --ref main -f auctions="$AUCTIONS" -f until="$UNTIL" -f hop=$((HOP+1)) -f limit_minutes="$LIMIT" -f simulate_near_timeout=false && \
    echo "{\"ts\":\"$(date --iso-8601=seconds)\",\"run_id\":\"$GITHUB_RUN_ID\",\"redispatch\":\"ok\",\"hop\":$((HOP+1))}" >> "$DATA/logs/runs.jsonl" ) &
fi
HHMM=$(date -d "@$RUN_UNTIL" +%H:%M)
( cd "$CODE" && CAPTURE_SUPERVISED=1 timeout $((RUN_UNTIL - START)) python -u live_capture.py --no-supervise --auctions "$AUCTIONS" --until "$HHMM" >> "$DATA/logs/live_capture_$TODAY.log" 2>&1 ) &
LIVE_PID=$!
python -u "$CODE/backup_poller.py" --auctions "$AUCTIONS" --until "$RUN_UNTIL_ISO" --run-id "$GITHUB_RUN_ID"
wait $LIVE_PID || true
bash "$CODE/scripts/commit_data.sh"
wait || true
exit 0
