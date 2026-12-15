#!/usr/bin/env bash
# Runs inside GitHub Actions. Never echoes secrets. Exits without any source request if today's
# source-block flag is on the data branch.
set -u
CODE="$GITHUB_WORKSPACE/code"; DATA="$GITHUB_WORKSPACE/datarepo"
export HAMMER_HOME="$CODE" HAMMER_DATA="$RUNNER_TEMP/hammerdata" HAMMER_LIVE_DIR="$DATA/live_raw"
export HAMMER_LOCKS_DIR="$DATA/state" HAMMER_REQUEST_LOG="$DATA/logs/requests.jsonl" HAMMER_INBOX_DIR="$DATA/incidents"
export HAMMER_POLL_DIR="$DATA/polls" HAMMER_COMMIT_CMD="bash $CODE/scripts/commit_data.sh"
# TEST injection mode: switch the data checkout to branch "test-data" BEFORE anything is written. "data" is never written in this mode.
if [ "${INJECT_TEST_PRICE:-false}" = "true" ]; then
  export INJECT_TEST_PRICE=true HAMMER_DATA_BRANCH=test-data
  cd "$DATA" || exit 1
  if git ls-remote --exit-code --heads origin test-data >/dev/null 2>&1; then
    git fetch -q origin test-data && git checkout -q -B test-data FETCH_HEAD || { echo "::error::cannot check out test-data; aborting before any write" >&2; exit 1; }
  else
    echo "::error::inject_test_price=true but branch test-data does not exist. Create it once with scripts/create_test_data_branch.sh (empty orphan branch). Aborting before any write; nothing is auto-created." >&2
    exit 1
  fi
  cd - >/dev/null
  CUR=$(git -C "$DATA" symbolic-ref --short -q HEAD || echo DETACHED)
  if [ "$CUR" != "test-data" ]; then echo "::error::inject_test_price=true but checkout is on '$CUR'; aborting before any write" >&2; exit 1; fi
  echo "TEST: inject_test_price - all outputs go to branch test-data"
fi
mkdir -p "$HAMMER_DATA" "$HAMMER_LIVE_DIR" "$DATA/state" "$DATA/logs" "$DATA/incidents" "$DATA/polls"
date +%s > "$RUNNER_TEMP/job_start_epoch"
TODAY=$(date +%Y-%m-%d)
if [ -f "$DATA/state/bidspirit_blocked_$TODAY.json" ]; then
  echo "source blocked today; no capture (no fallback)"; exit 0
fi
START=$(date +%s)
# 'until' already in the past: nothing to capture and nothing to re-dispatch; exit cleanly before any source request.
if [ "$(date -d "$UNTIL" +%s)" -le "$START" ]; then
  echo "until ($UNTIL) is in the past; nothing to do, exiting without source requests or re-dispatch"
  exit 0
fi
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
# TEST inputs, default false: early end without re-dispatch (gate c) and one synthetic price injection (gate d, lot 990000001 is not a real lot)
if [ "${SIMULATE_EARLY_END:-false}" = "true" ]; then RUN_UNTIL=$((START + 180)); NEED_HOP=0; echo "TEST: simulate_early_end - no re-dispatch"; fi
if [ "${INJECT_TEST_PRICE:-false}" = "true" ]; then export HAMMER_TEST_INJECT="990000001:12345"; echo "TEST: price injection on"; fi
RUN_UNTIL_ISO=$(date -d "@$RUN_UNTIL" --iso-8601=seconds)
echo "{\"ts\":\"$(date --iso-8601=seconds)\",\"run_id\":\"$GITHUB_RUN_ID\",\"hop\":\"$HOP\",\"auctions\":\"$AUCTIONS\",\"until\":\"$UNTIL\",\"run_until\":\"$RUN_UNTIL_ISO\",\"need_hop\":$NEED_HOP}" >> "$DATA/logs/runs.jsonl"
# Self re-dispatch ~5 min before this run stops (concurrency group "capture" queues the new run).
if [ "$NEED_HOP" = 1 ]; then
  ( S=$((RUN_UNTIL - START - 300)); [ "$S" -lt 0 ] && S=0      # never a negative sleep
    sleep $S
    if [ "$(date +%s)" -ge "$UNTIL_EPOCH" ]; then echo "re-dispatch skipped: until already reached"; exit 0; fi
    NOW_HOP=$((HOP+1)); [ "$NOW_HOP" -gt 8 ] && { echo "re-dispatch skipped: hop limit"; exit 0; }
    gh workflow run capture.yml --repo "$GITHUB_REPOSITORY" --ref main -f auctions="$AUCTIONS" -f until="$UNTIL" -f hop=$NOW_HOP -f limit_minutes="$LIMIT" -f simulate_near_timeout=false -f inject_test_price="${INJECT_TEST_PRICE:-false}" && \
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
