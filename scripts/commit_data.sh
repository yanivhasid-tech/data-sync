#!/usr/bin/env bash
# Commit sanitized public data to branch "data". Called after every poll batch (durable checkpoint)
# and at the end of the run. Never adds live_raw (has bidder ids) or *.log files - only the listed public paths.
set -u
DATA="${GITHUB_WORKSPACE:-.}/datarepo"; CODE="${GITHUB_WORKSPACE:-.}/code"
cd "$DATA" || exit 1
python3 "$CODE/scripts/sanitize_live.py" "$DATA/live_raw" "$DATA/live_public" >/dev/null 2>&1 || true
git config user.name "hammer-capture"; git config user.email "hammer-capture@users.noreply.github.com"
for pth in polls live_public incidents state schedule.json logs/runs.jsonl logs/requests.jsonl logs/minutes.jsonl logs/fallback_heartbeat.jsonl; do
  [ -e "$pth" ] && git add "$pth"
done
git diff --cached --quiet && exit 0
git commit -q -m "data: $(date --iso-8601=seconds) run ${GITHUB_RUN_ID:-local}"
for i in 1 2 3; do
  git push -q origin HEAD:data && exit 0
  git pull -q --rebase origin data || true
done
echo "push failed" >&2; exit 1
