#!/usr/bin/env bash
# Commit sanitized public data to branch "data". Called after every poll batch (durable checkpoint)
# and at the end of the run. Never adds live_raw (has bidder ids) or *.log files - only the listed public paths.
set -u
DATA="${GITHUB_WORKSPACE:-.}/datarepo"; CODE="${GITHUB_WORKSPACE:-.}/code"
cd "$DATA" || exit 1
python3 "$CODE/scripts/sanitize_live.py" "$DATA/live_raw" "$DATA/live_public" >/dev/null 2>&1 || true
# TEST injection mode (inject_test_price=true): every output goes ONLY to branch "test-data"; branch "data" is never written.
# Fail-safe: if injection is on and the target branch resolves to "data" (or anything but test-data), abort BEFORE any commit.
INJECT="${INJECT_TEST_PRICE:-false}"
TARGET="${HAMMER_DATA_BRANCH:-}"
if [ "$INJECT" = "true" ]; then
  [ -z "$TARGET" ] && TARGET=test-data
  if [ "$TARGET" != "test-data" ]; then
    echo "::error::inject_test_price=true but the target branch resolves to '$TARGET' (not test-data); aborting before any commit" >&2
    exit 1
  fi
else
  [ -z "$TARGET" ] && TARGET=data
  if [ "$TARGET" != "data" ]; then
    echo "::error::without inject_test_price the only target is branch data (got '$TARGET'); aborting before any commit" >&2
    exit 1
  fi
fi
CUR=$(git symbolic-ref --short -q HEAD || echo DETACHED)
if [ "$INJECT" = "true" ] && [ "$CUR" != "test-data" ]; then
  echo "::error::inject_test_price=true but the data checkout is on '$CUR' (expected test-data); aborting before any commit" >&2
  exit 1
fi
if [ "$INJECT" != "true" ] && [ "$CUR" = "test-data" ]; then
  echo "::error::checkout is on test-data but inject_test_price is not true; aborting before any commit" >&2
  exit 1
fi
git config user.name "hammer-capture"; git config user.email "hammer-capture@users.noreply.github.com"
for pth in polls live_public incidents state schedule.json logs/runs.jsonl logs/requests.jsonl logs/minutes.jsonl logs/fallback_heartbeat.jsonl; do
  [ -e "$pth" ] && git add "$pth"
done
git diff --cached --quiet && exit 0
git commit -q -m "$TARGET: $(date --iso-8601=seconds) run ${GITHUB_RUN_ID:-local}"
for i in 1 2 3; do
  git push -q origin "HEAD:refs/heads/$TARGET" && exit 0
  git pull -q --rebase origin "$TARGET" || true
done
echo "push failed" >&2; exit 1
