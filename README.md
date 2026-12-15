# data-sync

Raw public auction data and the capture workflow that records it (PUBLIC repository, REPO_MODE=PUBLIC).

- Branch "main": workflows (.github/workflows), capture code, scripts.
- Branch "data": raw public auction data only: lot ids, prices, bid counts, timestamps, auction states, run logs.
  Bidder names and bidder ids are stripped before anything is committed. No estimates, no parameters, no credentials.
- Workflows need the Actions secret CAPTURE_PAT (fine-grained token for this repository: Contents RW, Actions RW).
  Without it they stop at a preflight step with a clear error and make no request to any source.
- Source access is limited to public JSON endpoints, no login. On HTTP 403/429/CAPTCHA the run stops for the day.

## Test branch 'test-data'
- 'test-data' holds test outputs only (runs with inject_test_price=true). It is created ONCE, by hand, as an empty orphan branch with scripts/create_test_data_branch.sh (the script refuses if the branch exists). No workflow creates it; in inject mode run_capture.sh fails before any write if it is missing.
- **Nothing on the box ever ingests 'test-data'.** The box sync and the local store read only branch 'data' (gh_ops.pull_data refuses a clone that is not on 'data'; hammer_store.ingest_poll_file refuses any test-data path and skips every record flagged test_injected).
- Injection happens only when INJECT_TEST_PRICE=true AND HAMMER_DATA_BRANCH=test-data AND the checkout is on test-data.
- If a stale test-data already holds test_injected=true in its checkpoint, the injection will not fire again: recreate the branch.
- Injection runs occupy the 'capture' concurrency group: do not run them on a day with a production auction.
- simulate_early_end together with simulate_near_timeout: the early end wins (it is applied last).
- **Step 0 after this change is pushed:** the first run must be a normal production-style run with inject_test_price=false, to show commit_data.sh still pushes to 'data' with permissions {} and the new guards.

## Request rate on idle auctions
live_capture does not poll ENDED auctions; backup_poller covers them and keeps polling for 60 min after ENDED.
While an auction is not yet RUNNING, backup_poller is the single state checker and writes polls/state_signal.json; live_capture reads that signal
instead of sending its own request, and falls back to its own low-rate HTTP check (every 70 s, or every 25 s from 10 min before the scheduled start)
only if the signal is missing or stale. So the RUNNING transition is detected from HTTP alone, with websocket events absent, within one poll interval.
Combined request rate per auction: far before start <= 1.85/min; pre-start window (10 min before scheduled start until RUNNING, also while late) about 3.4-3.6/min;
RUNNING about 26/min (live_capture 2.5 s + poller 30-60 s); after ENDED <= 1.85/min.
Auction state strings: live = RUNNING, PAUSED; not yet = PENDING, READY, PRE_AUCTION; ended = ENDED, POST_AUCTION, ARCHIVED (+ POST_SALE, CLOSED, CANCELLED). Any other value is unknown: never treated as ENDED, keeps the low-rate check.
