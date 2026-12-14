# data-sync

Raw public auction data and the capture workflow that records it (PUBLIC repository, REPO_MODE=PUBLIC).

- Branch "main": workflows (.github/workflows), capture code, scripts.
- Branch "data": raw public auction data only: lot ids, prices, bid counts, timestamps, auction states, run logs.
  Bidder names and bidder ids are stripped before anything is committed. No estimates, no parameters, no credentials.
- Workflows need the Actions secret CAPTURE_PAT (fine-grained token for this repository: Contents RW, Actions RW).
  Without it they stop at a preflight step with a clear error and make no request to any source.
- Source access is limited to public JSON endpoints, no login. On HTTP 403/429/CAPTCHA the run stops for the day.

Note: the workflow files (.github/workflows/capture.yml, fallback.yml) are added in a separate commit once the push token has the Workflows permission.
