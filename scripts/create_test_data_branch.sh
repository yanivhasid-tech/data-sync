#!/usr/bin/env bash
# ONE-TIME creation of the empty orphan branch "test-data" (test outputs only, never production data).
# NOT run automatically by any workflow. Run by hand from a clone of the repository, at test time only.
# Refuses if test-data already exists. Never touches branch "data" or "main".
# Nothing on the box ever ingests test-data: the box sync/store read only branch "data".
set -eu
if git ls-remote --exit-code --heads origin test-data >/dev/null 2>&1; then
  echo "branch test-data already exists; refusing (nothing changed)"; exit 1
fi
T=$(mktemp -d)
git -C "$T" init -q -b test-data
git -C "$T" remote add origin "$(git remote get-url origin)"
printf 'live_raw/\n*.log\n' > "$T/.gitignore"
printf '# test-data branch\n\nTest outputs only (gate tests with inject_test_price=true). Not production data.\nNothing on the box ever ingests this branch.\n' > "$T/README.md"
for d in polls logs incidents state live_public; do mkdir -p "$T/$d"; : > "$T/$d/.keep"; done
git -C "$T" add -A
git -C "$T" -c user.name=hammer-capture -c user.email=hammer-capture@users.noreply.github.com commit -q -m "test-data: empty orphan skeleton (test outputs only)"
git -C "$T" push origin HEAD:refs/heads/test-data
echo "created empty orphan branch test-data"
