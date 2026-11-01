# Gate-2 log

Append-only receipts of `mutate-verify.sh` (governance programme F8.1). One row per mutation:
the suite was run on a pristine copy of this repo, the source was then broken on purpose, and
the suite was run again. `PASS` = the mutant was killed, the tests noticed. `SURVIVOR` = the
tests stayed green while the code was broken — a statement about the tests, not about the code.

`guard-build.sh` reads this file at `git push`, so **only `mutate-verify.sh` writes it**:
`guard-pipeline-write.sh` denies `Write`/`Edit` here. A row is never edited or removed.

**Commit this file.** `guard-build.sh` reads it from disk, so a log that is never committed is
lost to the next clone or `git clean` — and the repo then un-adopts the gate silently, which is
the one failure mode nothing else would announce. The monthly report counts adopting repos for
exactly that reason.

Link it from the repo TRACKER too (the `gate-2:` field of the `Pipeline:` line is the natural
place) — otherwise `md-lint --reach` counts it as an orphan, one per adopting repo.

| Date | Commit | What was broken | Mutation | Suite | Verdict |
|---|---|---|---|---|---|
| 2026-10-30 11:23 | 8cf77d997077d8db251eecc117a1c7d94221d1b7-dirty | publish apply poll falls back to the 120 s default | sed -i.bak 's#publish/apply/" + sub.job_id, INIT_POLL#publish/apply/" + sub.job_id#' backend/static/app.js | PYTHONDONTWRITEBYTECODE=1 /private/tmp/claude-501/scansia-test-venv/bin/pytest -q -x -p no:cacheprovider tests/test_api_ui.py | PASS |
