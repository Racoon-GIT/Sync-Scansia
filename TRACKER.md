# TRACKER — Scansia Manager (refactor Sync-Scansia → web utility interna)

<!-- RULES (parent CLAUDE.md rule 5 — Current-state protocol):
     - Agents read ONLY "Current state" at session start (Read with limit ~45 lines).
     - REWRITE "Current state" entirely at session end (max 45 lines). Never append to it.
     - Superseded detail goes to TRACKER-ARCHIVE.md (or git log for committed work).
     - Keep "Tried & discarded" entries while still relevant: they prevent re-proposing dead ends. -->

## Current state

Pipeline: build · item: PUB-NS (size-less SKU held in the publish plan) · plan: docs/f7-mysql-adapter-plan.md · register: IT/_scansia-programme/closeout-register.md row PUB-NS (parent repo; the guard resolves no plan outside this repo) · gate-1: n/a — small fix (§6), go it-8e 2026-11-28 · gate-2: Ale 2026-11-28 15:04 CET (GATE:2+push, a763fe2 · 654d65b · 1017175 → main; mutation step skipped for this fix; push pending the coordinator's GO)

**PUB-NS gate-2+push approved (2026-11-28 15:04 CET)**: Ale «Sì, push senza mutanti (Recommended)», register `~/.claude/racoon-bus/msg/20261123-1450-scansia-ux-ab/REGISTER.md` (read by the coordinator and by this lane). Covers the three shas → `main` (base `a500535`), the Render `scansia-manager` redeploy, gate-2 mutation receipt skipped on Ale's word, 2026-11-28 15:04 CET (GATE:2+push), via `SKIP_GATE2_GUARD=1` (mutants halted since 2026-11-23; record: it-8e register rows 15:08 and 15:10). Rollback = Render redeploy of `a500535`. Not covered: any other code commit, repo, or mutant run.

**PUB-NS built (2026-11-28, branch `fix/pub-ns-unmatched-size` from `main` `a500535`, local, not pushed)**: brief `~/.claude/racoon-bus/msg/scansia-closeout/20261128-1355-sync-scansia-pubns-brief.md`. Defect: CMPS-K-SWA size 44 (source sizes 35.5–42⅔) was planned as a publishable CREATE and the apply wrote nothing (`NOTHING_TO_ADD`). Red tests `a763fe2` (7 failing, 3 regression green), fix `654d65b` + the closing commit: `_plan_sku` (CREATE, ACTIVE, DRAFT) returns not publishable, reason `size_missing` (apply status `SKIPPED`, reason = warning 0), `size_targets` / `unmatched_sizes` kept, `price_ok` true; its `plan_hash` binds the hold (`size_missing:<branch>`) so a variant added after the preview is `VERIFY_FAILED`. Mixed matched + missing stays publishable. Tests `tests/test_pub_ns.py` (10) + 7 assertions of `tests/test_outlet_service.py` moved from `NOTHING_TO_ADD`/publishable to the hold; coverage row «PUB-NS publish». Suite 886 → 896 passed / 28 skipped. Gate-2 (Ale's prompt, run in person): round 1 found no substantive finding, grade 9/10 — missing for 10: the consumer (STOCK_Manager) of the new reason/status is unread here, and `app.js`'s publish table renders the reason but not the sizes (JSON carries them). The all-targets-empty case (every pair kept out for no compare-at) stays `NOTHING_TO_ADD`, out of scope. No `mutate-verify` (halted). W5 backfill (shipped 2026-10-31, `2d02350..2bc441c`, D64): detail in `git log` / `TRACKER-ARCHIVE.md`.

**Before F7.4**: F7.4 publish-poll fix pushed 2026-10-30 (D63, `501cc65..2d02350`, code `8cf77d9`; `git log`); the deploy check was the coordinator's.

**Before that**: the F1 SKU guard is live on `501cc65` (D62, deploy verified by `sviluppo-2d`); F7 live since `1a161cc` (2026-10-09, D51); baseline APPLIED 2026-10-29 (D58). Residual 1 closed with evidence 2026-10-30 (census `IT/_scansia-programme/measures/2026-10-30-residual1/`: 0 breaches, 0 units on a foreign/blank match; the coordinator's per-publish count is the monitor; Ale may overrule). Full text of F1's push, guard and re-grade: `TRACKER-ARCHIVE.md`. F1's cost left stated, not fixed: D1 zeroes units on a mixed-SKU DRAFT outlet's other variant; `app.js` `sizeCell` untested. The plan is the contract (sha `6dadcdd7…`), never edited here.

**Next**:
- [ ] PUB-NS: idle for the coordinator's review of the diff; the push is a later `GATE:2+push`, not this lane's. Otherwise nothing open; the first F7.4 publish (preview A) is the coordinator's; F2 (93 SKUs without `PRICE_OUTLET`) is Ale's, not decided (D59).
- [ ] Not granted, each its own gate: the suspended cron's deletion and the `GSPREAD_*` / Google env vars' removal (SERVER / Ale).
- [ ] API-PIN residue (Scansia close-out 2026-11-27, closed there as "no live reader"): `render.yaml` still describes the cron `Sync-Scansia` (`python -m main`, `SHOPIFY_API_VERSION` 2025-01) deleted on Render 2026-11-02 (W10a); `src/reorder_collection.py:31` defaults to 2025-01 (below 2026-07 the new-model collections are invisible). The live service runs 2026-10 by construction (`backend/config.py` pin, fail-closed boot `backend/app.py:107-113`). Next code push of this repo: drop the cron block (or `render.yaml`), fix or remove the legacy `src/` runner's default, and the stale comment `backend/services/resolvers.py:47-49`.
- [ ] Deferred (runner branch): `runner.py:353`'s re-run hint and S4.7's `if live:`; list 2 §5 "Writes at `M`"; a later list's `A` borrows no live product's files.

**Active constraints & decisions**:
- No write to `racoon`, Shopify, Make, production Trello, the Scheduler or Render outside a recorded gate; this lane runs nothing live. Integration tests on `racoon_staging` only (option files `~/.config/racoon-scansia/<user>.cred`, read by the driver only — never opened, never printed).
- Render `scansia-manager` deploys **`main` on commit** (`IT/SERVER/infra-inventory.md:47`): every push to `main` is a deploy — `GATE:push`, except a docs-only diff (`IT/session-protocol.md` §7). `render.yaml` is the suspended `Sync-Scansia` cron: it stays until SERVER / Ale delete the cron.
- Branches: `origin/main` = `2bc441c`; local `main` may carry this TRACKER's docs-only commit on top, not pushed (a push of `main` redeploys the app). `fix/f7-f1-sku-guard`, `fix/f7-create-order`, `fix/f7-outlet-media`, `feat/scansia-manager` are contained in `main`. Local only: `f73-live-runner` `dc06b32`, `f73-live-check` `602823f` — their runner is pinned to `bbc1cfb`'s `ops.py`, so it refuses to start on `main` (F1 changed `ops.py` docstrings).
- E18: `PROMO_LOCATION_ID` may be the GID or the numeric id; every writing pass refuses (503 `promo_anchor_invalid`) unless it names the location called "Promo". D28: staging has its own app user. D33: the N-0 release waits while an exact-size Promo level has `committed > 0`.
- One connect retry (`mysql_store.CONNECT_ATTEMPTS`): from the Mac a connect to `78.46.244.227:3306` fails now and then (errno 2003, OS 60).
- No personal data in the repo (ids, SKUs, counts only). DRY-RUN stays the default (project `CLAUDE.md` rule 2).
- Working tree: clean (the `.claude/settings.json` change is committed as `693a893`, Ale-approved, not pushed).

**Tried & discarded (still relevant)**:
- The sheet as store (Q-persistenza, 2026-07-06): voided by the F6 cutover — the register is MySQL.
- Level-setting sweeps ("set Promo to the shelf count"): they put back units sold during an intake stall (plan §3.3).
- A Shopify-only price revert: the next publish re-sends the register's price on every variant, undoing it.
- Bypassing `mutate-verify.sh`'s thermal refusal: a throttled run forges kills. Under load, narrow `--suite` to the killing modules and pre-check each mutant on the full suite.
- A revive keeping a foreign-SKU unit whose own SKU has the pair (v2's `no_own_pair`): two units, one pair (D1).
- Dropping only a withheld size from a CREATE: its write-ahead row carries every target's ids — abort instead.
- `git push` prefixed with `cd <repo>;`: `guard-build` resolves no repo and refuses — push from the session cwd.
- `git stash push` in a command: `guard-build` reads it as a push and blocks — use `git stash -- <path>`. A dirty `.claude/settings.json` stamps `-dirty` on gate-2 rows: stash it, earn the row, pop.
- Writing `.md` via a shell redirect: `guard-bash-channel` refuses — use Write/Edit.

**Key refs**: plan `docs/f7-mysql-adapter-plan.md`; `docs/f7-coverage-map.md` (gate-2's checklist; §15 = F1); `docs/f7-build-notes.md`; receipts `docs/gate-2-log.md` (archived 2026-11-01 to `docs/gate-2-log-archive-2026-11.md` on Ale's order; no rule binds this file's size: md-lint's 40,000 B ceiling, D-02, applies only to files in a `## Lazy docs` table); gate-2 tools `~/.claude/racoon-bus/msg/sync-scansia-gate2/` (`drive_f1.sh` takes the suite as its 4th argument; run it under `"$HOME/.local/bin/suite-lock" --` (the queue rule: `IT/SVILUPPO/docs/adversarial-verify.md`); mutant files `mut_f1*.py` are never edited once a row cites them); `docs/testing.md` (the venv lives in a session scratchpad: rebuild it from `/usr/local/bin/python3`, 3.13); history: `TRACKER-ARCHIVE.md`.

## Archive
Full history: `TRACKER-ARCHIVE.md` (same folder). Keep appending superseded material there — never here.
