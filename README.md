# truly-ghl-nexys-sync (private)
Finishes the approved C3 call-stage card load into GHL pipeline `YY0ImciSQ8wSPRuu9qLi` (Truly Investor Capital), hourly on GitHub Actions.
- `c3_write.py`: writer (7.5 req/s cap, stops at 20k daily-quota floor or after 5h20m; idempotent via `data/c3_state.json` + live pipeline check + duplicate check after timeouts).
- `data/c3_plan_slim.json`: ids, stage and owner only. `data/contact_names.jsonl.gpg`: card names, AES256 symmetric, key in secret `C3_PLAN_KEY`.
- Secrets: `GHL_API_TOKEN`, `C3_PLAN_KEY`. No contact PII in plaintext; no SSN/DOB.

## C5 hourly Nexys sync (`c5/sync.py`, workflow `C5 hourly Nexys sync`)
- DRY_RUN is on unless `DRY_RUN=0`. Dry runs make GET/search calls only and save no state.
- The hourly cron is commented out in `.github/workflows/c5-sync.yml` until Caleb approves; schedule runs would also stay dry by default.
- State: `data/c5_state.json` (created by the first live run from `data/c5_seed.json`). Ids, loan numbers, statuses and dates only; no names, emails, phones, SSN or DOB.
- Secrets: `GHL_API_TOKEN`, `NEXYS_API_KEY`, `WAVV_API_KEY`. Nexys is GET only.
- Run summary (aggregate counts) is uploaded as an Actions artifact.

## C5 WAVV disposition backstop (Dec 7, 2026, Caleb approved t36s453)
GHL workflows triggered by the `wavv-<disposition>` tags move cards right after a call. C5 (hourly) is the backstop.
In step 5 (WAVV) it now also maps the newest outbound WAVV call per contact to a stage, only for **open** cards in rep stages
(never Active Loan / Funded / Lost Loan):
- Interested, Appointment Set -> Connected / Interested
- Callback -> Callback
- Not Interested -> Nurture / Not Interested
- Bad Number, Do Not Contact -> Dead: Bad # / DNC
- No Answer, Voice Message, None/blank (call ended), Call Blocked -> Attempting Contact, only from New Lead or Emailed / Not Called
- 2-try rule kept: 2nd no-answer/voicemail -> Nurture (from New Lead, Emailed / Not Called, Attempting Contact)
- Already in the target stage -> no write (idempotent with the GHL workflows). Other dispositions (e.g. Agent Canceled) -> no move.

Lookback: WAVV lists a call when it starts, before its disposition exists. Each run re-reads WAVV from `cursor - 45 min`
(`C5_WAVV_LOOKBACK_MIN`) and keeps a call-id ledger in `data/c5_state.json` (`wavv.calls`: id -> [startedAt, disposition seen,
try counted, contactId, evaluated]). Calls still without a disposition are re-checked with `GET /calls/{id}` for up to 3 h
(`C5_WAVV_PENDING_H`); a late disposition is counted once for tries and evaluated once for the stage. Moves refused by the
write cap (600) or the 20k daily quota floor are retried next run. The summary lists planned/applied moves in `wavv_move_plan`
(opportunity ids only).
Tests (offline): `python3 -m unittest discover -s tests -v`
