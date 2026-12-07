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
