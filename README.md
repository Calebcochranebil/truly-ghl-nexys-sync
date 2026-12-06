# truly-ghl-nexys-sync (private)
Finishes the approved C3 call-stage card load into GHL pipeline `YY0ImciSQ8wSPRuu9qLi` (Truly Investor Capital), hourly on GitHub Actions.
- `c3_write.py`: writer (7.5 req/s cap, stops at 20k daily-quota floor or after 5h20m; idempotent via `data/c3_state.json` + live pipeline check + duplicate check after timeouts).
- `data/c3_plan_slim.json`: ids, stage and owner only. `data/contact_names.jsonl.gpg`: card names, AES256 symmetric, key in secret `C3_PLAN_KEY`.
- Secrets: `GHL_API_TOKEN`, `C3_PLAN_KEY`. No contact PII in plaintext; no SSN/DOB.
