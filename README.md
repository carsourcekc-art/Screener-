# Daily TradingView Screener

## [Run the screener or view progress](../../actions/workflows/daily.yml)

## [Past runs, summaries, and downloads](RESULTS.md)

GitHub Actions performs the primary collection at 8:30 PM Central and checks for recovery at 10:07 PM on days the NYSE is open. One run holds the publishing lock at a time. A backup skips collection when the trading date has a verified receipt for both private destinations. Runs started before 6 AM Central use the previous calendar date and retain actual collection timestamps. A manual snapshot gets its own ID.

### Data and destinations

The snapshot generates monthly Nano through Mid and Large through Mega CSVs, plus a separate unresolved category file. Python writes Parquet directly from those completed CSVs and verifies typed equality. Midwest Armory Google Drive stores the two formats and news archive in the separate `daily_screener` folder. This repository's GitHub Releases retain CSV files and recovery state. One verified pointer per month selects a revision. Prior verified data is kept through any failed upload or incomplete collection.

TradingView is the only source. Use the existing primary listing, U.S. issuer, security and industry exclusions, including qualifying OTC common stocks. Individual blanks and isolated headline failures are recorded. Broad interruptions keep private checkpoints for the backup. The stock CSV records coverage and never repeats headline text. The news archive stores dated source metadata and deduplicates headlines within and across months. Catalysts use saved news with a first observed cutoff and report the actual history available.

### Verification and activation

Run `python -m pip install -r requirements.txt` and `python -m unittest -v` on Python 3.12. A local smoke test is `python run_daily.py --smoke`.

The runner uses GitHub OIDC to access the existing Midwest Armory Apps Script gateway. The gateway checks the repository ID, exact workflow, and main branch; it writes to `daily_screener`, separate from AI-Screener's `daily` folder. The workflow uses its native GitHub token for the CSV and recovery archive. No manually configured Drive or archive secrets are required.

The manual `recovery` mode runs the screener and saves the result; `storage_check` verifies the authorized Drive connection by writing and checking a test file. The automatic schedules use `DAILY_SCREENER_ENABLED=true`. The backup skips a captured day and retries delivery of its archived revision if needed.

### Field mapping

See [Field coverage and units](FIELDS.md).
