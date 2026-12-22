# Daily TradingView Screener

## [Run the screener or view progress](../../actions/workflows/daily.yml)

## [Past runs, summaries, and downloads](RESULTS.md)

GitHub Actions performs the primary collection at 8:30 PM Central and checks for recovery at 9:45 PM on days the NYSE is open. One run holds the publishing lock at a time. A backup skips collection when the trading date has a verified receipt for both private destinations. Runs started before 6 AM Central use the previous calendar date and retain actual collection timestamps. A manual snapshot gets its own ID.

### Data and destinations

The snapshot generates monthly Nano through Mid and Large through Mega CSVs, plus a separate unresolved category file. Python writes Parquet directly from those completed CSVs and verifies typed equality. Private Midwest Armory Google Drive stores the two formats and news archive. Private GitHub Releases retain the CSV files. One verified pointer per month selects a revision. Prior verified data is kept through any failed upload or incomplete collection.

TradingView is the only source. Use the existing primary listing, U.S. issuer, security and industry exclusions, including qualifying OTC common stocks. Individual blanks and isolated headline failures are recorded. Broad interruptions keep private checkpoints for the backup. The stock CSV records coverage and never repeats headline text. The news archive stores dated source metadata and deduplicates headlines within and across months. Catalysts use saved news with a first observed cutoff and report the actual history available.

### Verification and activation

Run `python -m pip install -r requirements.txt` and `python -m unittest -v` on Python 3.12. A local smoke test is `python run_daily.py --smoke`.

The runner uses the configured `screener` Drive remote and four repository secrets. `SCREENER_DRIVE_RCLONE_CONFIG` and `SCREENER_DRIVE_ROOT_FOLDER` identify the private Midwest Armory destination. `SCREENER_ARCHIVE_REPO` and `SCREENER_ARCHIVE_GITHUB_TOKEN` identify a private GitHub archive and its credential with Contents write access. The archive rejects public repositories. Store credential values only through GitHub's secure settings.

Run the manual storage check on the public code repository and confirm a runner can write and read both destinations. Then verify a full trading day capture and backup recovery under Actions. Enable the schedules with `DAILY_SCREENER_ENABLED=true` after that verification, then hand over from the previous screener at the next trading day.

### Field mapping

See [Field coverage and units](FIELDS.md).
