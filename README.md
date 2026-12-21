# Daily TradingView Screener

## [Screener runs](https://github.com/carsourcekc-art/Screener-/actions)

Manual TradingView check, recovery, intentional extra snapshots, progress, and run history.

## [Past results](RESULTS.md)

Private monthly CSV and Parquet downloads, one news archive per month, run summaries, and original weekly history.

## Operation

The automated schedule uses 8:30 PM and 9:45 PM Central on weekdays. Market holidays are skipped. The backup checks the verified Drive run receipt before collecting. A shared GitHub concurrency group serializes all publication jobs. A run started before 6 AM Central uses the previous calendar date.

TradingView is the source. The collector keeps the existing universe exclusions, includes qualifying OTC common shares, and follows the existing batch sizes for stocks and headlines. An HTTP access denial or rate limit stops the affected collection. A partial capture is recoverable through private Drive checkpoints. Successful runs append one daily snapshot to the canonical set and keep explicit manual snapshots independently.

The Python package writes stock CSV first, validates the Parquet conversion, uploads and verifies the full revision, and writes the current pointer last. It retains the active and previous verified revision after publication. Dates with identical retries keep the same snapshot ID. The unresolved cap records have their own file. Market cap boundaries are $50M, $300M, $2B, $10B, and $200B. Captures carry a market cap quality flag and retain the original time. The rolling news counts use previously collected archives and first capture times. Catalyst performance uses the first comparable regular close after the headline through the current close. Gaps or inconsistent previous closes leave the return blank.

Use Python 3.12 with the dependencies in requirements.txt. Run unit tests with `python -m unittest -v`. Run a limited live check with `python run_daily.py --smoke`.

The production workflow requires a public code repository for free standard runners, a private rclone remote in `SCREENER_DRIVE_RCLONE_CONFIG`, and the private root folder ID in `SCREENER_DRIVE_ROOT_FOLDER`. Set `DAILY_SCREENER_ENABLED` to `true` after the unattended Drive test succeeds. The workflow keeps datasets and credentials out of the repository and Actions artifacts. A candidate field remains blank when it cannot be verified or calculated from reliable inputs.

The monthly Parquet release requires `SCREENER_ARCHIVE_REPO` and a credential with contents write access to that private archive in `SCREENER_ARCHIVE_GITHUB_TOKEN`. The workflow rejects a public archive destination. It uses one release per month and verifies every Parquet download against the same manifest used for Google Drive. The daily completion receipt includes the verified release details and is saved only after both destinations verify.
