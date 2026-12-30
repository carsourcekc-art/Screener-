"""Native private repository runner. GitHub is the authoritative monthly CSV store."""
import argparse
from collections import Counter
from datetime import date, datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time
import zipfile

import pandas_market_calendars as calendars
import pyarrow as pa
from pyarrow import csv as arrow_csv, parquet

from archive_github import archive_bundle, check_archive, gh, read_release, verify_state
from catalysts import archive_news, counts
from monthly import CAP_GROUPS, file_hash, prepare_month, trading_date
from publish import publish, rclone
from run_daily import TYPES, begin, create_stock_csv, read_json, write_json, summaries, save_summary


def tag(month):
    return "daily-csv-" + month.strftime("%Y-%m")


def restore(repo, month, root, supplemental_only=False):
    release = read_release(repo, tag(month), missing=True)
    if not release:
        return None
    match = re.search(r"^Current revision ([0-9a-f]{24})$", release["body"] or "", re.M)
    if not match:
        # An interrupted first publication can be retried; no generation was committed.
        if release["body"] == "CSV verification pending.":
            return None
        raise RuntimeError("Missing validated monthly release pointer")
    revision = match[1]
    folder = root / month.strftime("%Y-%m")
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp)
        state = path / "state.zip"
        gh("release", "download", tag(month), "--repo", repo, "--pattern", f"state_{revision}.zip", "--output", state)
        bundle = path / "bundle"
        manifest = verify_state(state, revision, bundle)
        prefix = month.strftime("%Y_%m")
        if manifest["month"] != prefix:
            raise RuntimeError("Monthly state belongs to the wrong month")
        if not supplemental_only:
            for group in CAP_GROUPS:
                csv = bundle / f"{prefix}_{group}.csv"
                gh("release", "download", tag(month), "--repo", repo, "--pattern", f"{prefix}_{group}_{revision}.csv", "--output", csv)
                expected = manifest["files"][group]
                if file_hash(csv) != expected["csv_sha256"]:
                    raise RuntimeError(f"Restored CSV checksum mismatch: {group}")
                table = arrow_csv.read_csv(csv, convert_options=arrow_csv.ConvertOptions(column_types=TYPES, strings_can_be_null=False, null_values=[""]))
                target = csv.with_suffix(".parquet")
                parquet.write_table(table, target, compression="zstd")
                if file_hash(target) != expected["parquet_sha256"] or table.num_rows != expected["rows"] or not parquet.read_table(target).equals(table, check_metadata=True):
                    raise RuntimeError(f"Restored Parquet mismatch: {group}")
        # Local cache uses the same pointer protocol as the pipeline.
        import shutil
        generation = file_hash(bundle/"manifest.json")
        target = folder/"revisions"/generation
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copytree(bundle, target, dirs_exist_ok=True)
        write_json(folder/"current.json", {"revision": generation, "month": prefix})
        return target


def deliver(repo, month, bundle, remote, summary):
    history = read_json(bundle / "run_history.json")
    release = read_release(repo, tag(month))
    generation = file_hash(bundle / "manifest.json")
    if not remote:
        print("Private GitHub CSV verified. Direct Drive configuration is absent; no Drive upload claimed.")
        if summary:
            with summary.open("a") as out:
                out.write("\nPrivate GitHub CSV verified. Direct Google Drive credentials unavailable to this runner.\n")
        raise RuntimeError("Private GitHub CSV is saved and verified, but required Google Drive delivery is not configured. Recovery can retry delivery without collecting again.")
    marker = f"Drive verified revision {generation}"
    if marker in release["body"].splitlines():
        print("GitHub and Drive already verified.")
        return
    # Retry the same verified GitHub bundle; never invoke collection again.
    for attempt in range(3):
        try:
            if remote.startswith("https://script.google.com/"):
                from drive_oidc import publish as publish_oidc
                if publish_oidc(bundle, remote) != generation:
                    raise RuntimeError("Drive OIDC publication revision did not verify.")
            else:
                publish(bundle, remote)
                # Publish exact named files in the monthly folder as well as the transactional generation.
                directory = remote.rstrip("/") + "/" + month.strftime("%Y-%m")
                for group in CAP_GROUPS:
                    for ext in ("csv", "parquet"):
                        name = f"{month:%Y_%m}_{group}.{ext}"
                        rclone("copyto", bundle/name, f"{directory}/{name}", "--checksum")
                        if rclone("cat", f"{directory}/{name}").stdout != (bundle/name).read_bytes():
                            raise RuntimeError(f"Drive visible file verification failed: {name}")
            break
        except (RuntimeError, OSError, subprocess.SubprocessError):
            if attempt == 2:
                raise
            print(f"Drive delivery attempt {attempt + 1} failed; retrying the same archived revision.")
            time.sleep(5 * (attempt + 1))
    gh("release", "edit", tag(month), "--repo", repo, "--notes", release["body"].replace("Google Drive publication not yet verified", "Google Drive CSV and Parquet validated") + "\n\n" + marker)
    print("Private Google Drive CSV and Parquet verified.")
    if summary:
        with summary.open("a") as out:
            out.write("\nPrivate Google Drive CSV and Parquet uploaded and read back successfully.\n")


def resume_checkpoint(repo, snapshot, root):
    if "-manual-" in snapshot:
        return
    response = json.loads(gh("api", f"repos/{repo}/actions/artifacts?per_page=100"))
    candidates = [a for a in response["artifacts"] if not a["expired"] and a["name"].startswith(f"tradingview-recovery-{snapshot}-")]
    if not candidates:
        return
    artifact = max(candidates,key=lambda a:a["created_at"])
    with tempfile.TemporaryDirectory() as tmp:
        file = Path(tmp)/"checkpoint.zip"
        with file.open("wb") as output:
            subprocess.run(["gh","api",f"repos/{repo}/actions/artifacts/{artifact['id']}/zip"],stdout=output,check=True,timeout=120)
        with zipfile.ZipFile(file) as source:
            for field in ("universe","stocks","validated_fields","news"):
                name = f"{snapshot}/{field}.json"
                if name in source.namelist():
                    destination = root/"pending"/snapshot
                    destination.mkdir(parents=True,exist_ok=True)
                    write_json(destination/(field+".json"),json.loads(source.read(name)))
        print(f"Recovered checkpoint for {snapshot}.")

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["primary","backup","recovery","manual_snapshot"], required=True)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--drive", required=True)
    args = parser.parse_args()
    repo = os.environ["GITHUB_REPOSITORY"]
    check_archive(repo)
    now = datetime.now(timezone.utc)
    day = trading_date(now)
    if calendars.get_calendar("NYSE").schedule(start_date=day,end_date=day).empty:
        print(f"Market closed for {day}.")
        return
    month = day.replace(day=1)
    root = args.root
    root.mkdir(parents=True,exist_ok=True)
    summary = Path(os.environ["GITHUB_STEP_SUMMARY"]) if os.environ.get("GITHUB_STEP_SUMMARY") else None
    previous = restore(repo, month, root)
    snapshot = f"{day.isoformat()}-manual-{os.environ['GITHUB_RUN_ID']}" if args.mode=="manual_snapshot" else day.isoformat()
    history = read_json(previous/"run_history.json") if previous else {}
    if snapshot in history:
        print(f"Already saved {snapshot}; skipping collection.")
        deliver(repo, month, previous, args.drive, summary)
        return
    earlier = month - timedelta(days=1)
    while earlier >= day-timedelta(days=90):
        restore(repo, earlier.replace(day=1), root, supplemental_only=True)
        earlier = earlier.replace(day=1)-timedelta(days=1)
    resume_checkpoint(repo, snapshot, root)
    done = str(root/"runs"/f"{snapshot}.json")
    config = argparse.Namespace(remote=str(root), mode=args.mode, summary=summary, archive_repo=repo, github_native=True)
    begin(config, now, day, month, snapshot, done)
    pointer = read_json(root/month.strftime("%Y-%m")/"current.json")
    bundle = root/month.strftime("%Y-%m")/"revisions"/pointer["revision"]
    deliver(repo, month, bundle, args.drive, summary)


if __name__ == "__main__":
    main()
