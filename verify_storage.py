"""Verify GitHub Actions can write both private destinations without a market capture."""
import argparse
from pathlib import Path
import re
import tempfile

from archive_github import check_archive, gh
from publish import rclone

PROBE_BYTES = b"verification\n1\n"


def verify(remote, repo, run_id):
    if not re.fullmatch(r"\d+", run_id):
        raise ValueError("A GitHub numeric run ID is required")
    check_archive(repo)
    tag = f"tradingview-storage-check-{run_id}"
    rclone_path = f"{remote}/_checks/{run_id}.csv"
    with tempfile.TemporaryDirectory() as temporary:
        fixture = Path(temporary) / "storage_check.csv"
        downloaded = Path(temporary) / "readback.csv"
        fixture.write_bytes(PROBE_BYTES)
        rclone("copyto", fixture, rclone_path)
        try:
            if rclone("cat", rclone_path).stdout != PROBE_BYTES:
                raise RuntimeError("Google Drive readback mismatch")
        finally:
            rclone("deletefile", rclone_path)
        gh("release", "create", tag, fixture, "--repo", repo, "--title", "Temporary screener storage check",
           "--notes", "Synthetic verification fixture", "--latest=false")
        try:
            gh("release", "download", tag, "--repo", repo, "--pattern", fixture.name, "--output", downloaded)
            if downloaded.read_bytes() != PROBE_BYTES:
                raise RuntimeError("Private GitHub readback mismatch")
        finally:
            gh("release", "delete", tag, "--repo", repo, "--cleanup-tag", "--yes")
    print("The runner wrote and verified both destinations, then removed its temporary data.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--remote", required=True)
    parser.add_argument("--archive-repo", required=True)
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args()
    verify(args.remote, args.archive_repo, args.run_id)


if __name__ == "__main__":
    main()
