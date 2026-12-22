"""Publish a validated stock bundle, using rclone with a configured private destination."""

import argparse
import json
import re
import subprocess
import tempfile
from pathlib import Path

from monthly import CAP_GROUPS, file_hash


def rclone(*args):
    return subprocess.run(["rclone", *map(str, args)], check=True, capture_output=True, timeout=700)


def publish(bundle, remote):
    """Expose a complete generation after readback. Call under the month's write lock."""
    bundle = Path(bundle)
    manifest_path = bundle / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    month = manifest["month"]
    if not re.fullmatch(r"\d{4}_(?:0[1-9]|1[0-2])", month) or manifest["files"].keys() != CAP_GROUPS.keys():
        raise ValueError("Invalid monthly bundle manifest")
    expected_files = {"manifest.json"}
    for group, entry in manifest["files"].items():
        for extension in ("csv", "parquet"):
            name = f"{month}_{group}.{extension}"
            expected_files.add(name)
            if file_hash(bundle / name) != entry[f"{extension}_sha256"]:
                raise ValueError(f"Checksum mismatch for {name}")
    supplemental = manifest.get("supplemental", {})
    if set(supplemental) - {"news.json", "news_coverage.json", "regular_closes.json", "run.json", "run_history.json"}:
        raise ValueError("Unexpected supplemental manifest entry")
    for name, checksum in supplemental.items():
        if file_hash(bundle / name) != checksum:
            raise ValueError(f"Checksum mismatch for {name}")
    expected_files.update(supplemental)
    if {item.name for item in bundle.iterdir()} != expected_files:
        raise ValueError("Monthly bundle contains unexpected files")

    generation = file_hash(manifest_path)
    root = f"{remote.rstrip('/')}/{month.replace('_', '-')}" if not remote.endswith(":") else (
        f"{remote}{month.replace('_', '-')}"
    )
    target = f"{root}/revisions/{generation}"
    rclone("copy", "--immutable", bundle, target)
    rclone("check", "--download", bundle, target)
    with tempfile.TemporaryDirectory() as temporary:
        pointer = Path(temporary) / "current.json"
        pointer.write_text(json.dumps({"revision": generation, "month": month}) + "\n", encoding="utf-8")
        rclone("copyto", "--ignore-times", pointer, f"{root}/current.json")
        if rclone("cat", f"{root}/current.json").stdout != pointer.read_bytes():
            raise RuntimeError("Monthly pointer did not verify after upload")
    return generation


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bundle", required=True, type=Path)
    parser.add_argument("--remote", required=True)
    args = parser.parse_args()
    print(publish(args.bundle, args.remote))


if __name__ == "__main__":
    main()
