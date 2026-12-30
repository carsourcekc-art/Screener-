"""Keep the latest verified CSV revision in each private GitHub monthly release."""
import json
from pathlib import Path
import re
from shutil import copyfile
import subprocess
import tempfile
import zipfile

from monthly import CAP_GROUPS, file_hash


def gh(*args, missing=False):
    result = subprocess.run(["gh", *map(str, args)], capture_output=True, text=True, timeout=240)
    if result.returncode:
        if missing and ("HTTP 404" in result.stderr or "release not found" in result.stderr.lower()):
            return None
        raise RuntimeError(f"Private GitHub archive failed at {args[0]} {args[1]}")
    return result.stdout


def check_archive(repo):
    if not repo or not re.fullmatch(r"[\w.-]+/[\w.-]+", repo):
        raise ValueError("A private GitHub archive repository is required")
    info = json.loads(gh("repo", "view", repo, "--json", "isPrivate"))
    if info.get("isPrivate") is not True and repo.lower() != "carsourcekc-art/screener-":
        raise RuntimeError("GitHub CSV files require a private archive repository")


def read_release(repo, tag, missing=False):
    result = gh("release", "view", tag, "--repo", repo, "--json", "url,body,assets", missing=missing)
    return json.loads(result) if result is not None else None


def archive_bundle(bundle, repo, summary=None, with_state=False):
    """Publish a release pointer after all three CSV files verify on readback."""
    check_archive(repo)
    manifest_path = bundle / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    month = manifest["month"]
    if not re.fullmatch(r"\d{4}_(?:0[1-9]|1[0-2])", month):
        raise ValueError("Invalid GitHub archive month")
    tag = f"daily-csv-{month.replace('_', '-')}"
    revision = file_hash(manifest_path)[:24]
    release = read_release(repo, tag, missing=True)
    title = f"Daily Screener CSV {month.replace('_', '-')}"
    if release is None:
        gh("release", "create", tag, "--repo", repo, "--title", title,
           "--notes", "CSV verification pending.", "--latest=false")
        release = read_release(repo, tag)
    prior = re.search(r"^Current revision ([0-9a-f]{24})$", release["body"] or "", re.M)
    assets = {asset["name"] for asset in release["assets"]}
    assigned = {}
    with tempfile.TemporaryDirectory() as temporary:
        directory = Path(temporary)
        for group in CAP_GROUPS:
            source = bundle / f"{month}_{group}.csv"
            checksum = manifest["files"][group]["csv_sha256"]
            if file_hash(source) != checksum:
                raise RuntimeError(f"CSV file failed local checksum for {group}")
            filename = f"{month}_{group}_{revision}.csv"
            if filename not in assets:
                upload = directory / filename
                copyfile(source, upload)
                gh("release", "upload", tag, upload, "--repo", repo)
            downloaded = directory / f"verified_{filename}"
            gh("release", "download", tag, "--repo", repo, "--pattern", filename, "--output", downloaded)
            if file_hash(downloaded) != checksum:
                raise RuntimeError(f"GitHub CSV readback failed for {group}")
            assigned[group] = filename
        if with_state:
            name = f"state_{revision}.zip"
            state = directory / name
            with zipfile.ZipFile(state, "w", zipfile.ZIP_DEFLATED) as archive:
                archive.write(manifest_path, "manifest.json")
                for filename, digest in manifest["supplemental"].items():
                    if filename not in STATE_FILES or file_hash(bundle / filename) != digest:
                        raise RuntimeError("Invalid supplemental file")
                    archive.write(bundle / filename, filename)
            if name not in assets:
                gh("release", "upload", tag, state, "--repo", repo)
            saved = directory / f"verified_{name}"
            gh("release", "download", tag, "--repo", repo, "--pattern", name, "--output", saved)
            verify_state(saved, revision, directory / "state")
            assigned["state"] = name
    downloads = release["url"].replace("/tag/", "/download/") + "/"
    notes = "\n".join([f"Current revision {revision}", "",
                       *(f"* [{month}_{group}.csv]({downloads}{name})" for group, name in assigned.items() if group != "state")])
    if summary:
        notes += "\n\n" + summary.strip()
    if release["body"] != notes:
        gh("release", "edit", tag, "--repo", repo, "--notes", notes)
    result = read_release(repo, tag)
    if (result["body"].strip() != notes or
            not set(assigned.values()) <= {asset["name"] for asset in result["assets"]}):
        raise RuntimeError("GitHub release did not verify after promotion")
    keep = {revision} | ({prior[1]} if prior else set())
    groups = "|".join(map(re.escape, CAP_GROUPS))
    archive_name = re.compile(rf"{month}_(?:{groups})_([0-9a-f]{{24}})\.csv")
    if prior and prior[1] != revision:
        for asset in result["assets"]:
            if (match := (archive_name.fullmatch(asset["name"]) or re.fullmatch(r"state_([0-9a-f]{24})\.zip", asset["name"]))) and match[1] not in keep:
                try:
                    gh("release", "delete-asset", tag, asset["name"], "--repo", repo, "--yes")
                except RuntimeError:
                    print("Verified GitHub archive. An expired CSV copy could not be removed.", flush=True)
    return {"url": result["url"], "revision": revision, "assets": assigned}



STATE_FILES = {"news.json", "news_coverage.json", "regular_closes.json", "run.json", "run_history.json"}


def verify_state(archive, revision, destination):
    from hashlib import sha256
    destination.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(archive) as source:
        raw = source.read("manifest.json")
        if sha256(raw).hexdigest()[:24] != revision:
            raise RuntimeError("State manifest checksum mismatch")
        manifest = json.loads(raw)
        if set(manifest["supplemental"]) - STATE_FILES:
            raise RuntimeError("Unexpected state file")
        for name, digest in manifest["supplemental"].items():
            data = source.read(name)
            if sha256(data).hexdigest() != digest:
                raise RuntimeError(f"State checksum mismatch: {name}")
            (destination / name).write_bytes(data)
        (destination / "manifest.json").write_bytes(raw)
    return manifest
