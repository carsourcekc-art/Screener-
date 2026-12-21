"""Prepare a validated monthly bundle from one already collected stock snapshot."""

import argparse
import csv
import hashlib
import json
import re
import tempfile
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pyarrow as pa
from pyarrow import csv as arrow_csv, parquet


CAP_GROUPS = {
    "Nano_Mid": {"nano", "micro", "small", "mid"},
    "Large_Mega": {"large", "mega"},
    "Unresolved": {"", "unresolved"},
}
KEY_FIELDS = ("trading_date", "snapshot_id", "security_id")
REQUIRED_FIELDS = (*KEY_FIELDS, "collected_at", "market_cap_category")
CENTRAL = ZoneInfo("America/Chicago")


def trading_date(started_at):
    if started_at.utcoffset() is None:
        raise ValueError("Run start time must include a timezone")
    central = started_at.astimezone(CENTRAL)
    return central.date() - timedelta(days=central.hour < 6)


def load_schema(path):
    column_types = json.loads(Path(path).read_text(encoding="utf-8"))
    types = {}
    for name, kind in column_types.items():
        decimal = re.fullmatch(r"decimal128\((\d+),(\d+)\)", kind)
        types[name] = (
            pa.decimal128(*map(int, decimal.groups())) if decimal else pa.type_for_alias(kind)
        )
    if any(types.get(name) != pa.string() for name in REQUIRED_FIELDS):
        raise ValueError("The archive identity, collection time, and cap category columns must be strings")
    return types


def read_rows(path, fields):
    with Path(path).open(encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source, strict=True)
        if reader.fieldnames != fields:
            raise ValueError(f"Unexpected columns or column order in {Path(path).name}")
        for row in reader:
            if None in row or None in row.values():
                raise ValueError(f"Invalid row width near line {reader.line_num} in {Path(path).name}")
            yield row


def read_month(path, month, types):
    manifest = json.loads((path / "manifest.json").read_text(encoding="utf-8"))
    if manifest.get("month") != month or manifest.get("files", {}).keys() != CAP_GROUPS.keys():
        raise ValueError("Previous monthly manifest does not match the requested month and file groups")
    if manifest.get("schema") != schema_signature(types):
        raise ValueError("Previous monthly bundle uses a different schema")
    previous = {}
    for group, entry in manifest["files"].items():
        csv_path = path / f"{month}_{group}.csv"
        parquet_path = csv_path.with_suffix(".parquet")
        if file_hash(csv_path) != entry["csv_sha256"] or file_hash(parquet_path) != entry["parquet_sha256"]:
            raise ValueError(f"Previous monthly files failed checksum verification for {group}")
        rows = read_rows(csv_path, list(types))
        count = 0
        for row in rows:
            if row["market_cap_category"].strip().casefold() not in CAP_GROUPS[group]:
                raise ValueError(f"Previous monthly CSV contains a stock in the wrong cap group: {group}")
            add_row(previous, row, month, allow_replay=False)
            count += 1
        if count != entry["rows"]:
            raise ValueError(f"Previous monthly row count failed verification for {group}")
    return previous


def add_row(records, row, month, *, allow_replay):
    session = date.fromisoformat(row["trading_date"])
    if row["trading_date"] != session.isoformat() or session.strftime("%Y_%m") != month:
        raise ValueError("Stock row has a trading date outside the target month")
    collected_at = datetime.fromisoformat(row["collected_at"])
    if collected_at.utcoffset() is None:
        raise ValueError("Collection timestamps must include a timezone")
    key = tuple(row[name] for name in KEY_FIELDS)
    if not all(value.strip() for value in key):
        raise ValueError("Trading date, snapshot ID and security ID are required")
    if key in records and (not allow_replay or records[key] != row):
        raise ValueError(f"Duplicate or conflicting stock snapshot: {key}")
    records[key] = row


def file_hash(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def schema_signature(types):
    return [[name, str(kind)] for name, kind in types.items()]


def write_group(path, rows, types):
    with path.open("w", encoding="utf-8", newline="") as target:
        writer = csv.DictWriter(target, fieldnames=list(types), lineterminator="\r\n")
        writer.writeheader()
        writer.writerows(rows)
    table = arrow_csv.read_csv(
        path, convert_options=arrow_csv.ConvertOptions(
            column_types=types, strings_can_be_null=False, null_values=[""]
        )
    )
    if table.num_rows != len(rows):
        raise ValueError(f"CSV readback row count differs for {path.name}")
    parquet_path = path.with_suffix(".parquet")
    parquet.write_table(table, parquet_path, compression="zstd")
    if not parquet.read_table(parquet_path).equals(table, check_metadata=True):
        raise ValueError(f"CSV and Parquet differ for {path.name}")
    return {"rows": table.num_rows, "csv_sha256": file_hash(path), "parquet_sha256": file_hash(parquet_path)}


def prepare_month(snapshot, expected_ids, types, output, previous=None):
    """Stage all matching files and return the manifest for the publisher."""
    output = Path(output)
    if output.exists():
        raise FileExistsError(output)
    expected_ids = set(expected_ids)
    if not expected_ids or any(not isinstance(item, str) or not item.strip() for item in expected_ids):
        raise ValueError("A nonempty list of eligible security IDs is required")
    incoming = list(read_rows(snapshot, list(types)))
    if not incoming:
        raise ValueError("The input snapshot is empty")
    session = incoming[0]["trading_date"]
    snapshot_id = incoming[0]["snapshot_id"]
    if any((row["trading_date"], row["snapshot_id"]) != (session, snapshot_id) for row in incoming):
        raise ValueError("Input must have exactly one trading date and snapshot ID")
    received_ids = {row["security_id"] for row in incoming}
    if received_ids != expected_ids or len(received_ids) != len(incoming):
        missing = len(expected_ids - received_ids)
        extra = len(received_ids - expected_ids)
        raise ValueError(f"Incomplete or invalid snapshot: {missing} missing, {extra} unexpected, "
                         f"{len(incoming) - len(received_ids)} duplicate securities")
    month = date.fromisoformat(session).strftime("%Y_%m")
    records = read_month(Path(previous), month, types) if previous else {}
    if previous and snapshot_id in {key[1] for key in records if key[0] != session}:
        raise ValueError("Snapshot ID was already used for a different trading date")
    earlier_ids = {key[2] for key in records if key[:2] == (session, snapshot_id)}
    if earlier_ids and earlier_ids != received_ids:
        raise ValueError("A replay must match the original snapshot's security universe")
    for row in incoming:
        add_row(records, row, month, allow_replay=True)

    groups = {group: [] for group in CAP_GROUPS}
    for row in records.values():
        category = row["market_cap_category"].strip().casefold()
        for group, categories in CAP_GROUPS.items():
            if category in categories:
                groups[group].append(row)
                break
        else:
            raise ValueError(f"Unknown market cap category: {category}")

    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=output.parent) as temporary:
        stage = Path(temporary) / "bundle"
        stage.mkdir()
        files = {group: write_group(stage / f"{month}_{group}.csv", rows, types) for group, rows in groups.items()}
        manifest = {"month": month, "trading_date": session, "snapshot_id": snapshot_id,
                    "schema": schema_signature(types), "files": files}
        (stage / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
        stage.rename(output)
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot", required=True, type=Path)
    parser.add_argument("--expected-ids", required=True, type=Path)
    parser.add_argument("--schema", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--previous", type=Path)
    args = parser.parse_args()
    expected = json.loads(args.expected_ids.read_text(encoding="utf-8"))
    if not isinstance(expected, list):
        parser.error("Expected security IDs must be a JSON array")
    manifest = prepare_month(args.snapshot, expected, load_schema(args.schema), args.output, args.previous)
    print(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    main()
