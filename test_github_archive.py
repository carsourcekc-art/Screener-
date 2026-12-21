import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from archive_github import archive_bundle, check_archive
from monthly import CAP_GROUPS, file_hash


class ArchiveTest(unittest.TestCase):
    def test_public_repo_refused(self):
        with patch("archive_github.gh", return_value='{"isPrivate":false}') as client:
            with self.assertRaisesRegex(RuntimeError, "private archive"):
                check_archive("example/archive")
            self.assertEqual(client.call_count, 1)

    def test_upload_matches_and_idempotently_reuses_release(self):
        with TemporaryDirectory() as temporary:
            bundle = Path(temporary)
            month = "2026_12"
            files = {}
            for group in CAP_GROUPS:
                path = bundle / f"{month}_{group}.parquet"
                path.write_bytes(f"test payload {group}".encode())
                files[group] = {"parquet_sha256": file_hash(path)}
            (bundle / "manifest.json").write_text(json.dumps({"month": month, "files": files}))
            uploads = {}
            release = {"url":"https://github.com/example/archive/releases/tag/test", "body":"", "assets":[]}

            def transport(*args, missing=False):
                if args[:2] == ("repo", "view"):
                    return '{"isPrivate":true}'
                if args[:2] == ("release", "view"):
                    return None if missing and not release["body"] else json.dumps(release)
                if args[:2] == ("release", "create"):
                    release["body"] = "pending"
                if args[:2] == ("release", "upload"):
                    path = Path(args[3])
                    uploads[path.name] = path.read_bytes()
                    release["assets"].append({"name":path.name})
                if args[:2] == ("release", "download"):
                    name = args[args.index("--pattern") + 1]
                    output = Path(args[args.index("--output") + 1])
                    output.write_bytes(uploads[name])
                if args[:2] == ("release", "edit"):
                    release["body"] = args[args.index("--notes") + 1]
                return ""

            with patch("archive_github.gh", side_effect=transport) as client:
                first = archive_bundle(bundle, "example/archive")
                self.assertEqual(first, archive_bundle(bundle, "example/archive"))
                self.assertEqual(sum(call.args[:2] == ("release", "upload") for call in client.call_args_list), 3)
                with patch.dict(uploads, {first["assets"]["Nano_Mid"]: b"corrupt"}):
                    with self.assertRaisesRegex(RuntimeError, "readback failed"):
                        archive_bundle(bundle, "example/archive")
