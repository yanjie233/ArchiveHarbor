import io
import os
import stat
import tarfile
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import patch

from app.archive import (
    ArchiveLimitError,
    UnsafeArchiveError,
    extract_archive,
    probe_archive,
    probe_archive_size,
)


class ArchiveTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)

    def tearDown(self):
        self.temp.cleanup()

    def _zip(self, name, entries):
        path = self.root / name
        with zipfile.ZipFile(path, "w") as bundle:
            for entry_name, content in entries:
                bundle.writestr(entry_name, content)
        return path

    def test_extract_zip_and_probe(self):
        archive = self._zip("ok.zip", [("folder/hello.txt", b"hello"), ("empty/", b"")])
        info = probe_archive(archive)
        self.assertEqual(info.format, "zip")
        self.assertEqual(info.entry_count, 2)
        self.assertEqual(info.uncompressed_bytes, 5)
        self.assertEqual(probe_archive_size(archive), archive.stat().st_size)

        result = extract_archive(archive, self.root / "out")
        self.assertEqual(result.extracted_bytes, 5)
        self.assertEqual((result.destination / "folder" / "hello.txt").read_bytes(), b"hello")
        self.assertTrue((result.destination / "empty").is_dir())

    def test_reject_zip_traversal_and_leave_no_output(self):
        archive = self._zip("bad.zip", [("../outside.txt", b"bad")])
        with self.assertRaises(UnsafeArchiveError):
            extract_archive(archive, self.root / "out")
        self.assertFalse((self.root / "outside.txt").exists())
        self.assertFalse((self.root / "out").exists())

    def test_reject_zip_symlink(self):
        archive = self.root / "link.zip"
        with zipfile.ZipFile(archive, "w") as bundle:
            info = zipfile.ZipInfo("link")
            info.create_system = 3
            info.external_attr = (stat.S_IFLNK | 0o777) << 16
            bundle.writestr(info, "../../target")
        with self.assertRaises(UnsafeArchiveError):
            extract_archive(archive, self.root / "out")

    def _tar(self, filename, members):
        archive = self.root / filename
        with tarfile.open(archive, "w:gz") as bundle:
            for member, data in members:
                bundle.addfile(member, io.BytesIO(data) if data is not None else None)
        return archive

    def test_extract_tar_gz(self):
        member = tarfile.TarInfo("docs/readme.txt")
        member.size = 4
        archive = self._tar("ok.tar.gz", [(member, b"data")])
        result = extract_archive(archive, self.root / "untar")
        self.assertEqual(result.format, "tar.gz")
        self.assertEqual((result.destination / "docs/readme.txt").read_bytes(), b"data")

    def test_reject_tar_symlink(self):
        link = tarfile.TarInfo("link")
        link.type = tarfile.SYMTYPE
        link.linkname = "../../outside"
        archive = self._tar("link.tar.gz", [(link, None)])
        with self.assertRaises(UnsafeArchiveError):
            extract_archive(archive, self.root / "out")

    def test_limits_enforced(self):
        archive = self._zip("large.zip", [("a.txt", b"12345"), ("b.txt", b"x")])
        with self.assertRaises(ArchiveLimitError):
            extract_archive(archive, self.root / "too-large", max_extracted_bytes=4)
        with self.assertRaises(ArchiveLimitError):
            extract_archive(archive, self.root / "too-many", max_entries=1)
        self.assertFalse((self.root / "too-large").exists())
        self.assertFalse((self.root / "too-many").exists())

    def test_deflate64_zip_is_routed_to_external_decoder(self):
        archive = self.root / "deflate64.zip"
        with zipfile.ZipFile(archive, "w", compression=zipfile.ZIP_STORED) as bundle:
            bundle.writestr("payload.txt", b"data")
        with zipfile.ZipFile(archive) as bundle:
            info = bundle.getinfo("payload.txt")
        raw = bytearray(archive.read_bytes())
        raw[info.header_offset + 8:info.header_offset + 10] = (9).to_bytes(2, "little")
        offset = 0
        while True:
            index = raw.find(b"PK\\x01\\x02", offset)
            if index < 0:
                break
            raw[index + 10:index + 12] = (9).to_bytes(2, "little")
            offset = index + 4
        archive.write_bytes(raw)
        self.assertEqual(probe_archive(archive).format, "zip-external")

    def test_encrypted_zip_is_routed_to_external_decoder(self):
        archive = self._zip("encrypted.zip", [("payload.txt", b"data")])
        with zipfile.ZipFile(archive) as bundle:
            info = bundle.getinfo("payload.txt")
        with archive.open("r+b") as stream:
            stream.seek(info.header_offset + 6)
            stream.write((1).to_bytes(2, "little"))
        self.assertEqual(probe_archive(archive).format, "zip-external")

    def test_central_directory_deflate64_routes_to_external_decoder(self):
        archive = self._zip("central-deflate64.zip", [("payload.txt", b"data")])
        raw = bytearray(archive.read_bytes())
        offset = 0
        found = False
        while True:
            index = raw.find(b"PK\x01\x02", offset)
            if index < 0:
                break
            raw[index + 10:index + 12] = (9).to_bytes(2, "little")
            offset = index + 4
            found = True
        self.assertTrue(found)
        archive.write_bytes(raw)
        self.assertEqual(probe_archive(archive).format, "zip-external")

    def test_optional_7z_extract_uses_tool_and_checks_output(self):
        from app.archive import _extract_external

        archive = self.root / "mock.7z"
        archive.write_bytes(b"7z\xbc\xaf'\x1c\x00\x00")
        staging = self.root / "stage"
        staging.mkdir()
        listing = """Path = mock.7z
Type = 7z
Physical Size = 100
----------
Path = inner/data.txt
Size = 4
Folder = -
Attributes = A
Encrypted = -
"""
        calls = []

        def run(args, **kwargs):
            calls.append(args)
            if args[1] == "l":
                return type("Completed", (), {"returncode": 0, "stdout": listing, "stderr": ""})()
            output = staging / "inner"
            output.mkdir()
            (output / "data.txt").write_bytes(b"data")
            return type("Completed", (), {"returncode": 0, "stdout": "", "stderr": ""})()

        with patch("app.archive.shutil.which", side_effect=lambda name: "/fake/7zz" if name == "7zz" else None), patch(
            "app.archive.subprocess.run", side_effect=run
        ):
            count, size = _extract_external(
                archive,
                "7z",
                staging,
                max_extracted_bytes=100,
                max_entries=5,
                timeout=2,
            )
        self.assertEqual((count, size), (2, 4))
        self.assertEqual((staging / "inner" / "data.txt").read_bytes(), b"data")
        self.assertEqual(len(calls), 2)

    def test_7z_password_required_is_classified(self):
        from app.archive import PasswordRequiredError, _extract_external

        archive = self.root / "encrypted.7z"
        archive.write_bytes(b"7z\xbc\xaf'\x1c\x00\x00")
        staging = self.root / "stage"
        staging.mkdir()
        listing = """Path = encrypted.7z
Type = 7z
----------
Path = secret.txt
Size = 7
Folder = -
Encrypted = +
"""
        with patch("app.archive.shutil.which", return_value="/fake/7z"), patch(
            "app.archive.subprocess.run",
            return_value=type("Completed", (), {"returncode": 0, "stdout": listing, "stderr": ""})(),
        ):
            with self.assertRaises(PasswordRequiredError):
                _extract_external(
                    archive,
                    "7z",
                    staging,
                    max_extracted_bytes=100,
                    max_entries=5,
                    timeout=2,
                )

    def test_external_tool_output_symlink_is_rejected(self):
        from app.archive import _validate_external_tree

        root = self.root / "stage"
        root.mkdir()
        (root / "link").symlink_to(self.root / "outside")
        from app.archive import UnsafeArchiveError

        with self.assertRaises(UnsafeArchiveError):
            _validate_external_tree(root, max_extracted_bytes=100, max_entries=5)

    def test_external_password_is_forwarded_without_shell_interpolation(self):
        from app.archive import _extract_external

        archive = self.root / "protected.7z"
        archive.write_bytes(b"7z\xbc\xaf'\x1c\x00\x00")
        staging = self.root / "stage-password"
        staging.mkdir()
        listing = """Path = protected.7z
Type = 7z
----------
Path = secret.txt
Size = 1
Folder = -
Encrypted = +
"""
        calls = []

        def run(args, **kwargs):
            calls.append(args)
            if args[1] == "l":
                return type("Completed", (), {"returncode": 0, "stdout": listing, "stderr": ""})()
            (staging / "secret.txt").write_bytes(b"x")
            return type("Completed", (), {"returncode": 0, "stdout": "", "stderr": ""})()

        with patch("app.archive.shutil.which", return_value="/fake/7z"), patch(
            "app.archive.subprocess.run", side_effect=run
        ):
            result = _extract_external(
                archive,
                "7z",
                staging,
                max_extracted_bytes=100,
                max_entries=5,
                timeout=2,
                password="p;ass word",
            )
        self.assertEqual(result, (1, 1))
        self.assertIn("-pp;ass word", calls[1])


if __name__ == "__main__":
    unittest.main()
