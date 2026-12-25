"""Exercise Spark runtime selection without starting a JVM or using the network."""

import hashlib
import io
import tarfile
import tempfile
import unittest
from pathlib import Path
from subprocess import CompletedProcess
from unittest.mock import patch

from atlas.jobs import java


class RuntimeTests(unittest.TestCase):
    def test_requires_java21_vector_module(self):
        with tempfile.TemporaryDirectory(dir=".") as tmp:
            home = Path(tmp)
            (home / "bin").mkdir()
            (home / "bin/java").touch()
            for output, expected in [
                ("java.base@21.0.8\njdk.unsupported@21.0.8", False),
                ("jdk.incubator.vector@25.0.1", False),
                ("java.base@21.0.13\njdk.incubator.vector@21.0.13", True),
            ]:
                with (
                    self.subTest(output=output),
                    patch.object(
                        java.subprocess,
                        "run",
                        return_value=CompletedProcess([], 0, output),
                    ),
                ):
                    self.assertEqual(java.compatible(home), expected)

    def test_corrupt_archive_never_published(self):
        with (
            tempfile.TemporaryDirectory(dir=".") as tmp,
            patch.object(java, "check_capacity"),
            patch.object(java, "urlopen", return_value=io.BytesIO(b"bad")),
        ):
            target = Path(tmp) / "jdk"
            with self.assertRaisesRegex(ValueError, "SHA-256 mismatch"):
                java.install(target)
            self.assertFalse(target.exists())

    def test_verified_archive_installs_once(self):
        archive = io.BytesIO()
        with tarfile.open(fileobj=archive, mode="w:gz") as tar:
            tar.addfile(tarfile.TarInfo("jdk-21.0.13.1+2/bin/java"))
        archive.seek(0)
        with (
            tempfile.TemporaryDirectory(dir=".") as tmp,
            patch.object(java, "LOCAL", Path(tmp) / "jdk"),
            patch.object(
                java, "SHA256", hashlib.sha256(archive.getvalue()).hexdigest()
            ),
            patch.object(java, "check_capacity"),
            patch.object(java, "urlopen", return_value=archive) as fetch,
            patch.object(
                java,
                "compatible",
                side_effect=lambda p: (
                    Path(tmp) in p.parents and (p / "bin/java").exists()
                ),
            ),
        ):
            self.assertEqual(java.java_home(), java.LOCAL.resolve())
            self.assertEqual(java.java_home(), java.LOCAL.resolve())
            fetch.assert_called_once()
