"""Verify the frozen identity on the linked release executable, not the build script."""

import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import unittest

from harness import BINARIES, REPO_ROOT


class VersionContract(unittest.TestCase):
    def test_frozen_cli_git_identity_and_elf_record(self):
        name = "tree"
        binary = BINARIES[name]()
        git = ["git", "-C", str(REPO_ROOT)]
        sha = subprocess.check_output([*git, "rev-parse", "HEAD"], text=True).strip()
        count = subprocess.check_output([*git, "rev-list", "--count", sha], text=True).strip()
        epoch = (REPO_ROOT / "APP-VERSION").read_text().strip()
        with tempfile.TemporaryDirectory() as tmp:
            # No repository in the working directory and no accessible Git or Python.
            def output(flag):
                result = subprocess.run(
                    [binary, flag], cwd=tmp, env={"HOME": tmp, "PATH": "", "LC_ALL": "C"},
                    capture_output=True, text=True, check=True, timeout=5,
                )
                self.assertEqual(result.stderr, "")
                return result.stdout

            line = output("--version")
            self.assertRegex(line, rf"^{name} {re.escape(epoch)}\.{count}-(?:0|[1-9][0-9]*)\n\Z")
            self.assertEqual(output("-V"), line)
            version = line.rstrip("\n").split(" ")[1]
            info = json.loads(output("--build-info"))
            self.assertEqual((info["package"], info["version"], info["git_sha"]), (name, version, sha))
            self.assertIsInstance(info["git_dirty"], bool)

            # Supplying a separate output ELF prevents objcopy from touching the binary.
            record = Path(tmp) / "metadata"
            subprocess.run(
                [os.environ.get("OBJCOPY", "objcopy"), "--dump-section",
                 f".program_metadata={record}", binary, Path(tmp) / "copy.elf"],
                check=True, capture_output=True, timeout=15,
            )
            self.assertEqual(record.read_bytes(), f"PROGRAM-METADATA-V1\n{name}\n{version}\nnone\n".encode())
