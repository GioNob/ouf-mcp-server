"""Offline gh simulation for D-130 and D-080."""
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch
import zipfile

import asset

SHA = "a" * 40
IMAGE = "sha256:" + "b" * 64
TAG = "predecessor/mcp-aaaaaaa"
NAME = "acquisition-mcp-image-42"


def fixture(commit=SHA, image=IMAGE):
    files = {"source-commit.txt": commit.encode(), "image-id.txt": image.encode(),
             "image.tar.gz": b"image", "capabilities.json": b"{}",
             "image-config.json": json.dumps([{"Id": IMAGE}]).encode()}
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as archive:
        for name, data in files.items():
            archive.writestr(name, data)
        archive.writestr("SHA256SUMS", "".join(
            f"{hashlib.sha256(data).hexdigest()}  {name}\n" for name, data in files.items()))
    return buf.getvalue()


class AssetTest(unittest.TestCase):
    def setUp(self):
        self.work = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.dest = self.work / "download.zip"
        self.enterContext(patch.dict(os.environ, GITHUB_REPOSITORY="owner/repo",
                                     GITHUB_EVENT_NAME="push", GITHUB_REF="refs/heads/main",
                                     SOURCE_SHA=SHA, RUN_ID="42", PREDECESSOR_RELEASE_TAG=TAG,
                                     PREDECESSOR_RELEASE_ASSET=NAME + ".zip",
                                     PREDECESSOR_ARTIFACT_ID="7",
                                     GITHUB_STEP_SUMMARY=str(self.work / "summary")))
        self.data = fixture()
        self.meta = dict(id=7, name=NAME, expired=False,
                         digest="sha256:" + hashlib.sha256(self.data).hexdigest(),
                         workflow_run=dict(id=42, head_sha=SHA, head_branch="main"))
        self.info = self.ref = self.remote = None
        self.commands = []
        self.corrupt = False
        self.enterContext(patch("subprocess.run", side_effect=self.gh))

    def gh(self, cmd, **kwargs):
        self.assertEqual(cmd[0], "gh")
        if cmd[1] == "api":
            path = cmd[2].removeprefix("repos/owner/repo/")
            if path == "actions/artifacts/7/zip":
                self.commands.append("actions")
                kwargs["stdout"].write(self.data)
                return subprocess.CompletedProcess(cmd, 0)
            response = {
                f"actions/runs/42/artifacts?name={NAME}": dict(total_count=1, artifacts=[self.meta]),
                f"git/ref/tags/{TAG}": self.ref,
                f"releases/tags/{TAG}": self.info,
            }[path]
            if response is None:
                return subprocess.CompletedProcess(cmd, 1, stderr=b"gh: Not Found (HTTP 404)")
            return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(response).encode())
        self.assertEqual(cmd[1], "release")
        self.assertEqual(cmd[3], TAG)
        self.assertEqual(cmd[-2:], ["-R", "owner/repo"])
        self.commands.append(cmd[2])
        if cmd[2] == "create":
            self.assertIn("--latest=false", cmd)
            self.assertIn("--prerelease", cmd)
            self.assertEqual(cmd[cmd.index("--target") + 1], SHA)
            self.assertIn(IMAGE, cmd[cmd.index("--notes") + 1])
            self.ref = {"object": {"sha": SHA}}
            self.info = dict(prerelease=True, draft=False, assets=[])
        elif cmd[2] == "upload":
            self.assertNotIn("--clobber", cmd)
            self.remote = Path(cmd[4]).read_bytes()
            self.info["assets"].append({"name": Path(cmd[4]).name})
        else:
            self.assertEqual(cmd[2], "download")
            self.assertEqual(cmd[cmd.index("--pattern") + 1], NAME + ".zip")
            if self.remote is None:
                raise subprocess.CalledProcessError(1, cmd)
            Path(cmd[cmd.index("--output") + 1]).write_bytes(
                b"corrupt" if self.corrupt else self.remote)

    def test_publish_readback_and_repeat(self):
        asset.publish(self.work)
        self.assertEqual(self.remote, self.data)
        self.assertEqual(self.commands, ["actions", "create", "upload", "download"])
        self.commands.clear()
        with tempfile.TemporaryDirectory() as work:
            asset.publish(Path(work))
        self.assertEqual(self.commands, ["actions", "download"])

    def test_collision(self):
        self.info = dict(prerelease=True, draft=False, assets=[{"name": NAME + ".zip"}])
        self.ref = {"object": {"sha": SHA}}
        self.remote = b"other"
        with self.assertRaisesRegex(SystemExit, "SHA-256"):
            asset.publish(self.work)
        self.assertEqual(self.commands, ["actions", "download"])

    def test_bad_readback(self):
        self.corrupt = True
        with self.assertRaisesRegex(SystemExit, "readback.zip"):
            asset.publish(self.work)

    def test_reject_invalid_metadata(self):
        for change in [dict(expired=True), dict(digest=None), dict(digest="0" * 64),
                       dict(workflow_run=dict(id=43))]:
            with self.subTest(change=change), patch.dict(self.meta, change), self.assertRaises(SystemExit):
                asset.publish(self.work)
        self.assertEqual(self.commands, ["actions"])

    def test_invalid_identity_with_valid_digest(self):
        for self.data in [fixture(commit="c" * 40), fixture(image="sha256:" + "d" * 64)]:
            self.meta["digest"] = "sha256:" + hashlib.sha256(self.data).hexdigest()
            with tempfile.TemporaryDirectory() as work, self.assertRaises(SystemExit):
                asset.publish(Path(work))
        self.assertEqual(self.commands, ["actions", "actions"])

    def test_release_required_on_pr_and_non_main_push(self):
        for event, ref in [("pull_request", "refs/pull/159/merge"), ("push", "refs/heads/topic")]:
            with self.subTest(event=event), patch.dict(os.environ, GITHUB_EVENT_NAME=event,
                                                       GITHUB_REF=ref), patch.object(asset, "api") as api:
                self.commands.clear()
                with self.assertRaises(subprocess.CalledProcessError):
                    asset.download(self.dest)
                api.assert_not_called()
                self.assertEqual(self.commands, ["download"])

    @patch.dict(os.environ, GITHUB_EVENT_NAME="workflow_dispatch", GITHUB_REF="refs/heads/topic")
    def test_dispatch_allows_actions(self):
        asset.download(self.dest)
        self.assertEqual(self.dest.read_bytes(), self.data)
        self.assertEqual(self.commands, ["actions"])

    def test_missing_release_or_asset_on_main_push(self):
        for self.info in [None, dict(prerelease=True, draft=False, assets=[])]:
            asset.download(self.dest)
            self.assertEqual(self.dest.read_bytes(), self.data)
            self.dest.unlink()
        self.assertEqual(self.commands, ["actions", "actions"])

    def test_download_failure_never_falls_back(self):
        self.info = dict(prerelease=True, draft=False, assets=[{"name": NAME + ".zip"}])
        with self.assertRaises(subprocess.CalledProcessError):
            asset.download(self.dest)
        self.remote = self.data
        asset.download(self.dest)
        self.assertEqual(self.dest.read_bytes(), self.remote)
        self.assertEqual(self.commands, ["download", "download"])


if __name__ == "__main__":
    unittest.main()
