"""D-130 storage and D-080 retrieval of the original MCP Actions ZIP."""
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import zipfile


def require(condition, message):
    if not condition:
        raise SystemExit(message)


def api(path, *, optional=False, output=None):
    endpoint = f"repos/{os.environ['GITHUB_REPOSITORY']}/{path}"
    result = subprocess.run(["gh", "api", endpoint], stdout=output or subprocess.PIPE,
                            stderr=subprocess.PIPE)
    if optional and result.returncode == 1 and b"(HTTP 404)" in result.stderr:
        return None
    require(result.returncode == 0, f"GitHub API failed for {path}")
    if output is None:
        return json.loads(result.stdout)


def release(*args):
    subprocess.run(["gh", "release", *args, "-R", os.environ["GITHUB_REPOSITORY"]], check=True)


def fetch_asset(info, tag, name, dest):
    if info is None:
        return False
    require(info["prerelease"] and not info["draft"], "Expected a published prerelease")
    if not any(asset["name"] == name for asset in info["assets"]):
        return False
    release("download", tag, "--pattern", name, "--output", str(dest))
    return True


def download(dest):
    env = os.environ
    tag = env["PREDECESSOR_RELEASE_TAG"]
    event = env.get("GITHUB_EVENT_NAME")
    if not (event == "workflow_dispatch" or
            (event == "push" and env.get("GITHUB_REF") == "refs/heads/main")):
        release("download", tag, "--pattern", env["PREDECESSOR_RELEASE_ASSET"],
                "--output", str(dest))
        return
    info = api(f"releases/tags/{tag}", optional=True)
    if fetch_asset(info, tag, env["PREDECESSOR_RELEASE_ASSET"], dest):
        source = "prerelease"
    else:
        source = "Actions"
        with dest.open("xb") as out:
            api(f"actions/artifacts/{env['PREDECESSOR_ARTIFACT_ID']}/zip", output=out)
    # The caller checks the same pinned ZIP digest and image identity for both paths.
    with open(env["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as summary:
        print(f"Predecessor ZIP source: {source}\n", file=summary)


def digest(stream):
    return hashlib.file_digest(stream, "sha256").hexdigest()


def verify(path, expected):
    with path.open("rb") as stream:
        require(digest(stream) == expected, f"{path.name}: ZIP SHA-256 mismatch")


def manifest(path, sha):
    members = {"image.tar.gz", "image-id.txt", "image-config.json",
               "source-commit.txt", "capabilities.json"}
    with zipfile.ZipFile(path) as archive:
        require(sorted(archive.namelist()) == sorted(members | {"SHA256SUMS"}),
                "Unexpected ZIP contents")
        lines = archive.read("SHA256SUMS").decode().splitlines()
        for name in members:
            with archive.open(name) as stream:
                require(f"{digest(stream)}  {name}" in lines, f"Invalid checksum for {name}")
        require(archive.read("source-commit.txt").decode().strip() == sha, "Wrong tested commit")
        image = archive.read("image-id.txt").decode().strip()
        config = json.loads(archive.read("image-config.json"))
        require(re.fullmatch(r"sha256:[0-9a-f]{64}", image) and config[0]["Id"] == image,
                "Invalid image ID")
        return image


def publish(work):
    run, sha = os.environ["RUN_ID"], os.environ["SOURCE_SHA"]
    require(re.fullmatch("[1-9][0-9]*", run) and re.fullmatch("[0-9a-f]{40}", sha),
            "Invalid run or commit")
    tag = f"predecessor/mcp-{sha[:7]}"
    name = f"acquisition-mcp-image-{run}"
    listing = api(f"actions/runs/{run}/artifacts?name={name}")
    require(listing["total_count"] == 1, "Expected exactly one governed artifact")
    artifact = listing["artifacts"][0]
    origin = artifact["workflow_run"]
    require(artifact["name"] == name and not artifact["expired"] and
            str(origin["id"]) == run and origin["head_sha"] == sha and
            origin["head_branch"] == "main", "Expired or unrelated artifact")
    expected = (artifact.get("digest") or "").removeprefix("sha256:")
    require(re.fullmatch("[0-9a-f]{64}", expected), "Missing or invalid Actions digest")
    artifact_id = artifact["id"]
    path = work / f"{name}.zip"
    with path.open("xb") as out:
        api(f"actions/artifacts/{artifact_id}/zip", output=out)
    verify(path, expected)
    image = manifest(path, sha)

    ref = f"git/ref/tags/{tag}"
    current = api(ref, optional=True)
    if current:
        require(current["object"]["sha"] == sha, "Tag collision")
    readback = work / "readback.zip"
    info = api(f"releases/tags/{tag}", optional=True)
    if info is None:
        notes = (f"Immagine predecessore conservata (D-130).\n\n- commit: {sha}\n"
                 f"- tested commit: {sha}\n- run: {run}\n- artefatto: {artifact_id} ({name})\n"
                 f"- SHA-256 zip: {expected}\n- digest Actions: {artifact['digest']}\n"
                 f"- image ID: {image}\n")
        release("create", tag, "--target", sha, "--prerelease", "--latest=false",
                "--title", tag, "--notes", notes)
    else:
        require(current, "Missing release tag")
        if fetch_asset(info, tag, path.name, readback):
            verify(readback, expected)
            print("GIA_PRESENTE", tag, expected)
            return
    require(api(ref)["object"]["sha"] == sha, "Tag collision")
    release("upload", tag, str(path))
    release("download", tag, "--pattern", path.name, "--output", str(readback))
    # Byte equality also verifies the previously checked manifest and image ID.
    verify(readback, expected)
    print("CONSERVATO", tag, path.name, expected)


if __name__ == "__main__":
    if sys.argv[1:] == ["publish"]:
        with tempfile.TemporaryDirectory() as directory:
            publish(Path(directory))
    elif len(sys.argv) == 3 and sys.argv[1] == "download":
        download(Path(sys.argv[2]))
    else:
        sys.exit("usage: asset.py publish | download DEST")
