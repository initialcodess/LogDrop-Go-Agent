"""Keeps conformance/privacy and conformance/traces identical to the Java agent's copies (the reference).

    python scripts/conformance.py check   - the files match conformance/SOURCE.json; when a Java agent checkout is
                                            found (LOGDROP_JAVA_AGENT_DIR or ../LogDrop-Java-Agent), they also match it
    python scripts/conformance.py update  - copies the files from that checkout and records their hashes
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
MANIFEST = ROOT / "conformance" / "SOURCE.json"
JAVA_DIR = Path(os.environ.get("LOGDROP_JAVA_AGENT_DIR", ROOT.parent / "LogDrop-Java-Agent")).resolve()
# The copied directories. privacy is the manifest's top level (as before); every other one is a section named after it.
DIRECTORIES = ["privacy", "traces"]


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def json_files(directory: Path) -> list[str]:
    return sorted(p.name for p in directory.iterdir() if p.suffix == ".json")


def fail(message: str) -> None:
    print(f"conformance: {message}", file=sys.stderr)
    sys.exit(1)


def section(manifest: dict, directory: str) -> dict:
    return manifest if directory == "privacy" else manifest.get(directory, {"files": {}})


def update() -> None:
    if not (JAVA_DIR / "conformance").is_dir():
        fail(f"no Java agent checkout at {JAVA_DIR} (set LOGDROP_JAVA_AGENT_DIR)")
    try:
        commit = subprocess.run(["git", "-C", str(JAVA_DIR), "rev-parse", "--short", "HEAD"], check=True,
                                capture_output=True, text=True).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        commit = "unknown"
    manifest: dict = {}
    copied = 0
    for directory in DIRECTORIES:
        java, local = JAVA_DIR / "conformance" / directory, ROOT / "conformance" / directory
        if not java.is_dir():
            fail(f"the Java agent checkout at {JAVA_DIR} has no conformance/{directory}")
        local.mkdir(exist_ok=True)
        files = {}
        for name in json_files(java):
            shutil.copyfile(java / name, local / name)
            files[name] = sha256(local / name)
        copied += len(files)
        entry = {"source": f"LogDrop-Java-Agent/conformance/{directory}", "commit": commit, "files": files}
        if directory == "privacy":
            manifest.update(entry)
        else:
            manifest[directory] = entry
    MANIFEST.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    print(f"conformance: copied {copied} files from LogDrop-Java-Agent {commit}")


def check() -> None:
    manifest = json.loads(MANIFEST.read_text(encoding="utf-8"))
    checked = 0
    for directory in DIRECTORIES:
        local, java = ROOT / "conformance" / directory, JAVA_DIR / "conformance" / directory
        recorded = section(manifest, directory)["files"]
        names = json_files(local) if local.is_dir() else []
        if names != sorted(recorded):
            fail(f"conformance/{directory} and conformance/SOURCE.json list different files; run scripts/conformance.py update")
        for name in names:
            if sha256(local / name) != recorded[name]:
                fail(f"{directory}/{name} was changed here; change the Java agent's copy first, then run scripts/conformance.py update")
        if java.is_dir():
            for name in json_files(java):
                if recorded.get(name) != sha256(java / name):
                    fail(f"{directory}/{name} differs from the Java agent checkout at {JAVA_DIR}; run scripts/conformance.py update")
        checked += len(names)
    commits = ", ".join(f"{directory} {section(manifest, directory).get('commit', 'unknown')}" for directory in DIRECTORIES)
    print(f"conformance: {checked} files match LogDrop-Java-Agent ({commits})")


if __name__ == "__main__":
    command = sys.argv[1] if len(sys.argv) > 1 else ""
    if command == "update":
        update()
    elif command == "check":
        check()
    else:
        fail("usage: conformance.py check|update")
