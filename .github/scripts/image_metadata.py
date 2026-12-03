"""Derive GHCR tags from the requested release version."""

import json
import os
from pathlib import Path
import re
import sys


def stable_version(version):
    number = r"(?:0|[1-9][0-9]*)"
    if len(version) <= 128 and re.fullmatch(rf"[1-9][0-9]*\.{number}\.{number}", version):
        return tuple(map(int, version.split('.')))


def metadata(repository, version, source_version):
    if not stable_version(version):
        raise ValueError("Enter a stable X.Y.Z version starting at 1.0.0 (no v prefix, at most 128 characters)")
    if version != source_version:
        raise ValueError(f"Requested version {version} differs from VERSION ({source_version})")
    image = "ghcr.io/" + repository.lower()
    return {"version": version, "tags": f"{image}:{version},{image}:latest"}


def check_existing(version, tags):
    if tags is None:  # A repository may have no tags yet.
        tags = []
    if not isinstance(tags, list) or not all(isinstance(tag, str) for tag in tags):
        raise ValueError("Invalid registry tag list")
    if version in tags:
        raise ValueError(f"GHCR tag {version} already exists and cannot be overwritten")
    newest = max(filter(None, map(stable_version, tags)), default=None)
    if newest and stable_version(version) < newest:
        raise ValueError(f"GHCR already contains a newer stable version than {version}")


if __name__ == "__main__":
    if sys.argv[1:] == ["--check-existing"]:
        check_existing(os.environ["VERSION"], json.load(sys.stdin)["Tags"])
    else:
        source_version = Path("VERSION").read_text("ascii").strip()
        result = metadata(os.environ["GITHUB_REPOSITORY"], os.environ["RELEASE_VERSION"], source_version)
        with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as stream:
            for key, value in result.items():
                print(f"{key}={value}", file=stream)
