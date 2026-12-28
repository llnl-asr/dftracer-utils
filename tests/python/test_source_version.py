# SPDX-License-Identifier: MIT
"""The version that a build from a git checkout gets."""

import os
import shutil
import subprocess
from pathlib import Path

from . import typing_common as tc

_PYPROJECT = Path(__file__).resolve().parents[2] / "pyproject.toml"

pytestmark = tc.requires_uvx


def test_a_nightly_tag_does_not_change_the_version_of_a_source_build(tmp_path):
    fixed = ("GIT_", "SETUPTOOLS_SCM_", "VCS_VERSIONING_")
    env = {k: v for k, v in os.environ.items() if not k.startswith(fixed)}

    def run(*args):
        return subprocess.run(
            args, cwd=tmp_path, env=env, check=True, stdout=subprocess.PIPE, text=True
        ).stdout.strip()

    def git(*args):
        who = ["-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false"]
        run("git", *who, "-c", "tag.gpgsign=false", "-c", "core.hooksPath=/dev/null", *args)

    def version():
        return run("uvx", "--from", "setuptools-scm>=9", "python", "-m", "setuptools_scm")

    git("init", "-q")
    shutil.copy(_PYPROJECT, tmp_path)
    git("add", "pyproject.toml")
    git("commit", "-q", "-m", "a release")
    git("tag", "v1.2.3")
    assert version() == "1.2.3"
    git("commit", "-q", "--allow-empty", "-m", "a night")
    git("tag", "nightly-1.2.4.dev261228030023")
    assert version() == "1.2.3.post1.dev1"
    git("commit", "-q", "--allow-empty", "-m", "the next day")
    assert version() == "1.2.3.post1.dev2"
