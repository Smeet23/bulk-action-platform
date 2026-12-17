"""The repository's git hooks are part of the workflow, so they are tested too."""

import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
COMMIT_MSG = ROOT / ".githooks" / "commit-msg"
CI_LOCAL = ROOT / "scripts" / "ci-local.sh"


def run_commit_msg(tmp_path: Path, message: str) -> subprocess.CompletedProcess:
    msg = tmp_path / "COMMIT_EDITMSG"
    msg.write_text(message)
    # cwd outside any repo: no hooks.chainDir, so only this hook's rules apply
    return subprocess.run([str(COMMIT_MSG), str(msg)], cwd=tmp_path, capture_output=True, text=True)


@pytest.mark.parametrize(
    "message",
    [
        "feat: add bulk delete action",
        "fix(api): reject empty filters",
        "refactor!: rename the handler interface",
        "chore: bump deps\n\nLonger body explaining why.",
        "# a comment line git leaves in\ntest: reproduce stuck plan jobs",
        "Merge branch 'main' into fix/x",
        "fixup! fix: reject empty filters",
    ],
)
def test_commit_msg_accepts(tmp_path, message):
    assert run_commit_msg(tmp_path, message).returncode == 0


@pytest.mark.parametrize(
    "message",
    [
        "Add bulk delete",
        "feature: add bulk delete",
        "fix:missing space",
        "fix(API): uppercase scope",
        "feat: " + "x" * 70,
        "",
    ],
)
def test_commit_msg_rejects(tmp_path, message):
    result = run_commit_msg(tmp_path, message)
    assert result.returncode == 1
    assert "commit-msg:" in result.stderr


def test_pre_push_refuses_main():
    zero = "0" * 40
    sha = subprocess.run(["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True).stdout
    refs = f"refs/heads/topic {sha.strip()} refs/heads/main {zero}\n"
    result = subprocess.run(
        [str(CI_LOCAL), "--hook"], cwd=ROOT, input=refs, capture_output=True, text=True
    )
    assert result.returncode == 1
    assert "pushing to main is not allowed" in result.stderr
