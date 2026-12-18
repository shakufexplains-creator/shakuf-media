"""Change the channel's public media repo safely: one squash commit per change, lease-checked.

Used by scripts/media_host.py and scripts/cloud_queue.py on the laptop, and by cloud/ops on
GitHub Actions (the same file is copied into the repo's ops/ folder by `cloud_queue.py sync-code`).

Every change follows the same steps:
  1. read the branch tip on the remote (git ls-remote);
  2. fetch it and reset the clone to it, then clean untracked files;
  3. apply the change to the clone's working tree (apply(clone) returns False for "nothing to do");
  4. git add -A, write-tree, commit-tree with NO parent, so history never grows (videos are 20-40 MB);
  5. push with --force-with-lease on the tip read in step 1.
A rejected push means someone else pushed first: the whole change is re-applied on the new tip,
up to ATTEMPTS tries. Nothing is ever lost because every change starts from the current tree.
Standard library only.
"""

from __future__ import annotations

import os
import subprocess
from pathlib import Path
from typing import Callable, Sequence

BRANCH = "main"
ATTEMPTS = 3
ACTIONS_AUTHOR = {
    "GIT_AUTHOR_NAME": "shakuf-publisher",
    "GIT_AUTHOR_EMAIL": "shakuf-publisher@users.noreply.github.com",
    "GIT_COMMITTER_NAME": "shakuf-publisher",
    "GIT_COMMITTER_EMAIL": "shakuf-publisher@users.noreply.github.com",
}

Runner = Callable[[list, Path, "dict | None"], subprocess.CompletedProcess]
Apply = Callable[[Path], bool]


class TreeError(Exception):
    """A git step failed, or the push was rejected on every attempt."""


def process_runner(args: list, cwd: Path, extra_env: dict | None = None) -> subprocess.CompletedProcess:
    """Run a command with extra environment variables; output captured as UTF-8 text."""
    env = dict(os.environ)
    env.update(extra_env or {})
    return subprocess.run(
        args, cwd=cwd, env=env, capture_output=True, text=True,
        encoding="utf-8", errors="replace", check=False,
    )


def _failure(proc: subprocess.CompletedProcess) -> str:
    text = (proc.stderr or proc.stdout or "").strip()
    return text[:300] if text else f"exit {proc.returncode}"


def _subcommand(args: Sequence[str]) -> str:
    """The git subcommand, skipping leading `-c name=value` pairs."""
    tokens = list(args)
    i = 0
    while i < len(tokens):
        if tokens[i] == "-c":
            i += 2
            continue
        return tokens[i]
    return ""


def _git(run: Runner, clone: Path, args: list, *, cred: Sequence[str] = (), env: dict | None = None):
    proc = run(["git", *cred, *args], clone, env)
    if proc.returncode != 0:
        raise TreeError(f"git {_subcommand(args)} failed: {_failure(proc)}")
    return proc


def _tip(run: Runner, clone: Path, remote: str, cred: Sequence[str]) -> str | None:
    """The sha of the remote branch, or None when the branch does not exist yet."""
    proc = _git(run, clone, ["ls-remote", remote, f"refs/heads/{BRANCH}"], cred=cred)
    line = (proc.stdout or "").strip()
    return line.split()[0] if line else None


def transact(
    clone: Path,
    remote: str,
    apply: Apply,
    run: Runner,
    *,
    author_env: dict,
    message: str,
    credential_args: Sequence[str] = (),
    attempts: int = ATTEMPTS,
) -> bool:
    """Apply one change on top of the current remote tree and push it as a parentless commit.

    Returns True when a commit was pushed, False when apply reported no change or the resulting
    tree equals the remote tree. Raises TreeError when git fails or every push attempt is rejected.
    Exceptions raised by apply propagate unchanged and nothing is pushed.
    """
    cred = tuple(credential_args)
    clone.mkdir(parents=True, exist_ok=True)
    last = ""
    for _ in range(attempts):
        tip = _tip(run, clone, remote, cred)
        if tip is not None:
            _git(run, clone, ["fetch", "--no-tags", remote, BRANCH], cred=cred)
            _git(run, clone, ["reset", "--hard", tip])
        _git(run, clone, ["clean", "-ffdx"])
        if not apply(clone):
            return False
        _git(run, clone, ["add", "-A"])
        tree = _git(run, clone, ["write-tree"]).stdout.strip()
        if tip is not None:
            tip_tree = _git(run, clone, ["rev-parse", f"{tip}^{{tree}}"]).stdout.strip()
            if tree == tip_tree:
                return False
        commit = _git(
            run, clone, ["commit-tree", tree, "-m", message], env=author_env,
        ).stdout.strip()
        lease = [f"--force-with-lease={BRANCH}:{tip}"] if tip is not None else []
        push = run(["git", *cred, "push", *lease, remote, f"{commit}:refs/heads/{BRANCH}"], clone, None)
        if push.returncode == 0:
            return True
        last = _failure(push)
    raise TreeError(f"could not push {BRANCH} after {attempts} tries: {last}")


def read_remote_text(
    clone: Path,
    remote: str,
    relpath: str,
    run: Runner,
    *,
    credential_args: Sequence[str] = (),
) -> str | None:
    """Text of one file on the remote branch tip, or None if the branch or the file is missing."""
    cred = tuple(credential_args)
    clone.mkdir(parents=True, exist_ok=True)
    tip = _tip(run, clone, remote, cred)
    if tip is None:
        return None
    _git(run, clone, ["fetch", "--no-tags", remote, BRANCH], cred=cred)
    proc = run(["git", "show", f"{tip}:{relpath}"], clone, None)
    if proc.returncode != 0:
        return None
    return proc.stdout
