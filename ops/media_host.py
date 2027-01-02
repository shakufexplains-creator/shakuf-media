"""Host Reel MP4s on the channel's GitHub Pages site so Instagram can fetch them by video_url.

Usage:
    python scripts/media_host.py check
    python scripts/media_host.py host FILE
    python scripts/media_host.py unhost NAME_OR_URL

Every gh and git call runs with GH_CONFIG_DIR set to the channel's own gh login
(env SHAKUF_GH_CONFIG_DIR, default %USERPROFILE%\\.config\\gh-shakuf), never the user's default
gh config. GH_TOKEN and GITHUB_TOKEN are removed from the environment of those calls so the
channel login is the one used. Repo: env SHAKUF_MEDIA_REPO (default shakuf-media), owner = the
channel login. Local clone: output/media-host/ (git-ignored).
Every change to the repo goes through scripts/repo_tree.py: it starts from the current remote tree
(so queue.json, performance.tsv, ops/ and the workflows survive a hosting change), makes one
parentless commit and pushes it with --force-with-lease.
Standard library only; gh and git are driven through subprocess.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable

import repo_tree

PROJECT_ROOT = Path(__file__).resolve().parent.parent
CLONE_DIR = PROJECT_ROOT / "output" / "media-host"
GH_CONFIG_ENV = "SHAKUF_GH_CONFIG_DIR"
REPO_ENV = "SHAKUF_MEDIA_REPO"
DEFAULT_REPO = "shakuf-media"
REPO_DESCRIPTION = "media hosting"
BRANCH = "main"
NOJEKYLL = ".nojekyll"
COMMIT_MESSAGE = "publish hosted media"
AUTHOR_NAME = "shakuf"
CREDENTIAL_ARGS = ("-c", "credential.helper=", "-c", "credential.helper=!gh auth git-credential")
POLL_EVERY = 10.0  # seconds between HEAD checks of a hosted file
LIVE_TIMEOUT = 600.0  # seconds before host() gives up waiting for Pages
HEAD_TIMEOUT = 30
STRIPPED_ENV = (
    "GH_TOKEN", "GITHUB_TOKEN", "GH_ENTERPRISE_TOKEN", "GITHUB_ENTERPRISE_TOKEN",
    "GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE",
)
HOSTED_NAME = re.compile(r"[0-9a-f]{16}\.(mp4|png|jpe?g)")  # reel/story video or carousel/story image
HASH_CHARS = 16
HASH_READ_BYTES = 1 << 20

EXIT_OK = 0
EXIT_ERROR = 1


class MediaHostError(Exception):
    """A gh, git or Pages problem the user has to look at."""


class NotLoggedInError(MediaHostError):
    """The channel's gh config dir has no login (or GitHub cannot be reached)."""


def default_config_dir() -> Path:
    base = os.environ.get("USERPROFILE") or str(Path.home())
    return Path(base) / ".config" / "gh-shakuf"


def config_dir_from_env() -> Path:
    raw = (os.environ.get(GH_CONFIG_ENV) or "").strip()
    return Path(raw) if raw else default_config_dir()


def repo_from_env() -> str:
    return (os.environ.get(REPO_ENV) or "").strip() or DEFAULT_REPO


def run_process(args: list[str], env: dict, cwd: Path | None) -> subprocess.CompletedProcess:
    return subprocess.run(
        args, env=env, cwd=cwd, capture_output=True, text=True,
        encoding="utf-8", errors="replace", check=False,
    )


@dataclass
class HostConfig:
    """Settings plus the injectable process runner, HTTP opener, sleep and clock.

    runner(args, env, cwd) returns a CompletedProcess. opener(request, timeout=...) returns an
    object with .status and .headers; errors are urllib.error exceptions. Defaults: subprocess,
    urllib, time.sleep, time.monotonic.
    """

    config_dir: Path = field(default_factory=config_dir_from_env)
    repo: str = field(default_factory=repo_from_env)
    clone_dir: Path = CLONE_DIR
    runner: Callable[..., subprocess.CompletedProcess] = run_process
    opener: Callable[..., object] | None = None
    sleep: Callable[[float], None] | None = None
    clock: Callable[[], float] | None = None
    poll_every: float = POLL_EVERY
    timeout: float = LIVE_TIMEOUT


@dataclass(frozen=True)
class Account:
    login: str
    id: int


# ---------- process helpers ----------

def _env(cfg: HostConfig, extra: dict | None = None) -> dict:
    env = {k: v for k, v in os.environ.items() if k not in STRIPPED_ENV}
    env["GH_CONFIG_DIR"] = str(cfg.config_dir)
    if extra:
        env.update(extra)
    return env


def _run(cfg: HostConfig, args: list[str], cwd: Path | None = None, extra_env: dict | None = None):
    try:
        return cfg.runner(list(args), _env(cfg, extra_env), cwd)
    except FileNotFoundError:
        raise MediaHostError(f"{args[0]} is not installed or not on PATH") from None


def _failure(proc: subprocess.CompletedProcess) -> str:
    text = (proc.stderr or proc.stdout or "").strip()
    return text[:300] if text else f"exit {proc.returncode}"


def _is_not_found(proc: subprocess.CompletedProcess) -> bool:
    text = f"{proc.stdout or ''}{proc.stderr or ''}"
    return "HTTP 404" in text or "Not Found" in text


def _git(cfg: HostConfig, clone: Path, args: list[str], extra_env: dict | None = None):
    proc = _run(cfg, ["git", *args], cwd=clone, extra_env=extra_env)
    if proc.returncode != 0:
        raise MediaHostError(f"git {args[0]} failed: {_failure(proc)}")
    return proc


# ---------- GitHub account and repo ----------

def account(cfg: HostConfig) -> Account:
    """Return the channel login and numeric id from `gh api user` in the channel's config dir."""
    proc = _run(cfg, ["gh", "api", "user"])
    if proc.returncode != 0:
        raise NotLoggedInError(
            f"not logged in to gh in {cfg.config_dir} (or GitHub cannot be reached). "
            "Sign in as the channel account: set GH_CONFIG_DIR to that folder, then run gh auth login"
        )
    try:
        data = json.loads(proc.stdout)
        return Account(login=str(data["login"]), id=int(data["id"]))
    except (ValueError, KeyError, TypeError):
        raise MediaHostError("gh api user returned an unexpected answer") from None


def _full_name(cfg: HostConfig, who: Account) -> str:
    return f"{who.login}/{cfg.repo}"


def _pages_endpoint(cfg: HostConfig, who: Account) -> str:
    return f"repos/{_full_name(cfg, who)}/pages"


def _ensure_clone(cfg: HostConfig) -> None:
    cfg.clone_dir.mkdir(parents=True, exist_ok=True)
    if not (cfg.clone_dir / ".git").exists():
        _git(cfg, cfg.clone_dir, ["init", "-q"])


def _author(who: Account) -> dict:
    return {
        "GIT_AUTHOR_NAME": AUTHOR_NAME,
        "GIT_AUTHOR_EMAIL": f"{who.id}+{who.login}@users.noreply.github.com",
        "GIT_COMMITTER_NAME": AUTHOR_NAME,
        "GIT_COMMITTER_EMAIL": f"{who.id}+{who.login}@users.noreply.github.com",
    }


def _remote_url(cfg: HostConfig, who: Account) -> str:
    return f"https://github.com/{_full_name(cfg, who)}.git"


def _runner(cfg: HostConfig):
    def run(args, cwd, extra_env=None):
        return _run(cfg, args, cwd=cwd, extra_env=extra_env)

    return run


def write_nojekyll(clone: Path) -> bool:
    """Create the .nojekyll marker so Pages serves files as they are. Returns True (for apply)."""
    (clone / NOJEKYLL).touch()
    return True


def commit_tree(cfg: HostConfig, who: Account, apply: Callable[[Path], bool]) -> bool:
    """Apply one change to the repo tree and push it (see scripts/repo_tree.py). True if pushed."""
    _ensure_clone(cfg)
    try:
        return repo_tree.transact(
            cfg.clone_dir, _remote_url(cfg, who), apply, _runner(cfg),
            author_env=_author(who), message=COMMIT_MESSAGE, credential_args=CREDENTIAL_ARGS,
        )
    except repo_tree.TreeError as err:
        raise MediaHostError(f"{cfg.repo}: {err}") from None


def read_remote_file(cfg: HostConfig, who: Account, relpath: str) -> str | None:
    """Text of one file on the repo's main branch, or None when it does not exist."""
    _ensure_clone(cfg)
    try:
        return repo_tree.read_remote_text(
            cfg.clone_dir, _remote_url(cfg, who), relpath, _runner(cfg), credential_args=CREDENTIAL_ARGS,
        )
    except repo_tree.TreeError as err:
        raise MediaHostError(f"{cfg.repo}: {err}") from None


def _ensure_pages(cfg: HostConfig, who: Account) -> None:
    """Make Pages serve branch main, path /. Creates the Pages site on 404, fixes a wrong source."""
    endpoint = _pages_endpoint(cfg, who)
    proc = _run(cfg, ["gh", "api", endpoint])
    if proc.returncode == 0:
        try:
            source = (json.loads(proc.stdout).get("source") or {})
        except ValueError:
            source = {}
        if source.get("branch") == BRANCH and source.get("path") == "/":
            return
        method = "PUT"
    elif _is_not_found(proc):
        method = "POST"
    else:
        raise MediaHostError(f"could not read GitHub Pages settings: {_failure(proc)}")
    proc = _run(
        cfg,
        ["gh", "api", endpoint, "-X", method, "-f", f"source[branch]={BRANCH}", "-f", "source[path]=/"],
    )
    if proc.returncode != 0:
        raise MediaHostError(f"could not enable GitHub Pages: {_failure(proc)}")


def ensure_repo(cfg: HostConfig | None = None) -> Account:
    """Create the public repo if missing, push main if missing, and enable Pages. Idempotent."""
    cfg = cfg or HostConfig()
    who = account(cfg)
    full = _full_name(cfg, who)
    if _run(cfg, ["gh", "repo", "view", full, "--json", "name"]).returncode != 0:
        proc = _run(cfg, ["gh", "repo", "create", full, "--public", "--description", REPO_DESCRIPTION])
        if proc.returncode != 0:
            raise MediaHostError(f"could not create {full}: {_failure(proc)}")
    if _run(cfg, ["gh", "api", f"repos/{full}/branches/{BRANCH}"]).returncode != 0:
        commit_tree(cfg, who, write_nojekyll)  # Pages can only be switched on once the branch exists
    _ensure_pages(cfg, who)
    return who


# ---------- hosting ----------

def _public_url(cfg: HostConfig, who: Account, name: str) -> str:
    return f"https://{who.login.lower()}.github.io/{cfg.repo}/{name}"


def _sha256_prefix(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(HASH_READ_BYTES), b""):
            digest.update(chunk)
    return digest.hexdigest()[:HASH_CHARS]


def _is_live(opener: Callable[..., object], url: str, size: int) -> bool:
    """True when HEAD answers 200 with the expected Content-Length. Errors mean not yet."""
    request = urllib.request.Request(url, method="HEAD")
    try:
        response = opener(request, timeout=HEAD_TIMEOUT)
    except (urllib.error.HTTPError, urllib.error.URLError):
        return False
    status = getattr(response, "status", None) or 200
    length = (getattr(response, "headers", None) or {}).get("Content-Length")
    close = getattr(response, "close", None)
    if close is not None:
        close()
    try:
        return int(status) == 200 and length is not None and int(length) == size
    except ValueError:
        return False


def _wait_until_live(cfg: HostConfig, url: str, size: int) -> None:
    opener = cfg.opener or urllib.request.urlopen
    sleep = cfg.sleep or time.sleep
    clock = cfg.clock or time.monotonic
    start = clock()
    while True:
        if _is_live(opener, url, size):
            return
        if clock() - start >= cfg.timeout:
            raise MediaHostError(f"{url} was not live with {size} bytes after {cfg.timeout:g} s")
        sleep(cfg.poll_every)


def host(path: str | Path, cfg: HostConfig | None = None) -> str:
    """Copy the MP4 into the clone under its hash name, publish it, wait until Pages serves it.

    Returns the public https URL. On timeout the file is removed again and the error raised.
    """
    cfg = cfg or HostConfig()
    source = Path(path)
    if not source.is_file():
        raise ValueError(f"video file not found: {source}")
    size = source.stat().st_size
    if size == 0:
        raise ValueError(f"video file is empty: {source}")
    name = f"{_sha256_prefix(source)}.mp4"
    who = ensure_repo(cfg)

    def add_file(clone: Path) -> bool:
        write_nojekyll(clone)
        shutil.copyfile(source, clone / name)
        return True

    commit_tree(cfg, who, add_file)
    url = _public_url(cfg, who, name)
    try:
        _wait_until_live(cfg, url, size)
    except MediaHostError:
        unhost(name, cfg)
        raise
    return url


def _hosted_name(text: str) -> str:
    raw = str(text).strip()
    path = urllib.parse.urlsplit(raw).path if "://" in raw else raw
    name = Path(path.rstrip("/")).name
    if not HOSTED_NAME.fullmatch(name):
        raise ValueError(f"not a hosted media name (16 hex characters + .mp4): {name!r}")
    return name


def unhost(name_or_url: str, cfg: HostConfig | None = None) -> None:
    """Remove one hosted file and push the repo tree without it (everything else is kept)."""
    cfg = cfg or HostConfig()
    name = _hosted_name(name_or_url)
    who = account(cfg)

    def remove_file(clone: Path) -> bool:
        (clone / name).unlink(missing_ok=True)
        write_nojekyll(clone)
        return True

    commit_tree(cfg, who, remove_file)


# ---------- CLI ----------

def _force_utf8_stdout() -> None:
    reconfigure = getattr(sys.stdout, "reconfigure", None)
    if reconfigure is not None:
        try:
            reconfigure(encoding="utf-8")
        except (ValueError, OSError):
            pass


def cmd_check(cfg: HostConfig) -> int:
    print(f"gh config dir: {cfg.config_dir}")
    who = account(cfg)
    full = _full_name(cfg, who)
    print(f"gh login: {who.login}")
    exists = _run(cfg, ["gh", "repo", "view", full, "--json", "name"]).returncode == 0
    state = "exists" if exists else "not created yet"
    print(f"repo: https://github.com/{full} ({state})")
    pages = _run(cfg, ["gh", "api", _pages_endpoint(cfg, who)])
    if pages.returncode == 0:
        try:
            data = json.loads(pages.stdout)
        except ValueError:
            data = {}
        source = data.get("source") or {}
        print(
            f"pages: {data.get('status') or 'unknown'}, source {source.get('branch')} {source.get('path')}, "
            f"url {data.get('html_url') or '-'}"
        )
    elif _is_not_found(pages):
        print("pages: not enabled yet (host turns it on)")
    else:
        print(f"pages: could not read ({_failure(pages)})")
    return EXIT_OK


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Host Reel MP4s on the channel's GitHub Pages site.")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("check", help="show the gh login, repo and Pages status (exits 1 if not logged in)")
    host_p = sub.add_parser("host", help="host a local MP4 and wait until it is live; prints the URL")
    host_p.add_argument("file", help="local mp4")
    unhost_p = sub.add_parser("unhost", help="remove a hosted MP4 by name or URL")
    unhost_p.add_argument("name", help="hosted file name (16 hex + .mp4) or its URL")
    return parser


def main(argv: list[str] | None = None, cfg: HostConfig | None = None) -> int:
    args = build_parser().parse_args(argv)
    _force_utf8_stdout()
    cfg = cfg or HostConfig()
    try:
        if args.command == "check":
            return cmd_check(cfg)
        if args.command == "host":
            print(host(args.file, cfg))
            return EXIT_OK
        unhost(args.name, cfg)
        print(f"removed {_hosted_name(args.name)}")
        return EXIT_OK
    except (MediaHostError, ValueError, OSError) as err:
        print(f"error: {err}", file=sys.stderr)
        return EXIT_ERROR


if __name__ == "__main__":
    sys.exit(main())
