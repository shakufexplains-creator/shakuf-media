"""Publish queue: one Instagram Reel per slot, published unattended by Windows Task Scheduler.

Usage:
    python scripts/publish_queue.py run --slot morning|noon|evening [--date YYYY-MM-DD]
        [--queue PATH] [--log PATH] [--dry-run]
    python scripts/publish_queue.py add --slot morning|noon|evening --video PATH --caption-file PATH
        [--date YYYY-MM-DD] [--thumb-offset MS] [--approved] [--queue PATH]
    python scripts/publish_queue.py approve ID [--queue PATH]

Queue file: content/queue.json, a JSON list of entries:
    id, slot_date (YYYY-MM-DD), slot, video, caption_file, thumb_offset_ms,
    status (awaiting_approval | approved | staged | published | failed | skipped),
    container_id, staged_at, media_id, permalink, published_at, error, hosted_url
    kind (reel | carousel | story; missing = reel), post_at (carousel and story: exact ISO time with timezone),
    hosted_urls (carousel: every slide's file URL while hosted)
    (hosted_url is set only while the MP4 is on GitHub Pages; see scripts/media_host.py;
    moved_to_cloud = true means the entry now lives in the cloud queue and this publisher skips it)

Dates are the machine's local date (the slots are meant to run on Israel time).
Credentials: IG_ACCESS_TOKEN and IG_USER_ID (and optional IG_API_HOST) come from the process
environment, then from the Windows user environment (HKCU\\Environment), so a Task Scheduler run
needs no logged-in shell. Values are never printed or logged.
Standard library only, plus scripts/instagram_api.py.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Callable

import instagram_api as ia
import media_host as mh

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_QUEUE = PROJECT_ROOT / "content" / "queue.json"
DEFAULT_LOG = PROJECT_ROOT / "output" / "logs" / "publish.log"
SLOTS = ("morning", "noon", "evening")
CONTAINER_MAX_AGE = timedelta(hours=23)  # a FINISHED container is reused only while younger than this

EXIT_OK = 0
EXIT_ERROR = 1


class QueueError(Exception):
    """A queue file or entry problem the user has to fix."""


# ---------- time, dates, log ----------

def _now() -> datetime:
    return datetime.now(timezone.utc)


def _iso(moment: datetime) -> str:
    return moment.isoformat(timespec="seconds")


def parse_ts(text) -> datetime | None:
    """Parse an ISO timestamp; a naive one is taken as UTC. Returns None for empty or bad text."""
    if not text:
        return None
    try:
        moment = datetime.fromisoformat(str(text))
    except ValueError:
        return None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment


def resolve_date(text: str | None) -> str:
    """Return YYYY-MM-DD; None means today's local date."""
    if not text:
        return date.today().isoformat()
    try:
        return datetime.strptime(text, "%Y-%m-%d").date().isoformat()
    except ValueError:
        raise QueueError(f"date must be YYYY-MM-DD, got {text!r}") from None


def log_line(log_path: Path, message: str, now: datetime | None = None) -> None:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with log_path.open("a", encoding="utf-8") as fh:
        fh.write(f"{_iso(now or _now())} {message}\n")


# ---------- queue file ----------

def load_queue(path: Path) -> list[dict]:
    if not path.exists():
        return []
    try:
        data = json.loads(path.read_text(encoding="utf-8") or "[]")
    except ValueError:
        raise QueueError(f"queue file is not valid JSON: {path}") from None
    if not isinstance(data, list):
        raise QueueError(f"queue file must hold a JSON list: {path}")
    return data


def save_queue(path: Path, entries: list[dict]) -> None:
    """Write through a temp file so a crash never leaves a half-written queue."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(entries, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, path)


KINDS = ("reel", "carousel", "story")
DEFAULT_KIND = "reel"  # entries written before kinds existed have no "kind" key
POST_WINDOW = timedelta(hours=6)  # a carousel or story is due from post_at for this long


def entry_kind(entry: dict) -> str:
    """The entry's kind; a missing kind means reel (the Face ID entry and all earlier entries)."""
    kind = entry.get("kind") or DEFAULT_KIND
    if kind not in KINDS:
        raise QueueError(f"{entry.get('id')}: unknown kind {kind!r}; use one of {', '.join(KINDS)}")
    return kind


def post_at_of(entry: dict) -> datetime:
    """A carousel or story's exact post time. Must be an ISO time with a timezone (Asia/Jerusalem in practice)."""
    text = entry.get("post_at")
    try:
        moment = datetime.fromisoformat(str(text))
    except (TypeError, ValueError):
        raise QueueError(f"{entry.get('id')}: post_at must be an ISO time with a timezone, got {text!r}") from None
    if moment.tzinfo is None:
        raise QueueError(f"{entry.get('id')}: post_at has no timezone: {text!r}")
    return moment


def hosted_urls_of(entry: dict) -> list[str]:
    """Every hosted file URL the entry still needs: hosted_url (reel, story) and hosted_urls (carousel)."""
    urls = [entry.get("hosted_url"), *(entry.get("hosted_urls") or [])]
    return [str(u) for u in urls if u]


def hosted_names_in_use(entries: list[dict]) -> set[str]:
    """Hosted file names that some entry in the list still needs (so a shared file is not deleted)."""
    names: set[str] = set()
    for entry in entries:
        for url in hosted_urls_of(entry):
            try:
                names.add(mh._hosted_name(url))
            except ValueError:
                continue
    return names


def find_entry(entries: list[dict], slot_date: str, slot: str) -> dict | None:
    matches = [e for e in entries if e.get("slot_date") == slot_date and e.get("slot") == slot]
    if len(matches) > 1:
        raise QueueError(f"{len(matches)} entries for {slot_date} {slot}; keep only one")
    return matches[0] if matches else None


def add_entry(
    queue_path: Path,
    slot_date: str,
    slot: str,
    video: str,
    caption_file: str,
    thumb_offset: int = 0,
    approved: bool = False,
) -> dict:
    if slot not in SLOTS:
        raise QueueError(f"slot must be one of {', '.join(SLOTS)}")
    video_path = Path(video).resolve()
    caption_path = Path(caption_file).resolve()
    if not video_path.is_file():
        raise QueueError(f"video file not found: {video_path}")
    if not caption_path.is_file():
        raise QueueError(f"caption file not found: {caption_path}")
    if thumb_offset < 0:
        raise QueueError("thumb offset must be 0 or more (milliseconds)")
    entries = load_queue(queue_path)
    if find_entry(entries, slot_date, slot) is not None:
        raise QueueError(f"{slot_date} {slot} already has an entry; approve or remove it first")
    entry = {
        "id": f"{slot_date}-{slot}",
        "slot_date": slot_date,
        "slot": slot,
        "video": str(video_path),
        "caption_file": str(caption_path),
        "thumb_offset_ms": int(thumb_offset),
        "status": "approved" if approved else "awaiting_approval",
        "container_id": None,
        "staged_at": None,
        "media_id": None,
        "permalink": None,
        "published_at": None,
        "error": None,
    }
    entries.append(entry)
    save_queue(queue_path, entries)
    return entry


def approve_entry(queue_path: Path, entry_id: str) -> dict:
    entries = load_queue(queue_path)
    entry = next((e for e in entries if e.get("id") == entry_id), None)
    if entry is None:
        raise QueueError(f"no queue entry with id {entry_id}")
    status = entry.get("status")
    if status == "published":
        raise QueueError(f"{entry_id} is already published; nothing to approve")
    if status in ("approved", "staged"):
        return entry
    entry["status"] = "approved"
    entry["error"] = None
    save_queue(queue_path, entries)
    return entry


# ---------- credentials ----------

def _user_env_value(name: str) -> str:
    """Read a value from the Windows user environment (HKCU\\Environment). Empty if absent or not Windows."""
    if sys.platform != "win32":
        return ""
    import winreg

    try:
        with winreg.OpenKey(winreg.HKEY_CURRENT_USER, "Environment") as key:
            value, _kind = winreg.QueryValueEx(key, name)
    except OSError:
        return ""
    return str(value or "")


def _setting(name: str, reader: Callable[[str], str]) -> str:
    return (os.environ.get(name) or "").strip() or (reader(name) or "").strip()


def build_client(reader: Callable[[str], str] = _user_env_value) -> ia.Client:
    """Build an API client from the process env, then the Windows user env. Never echoes a value."""
    token = _setting(ia.TOKEN_ENV, reader)
    user_id = _setting(ia.USER_ENV, reader)
    host_request = _setting(ia.HOST_ENV, reader)
    missing = [name for name, value in ((ia.TOKEN_ENV, token), (ia.USER_ENV, user_id)) if not value]
    if missing:
        raise ia.MissingCredentialError(
            "missing environment variable(s): " + ", ".join(missing)
            + " (checked the process and the Windows user environment)"
        )
    return ia.Client(token=token, user_id=user_id, host=ia.resolve_host(token, host_request))


# ---------- publishing ----------

def _fresh_container(entry: dict, now: datetime) -> str | None:
    """The staged container id if it is less than CONTAINER_MAX_AGE old, else None."""
    container_id = entry.get("container_id")
    staged_at = parse_ts(entry.get("staged_at"))
    if not container_id or staged_at is None:
        return None
    age = now - staged_at
    if timedelta(0) <= age < CONTAINER_MAX_AGE:
        return str(container_id)
    return None


def _release_hosted(
    queue_path: Path,
    entries: list[dict],
    entry: dict,
    url: str,
    unhost_fn: Callable[[str], None],
    redact: Callable[[str], str],
    say: Callable[[str], None],
) -> None:
    """Remove the hosted MP4. On failure keep hosted_url on the entry so it can be cleaned up by hand."""
    try:
        unhost_fn(url)
    except Exception as err:
        say(f"warning: could not remove {url} from GitHub Pages: {redact(str(err))}; hosted_url kept on the entry")
        return
    entry["hosted_url"] = None
    save_queue(queue_path, entries)


def run_slot(
    queue_path: Path,
    slot: str,
    slot_date: str,
    client_factory: Callable[[], ia.Client],
    log_path: Path,
    now: datetime | None = None,
    dry_run: bool = False,
    host_func: Callable[[str], str] | None = None,
    unhost_func: Callable[[str], None] | None = None,
) -> int:
    """Handle today's entry for one slot. Publishes at most once per entry.

    client_factory is called only when a network call is needed, so a skipped or
    already published entry never needs credentials. A new container is staged from the
    MP4's public URL (host_func, default media_host.host); the file is removed again
    (unhost_func, default media_host.unhost) whatever the outcome.
    """
    now = now or _now()
    label = f"{slot_date} {slot}"
    tag = "[dry-run] " if dry_run else ""

    def say(text: str) -> None:
        print(text)
        log_line(log_path, f"{tag}{label} | {text}", now)

    entries = load_queue(queue_path)
    entry = find_entry(entries, slot_date, slot)
    if entry is None:
        say(f"no queue entry for {label}; nothing to do")
        return EXIT_OK

    entry_id = entry.get("id")
    status = entry.get("status")
    if entry.get("moved_to_cloud"):
        # The cloud publisher (GitHub Actions, cloud/ops/cloud_publish.py) owns this entry now.
        say(f"{entry_id} moved to the cloud queue; nothing to do here")
        return EXIT_OK
    if status == "published":
        say(f"already published {entry_id}: {entry.get('permalink')}; nothing to do")
        return EXIT_OK
    if status in ("awaiting_approval", "skipped"):
        if dry_run:
            say(f"would skip {entry_id}: not approved ({status})")
            return EXIT_OK
        entry["status"] = "skipped"
        save_queue(queue_path, entries)
        say(f"skipped {entry_id}: not approved")
        return EXIT_OK
    if status == "failed":
        say(f"{entry_id} failed earlier: {entry.get('error')}; run approve {entry_id} to retry")
        return EXIT_ERROR
    if status not in ("approved", "staged"):
        raise QueueError(f"entry {entry_id} has unknown status {status!r}")

    if dry_run:
        container_id = _fresh_container(entry, now)
        if container_id:
            plan = f"reuse container {container_id}"
        else:
            plan = (
                f"host {entry.get('video')} on GitHub Pages, stage a container from its URL "
                "and wait for FINISHED"
            )
        say(f"would publish {entry_id}: {plan}, then media_publish and remove the hosted file")
        return EXIT_OK

    try:
        client = client_factory()
    except (ia.MetaError, ValueError) as err:
        say(f"cannot publish {entry_id}: {err}")
        return EXIT_ERROR

    host_fn = host_func or mh.host
    unhost_fn = unhost_func or mh.unhost
    hosted_url: str | None = None
    try:
        caption = ia._read_caption(entry["caption_file"])
        if caption is None:
            raise QueueError(f"caption file not found: {entry['caption_file']}")
        container_id = _fresh_container(entry, now)
        if container_id is None:
            hosted_url = host_fn(entry["video"])
            entry["hosted_url"] = hosted_url
            save_queue(queue_path, entries)
            staged = ia.stage_reel_url(
                hosted_url,
                caption,
                thumb_offset=int(entry.get("thumb_offset_ms") or 0),
                client=client,
            )
            container_id = staged["container_id"]
            entry["container_id"] = container_id
            entry["staged_at"] = _iso(now)
        entry["status"] = "staged"
        entry["error"] = None
        save_queue(queue_path, entries)
        result = ia.publish_container(container_id, client=client)
    except Exception as err:  # any failure is recorded on the entry, without the token
        message = client.redact(str(err)) or type(err).__name__
        entry["status"] = "failed"
        entry["error"] = message
        save_queue(queue_path, entries)
        say(f"failed {entry_id}: {message}")
        return EXIT_ERROR
    finally:
        if hosted_url is not None:
            _release_hosted(queue_path, entries, entry, hosted_url, unhost_fn, client.redact, say)

    entry.update(
        status="published",
        media_id=result["media_id"],
        permalink=result.get("permalink"),
        published_at=_iso(_now()),
        error=None,
    )
    save_queue(queue_path, entries)
    say(f"published {entry_id}: media {result['media_id']} {result.get('permalink')}")
    return EXIT_OK


# ---------- CLI ----------

def _force_utf8_stdout() -> None:
    reconfigure = getattr(sys.stdout, "reconfigure", None)
    if reconfigure is not None:
        try:
            reconfigure(encoding="utf-8")
        except (ValueError, OSError):
            pass


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Publish one queued Reel per slot, unattended.")
    sub = parser.add_subparsers(dest="command", required=True)

    run = sub.add_parser("run", help="publish today's entry for a slot (Task Scheduler runs this)")
    run.add_argument("--slot", required=True, choices=SLOTS)
    run.add_argument("--date", help="YYYY-MM-DD (default: today)")
    run.add_argument("--queue", type=Path, default=DEFAULT_QUEUE)
    run.add_argument("--log", type=Path, default=DEFAULT_LOG)
    run.add_argument("--dry-run", action="store_true", help="print what would happen; call nothing")

    add = sub.add_parser("add", help="add an entry to the queue")
    add.add_argument("--slot", required=True, choices=SLOTS)
    add.add_argument("--video", required=True, help="local mp4")
    add.add_argument("--caption-file", required=True, help="UTF-8 text file with the caption")
    add.add_argument("--date", help="YYYY-MM-DD (default: today)")
    add.add_argument("--thumb-offset", type=int, default=0, help="cover frame in ms (default 0)")
    add.add_argument("--approved", action="store_true", help="add as approved (default: awaiting_approval)")
    add.add_argument("--queue", type=Path, default=DEFAULT_QUEUE)

    approve = sub.add_parser("approve", help="approve an entry so the next slot run publishes it")
    approve.add_argument("id", help="entry id, e.g. 2026-11-28-evening")
    approve.add_argument("--queue", type=Path, default=DEFAULT_QUEUE)
    return parser


def cmd_run(args: argparse.Namespace) -> int:
    return run_slot(
        args.queue,
        args.slot,
        resolve_date(args.date),
        client_factory=build_client,
        log_path=args.log,
        dry_run=args.dry_run,
    )


def cmd_add(args: argparse.Namespace) -> int:
    entry = add_entry(
        args.queue,
        resolve_date(args.date),
        args.slot,
        args.video,
        args.caption_file,
        thumb_offset=args.thumb_offset,
        approved=args.approved,
    )
    print(f"added {entry['id']} ({entry['status']}): {entry['video']}")
    return EXIT_OK


def cmd_approve(args: argparse.Namespace) -> int:
    entry = approve_entry(args.queue, args.id)
    print(f"{entry['id']}: {entry['status']}")
    return EXIT_OK


COMMANDS = {"run": cmd_run, "add": cmd_add, "approve": cmd_approve}


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    _force_utf8_stdout()
    try:
        return COMMANDS[args.command](args)
    except (QueueError, ia.MetaError, ValueError, OSError) as err:
        print(f"error: {err}", file=sys.stderr)
        return EXIT_ERROR


if __name__ == "__main__":
    sys.exit(main())
