"""Cloud publisher: runs in GitHub Actions (.github/workflows/publish.yml) and posts the queued posts.

Runs inside the channel's media repo, from its root (the repo's ops/ folder holds this file and
its siblings). Usage:
    python ops/cloud_publish.py [--dry-run] [--repo PATH]
Entry kinds (queue.json "kind"; a missing kind means reel):
- reel: due in its slot window (slot_date at 09:00 / 13:00 / 20:00 Asia/Jerusalem, via zoneinfo, so
  DST is handled) and less than 6 h old.
- carousel and story: due from their exact post_at (ISO time with timezone) for 6 h.
Rules:
- An entry is due when its status is approved or staged and it is inside its window. Due entries are
  posted in scheduled order, so story frames go out in order.
- Approved or staged entries 6 h or more past their time become skipped; an entry left in
  "publishing" by an earlier run that stopped becomes failed (the outcome is unknown, so it is
  never retried automatically).
- Before any Instagram call the entry is written as "publishing" (one commit), so no later run can
  post it again. Then it is staged (or its fresh container reused) and published with
  instagram_api's safe publish, which checks PUBLISHED instead of retrying blindly.
  Reel: stage_reel_url. Carousel: stage_carousel over its hosted slides. Story: stage_story.
- The hosted files are removed in the same commit that records the result, whatever the outcome.
  A file another pending entry still needs is kept.
- Every change is one parentless commit pushed with --force-with-lease (scripts/repo_tree.py).
- Credentials: IG_ACCESS_TOKEN and IG_USER_ID (optional IG_API_HOST) from the environment.
  They are never printed or written to the queue.
"""

from __future__ import annotations

import argparse
import sys
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Callable
from zoneinfo import ZoneInfo

import instagram_api as ia
import media_host as mh
import publish_queue as pq
import repo_tree

REPO_ROOT = Path(__file__).resolve().parent.parent
QUEUE_NAME = "queue.json"
TIMEZONE = ZoneInfo("Asia/Jerusalem")
SLOT_TIMES = {"morning": time(9, 0), "noon": time(13, 0), "evening": time(20, 0)}
WINDOW = pq.POST_WINDOW  # 6 h, for reels, carousels and stories alike
DUE_STATUSES = ("approved", "staged")
PUBLISHING = "publishing"
COMMIT_MESSAGE = "publisher: update queue"
STUCK_NOTE = "outcome unknown: an earlier run stopped while publishing; check the Instagram account before retrying"

EXIT_OK = 0
EXIT_ERROR = 1

Commit = Callable[[Callable[[Path], bool]], bool]


# ---------- slot times and states ----------

def slot_start(slot_date: str, slot: str) -> datetime:
    """The slot's start as an aware datetime in Asia/Jerusalem (DST-correct)."""
    if slot not in SLOT_TIMES:
        raise pq.QueueError(f"slot must be one of {', '.join(SLOT_TIMES)}, got {slot!r}")
    try:
        day = date.fromisoformat(slot_date)
    except (TypeError, ValueError):
        raise pq.QueueError(f"slot_date must be YYYY-MM-DD, got {slot_date!r}") from None
    return datetime.combine(day, SLOT_TIMES[slot], tzinfo=TIMEZONE)


def scheduled_at(entry: dict) -> datetime:
    """When an entry is due: its slot start for a reel, its post_at for a carousel or story."""
    if pq.entry_kind(entry) == "reel":
        try:
            return slot_start(entry.get("slot_date", ""), entry.get("slot", ""))
        except pq.QueueError as err:
            raise pq.QueueError(f"{entry.get('id')}: {err}") from None
    return pq.post_at_of(entry)


def window_state(entry: dict, now: datetime) -> str | None:
    """'wait' before the time, 'due' inside the 6 h window, 'late' after it; None if not a candidate."""
    if entry.get("status") not in DUE_STATUSES:
        return None
    start = scheduled_at(entry)
    if now < start:
        return "wait"
    if now < start + WINDOW:
        return "due"
    return "late"


def invalid_reason(entry: dict) -> str | None:
    """Why a candidate entry cannot be scheduled (unknown kind, bad slot, bad post_at), or None.

    Checked per entry, so one broken entry is marked failed and never stops the others.
    """
    if entry.get("status") not in DUE_STATUSES:
        return None
    try:
        scheduled_at(entry)
    except pq.QueueError as err:
        return str(err)
    return None


def _state(entry: dict, now: datetime) -> str | None:
    """window_state for a valid entry; None for a candidate that is invalid (it is handled as failed)."""
    if invalid_reason(entry) is not None:
        return None
    return window_state(entry, now)


def plan(entries: list[dict], now: datetime) -> tuple[list[dict], list[dict], list[dict]]:
    """Return (due, late, stuck) from a snapshot of the queue. Due entries come in scheduled order.

    Invalid entries are in none of the lists; housekeeping marks them failed.
    """
    due = [e for e in entries if _state(e, now) == "due"]
    due.sort(key=scheduled_at)
    late = [e for e in entries if _state(e, now) == "late"]
    stuck = [e for e in entries if e.get("status") == PUBLISHING]
    return due, late, stuck


# ---------- queue edits (each one runs inside a commit) ----------

def _drop_hosted(root: Path, entry: dict, others: list[dict]) -> None:
    """Remove the entry's hosted files from the tree (except files `others` still need) and clear the URLs."""
    keep = pq.hosted_names_in_use(others)
    for url in pq.hosted_urls_of(entry):
        try:
            name = mh._hosted_name(url)
        except ValueError:
            continue
        if name not in keep:
            (root / name).unlink(missing_ok=True)
    entry["hosted_url"] = None
    if "hosted_urls" in entry:
        entry["hosted_urls"] = []


def _when_word(entry: dict) -> str:
    return "slot time" if pq.entry_kind(entry) == "reel" else "post time"


def housekeeping(root: Path, now: datetime) -> bool:
    """Mark stuck "publishing" entries failed and late entries skipped. Returns True if anything changed."""
    path = root / QUEUE_NAME
    entries = pq.load_queue(path)
    changed = False
    for entry in entries:
        reason = invalid_reason(entry)
        if entry.get("status") == PUBLISHING:
            entry["status"] = "failed"
            entry["error"] = STUCK_NOTE
        elif reason is not None:
            entry["status"] = "failed"
            entry["error"] = f"invalid entry: {reason}"
        elif window_state(entry, now) == "late":
            entry["status"] = "skipped"
            entry["error"] = (
                f"not posted: more than 6 h past its {_when_word(entry)} ({scheduled_at(entry).isoformat()})"
            )
        else:
            continue
        _drop_hosted(root, entry, [e for e in entries if e is not entry])
        changed = True
    if changed:
        pq.save_queue(path, entries)
    return changed


def _claim(root: Path, entry_id: str, now: datetime) -> bool:
    """Write the entry as publishing, but only if it is still due. Must happen before any Instagram call."""
    path = root / QUEUE_NAME
    entries = pq.load_queue(path)
    entry = next((e for e in entries if e.get("id") == entry_id), None)
    if entry is None or _state(entry, now) != "due":
        return False
    entry["status"] = PUBLISHING
    entry["error"] = None
    pq.save_queue(path, entries)
    return True


# ---------- staging and the run ----------

def _caption(entry: dict) -> str:
    caption = (entry.get("caption") or "").strip()
    if not caption:
        raise ValueError("entry has no caption")
    return caption


def _stage(kind: str, entry: dict, caption: str, client: ia.Client, stagers: dict) -> dict:
    """Create and wait for the Instagram container of one entry. Does not publish."""
    if kind == "carousel":
        items = [{"image_url": url} for url in pq.hosted_urls_of(entry)]
        return stagers["carousel"](items, caption, client=client)
    url = entry.get("hosted_url")
    if not url:
        raise ValueError("entry has no hosted_url to stage from")
    if kind == "story":
        if entry.get("media_type") == "video":
            return stagers["story"](video_url=url, client=client)
        return stagers["story"](image_url=url, client=client)
    return stagers["reel"](url, caption, thumb_offset=int(entry.get("thumb_offset_ms") or 0), client=client)


def _publish_one(
    root: Path,
    entry: dict,
    now: datetime,
    commit: Commit,
    client: ia.Client,
    stagers: dict,
    publish_fn: Callable[..., dict],
    say: Callable[[str], None],
) -> int:
    entry_id = entry["id"]
    if not commit(lambda clone: _claim(clone, entry_id, now)):
        say(f"{entry_id}: no longer due when claimed; left alone")
        return EXIT_OK
    say(f"publishing {entry_id}")

    kind = pq.entry_kind(entry)
    staged: dict = {}
    try:
        caption = "" if kind == "story" else _caption(entry)
        container_id = pq._fresh_container(entry, now)
        if container_id is None:
            info = _stage(kind, entry, caption, client, stagers)
            container_id = info["container_id"]
            staged = {"container_id": container_id, "staged_at": pq._iso(now)}
        result = publish_fn(container_id, client=client)
        outcome = {
            "status": "published",
            "media_id": result["media_id"],
            "permalink": result.get("permalink"),
            "published_at": pq._iso(pq._now()),
            "error": None,
        }
    except Exception as err:  # recorded on the entry; the token is redacted first
        outcome = {"status": "failed", "error": client.redact(str(err)) or type(err).__name__}

    def finalize(clone: Path) -> bool:
        path = clone / QUEUE_NAME
        entries = pq.load_queue(path)
        target = next((e for e in entries if e.get("id") == entry_id), None)
        if target is None:
            raise pq.QueueError(f"{entry_id} is missing from the queue")
        _drop_hosted(clone, target, [e for e in entries if e is not target])
        target.update(staged)
        target.update(outcome)
        pq.save_queue(path, entries)
        return True

    try:
        commit(finalize)
    except Exception as err:
        say(
            f"ERROR: {entry_id} is {outcome['status']} (media {outcome.get('media_id')}) "
            f"but the queue could not be updated: {client.redact(str(err))}"
        )
        return EXIT_ERROR
    if outcome["status"] == "published":
        say(f"published {entry_id}: media {outcome['media_id']} {outcome.get('permalink')}")
        return EXIT_OK
    say(f"failed {entry_id}: {outcome['error']}")
    return EXIT_ERROR


def _would_stage(entry: dict) -> str:
    kind = pq.entry_kind(entry)
    if kind == "carousel":
        return f"a carousel of {len(pq.hosted_urls_of(entry))} hosted slides"
    if kind == "story":
        return f"a story {entry.get('media_type') or 'image'} from {entry.get('hosted_url') or 'no hosted_url'}"
    return entry.get("hosted_url") or "no hosted_url"


def run(
    root: Path,
    now: datetime,
    *,
    dry_run: bool,
    commit: Commit,
    client_factory: Callable[[], ia.Client],
    stage_fn: Callable[..., dict] | None = None,
    publish_fn: Callable[..., dict] | None = None,
    stage_carousel_fn: Callable[..., dict] | None = None,
    stage_story_fn: Callable[..., dict] | None = None,
    say: Callable[[str], None] = print,
) -> int:
    """Publish what is due now. Needs no credentials unless something is due."""
    stagers = {
        "reel": stage_fn or ia.stage_reel_url,
        "carousel": stage_carousel_fn or ia.stage_carousel,
        "story": stage_story_fn or ia.stage_story,
    }
    publish_fn = publish_fn or ia.publish_container
    entries = pq.load_queue(root / QUEUE_NAME)
    due, late, stuck = plan(entries, now)
    invalid = [e for e in entries if invalid_reason(e) is not None]

    if dry_run:
        for entry in stuck:
            say(f"would mark {entry['id']} failed: an earlier run stopped while publishing")
        for entry in invalid:
            say(f"would mark {entry['id']} failed: invalid entry: {invalid_reason(entry)}")
        for entry in late:
            say(f"would skip {entry['id']}: more than 6 h past its {_when_word(entry)}")
        for entry in due:
            say(
                f"would publish {entry['id']}: stage {_would_stage(entry)} "
                "(or reuse a fresh container), media_publish, then remove the hosted files"
            )
        for entry in entries:
            if _state(entry, now) == "wait":
                say(f"not due yet: {entry['id']} at {scheduled_at(entry).isoformat()}")
        if not (stuck or late or due or invalid):
            say("nothing due")
        return EXIT_OK

    if stuck or late or invalid:
        commit(lambda clone: housekeeping(clone, now))
    if not due:
        say("nothing due")
        return EXIT_OK
    try:
        client = client_factory()
    except (ia.MetaError, ValueError) as err:
        say(f"cannot publish: {err}")
        return EXIT_ERROR

    code = EXIT_OK
    for entry in due:
        # One entry's failure must not stop the others. Before any Instagram call the entry is
        # "publishing" (or still approved if the claim never landed), so nothing is posted twice.
        try:
            code = max(code, _publish_one(root, entry, now, commit, client, stagers, publish_fn, say))
        except Exception as err:
            say(f"ERROR: {entry['id']}: {client.redact(str(err)) or type(err).__name__}")
            code = EXIT_ERROR
    return code


def _commit_to_origin(root: Path) -> Commit:
    def commit(apply: Callable[[Path], bool]) -> bool:
        return repo_tree.transact(
            root, "origin", apply, repo_tree.process_runner,
            author_env=repo_tree.ACTIONS_AUTHOR, message=COMMIT_MESSAGE,
        )

    return commit


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Publish due posts from the cloud queue.")
    parser.add_argument("--dry-run", action="store_true", help="print what would happen; call nothing")
    parser.add_argument("--repo", type=Path, default=REPO_ROOT, help="repo root (default: this repo)")
    args = parser.parse_args(argv)
    try:
        return run(
            args.repo, pq._now(), dry_run=args.dry_run,
            commit=_commit_to_origin(args.repo), client_factory=ia.Client.from_env,
        )
    except (pq.QueueError, ia.MetaError, repo_tree.TreeError, ValueError, OSError) as err:
        print(f"error: {err}", file=sys.stderr)
        return EXIT_ERROR


if __name__ == "__main__":
    sys.exit(main())
