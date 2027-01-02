"""Collect Reel insights at 24 h, 72 h and 7 d after publishing; append rows to content/performance.tsv.

Usage:
    python scripts/collect_insights.py [--queue PATH] [--out PATH] [--log PATH] [--dry-run]

A checkpoint is due when a published entry is at least that old and its row is not in the TSV yet.
Only due checkpoints are fetched. Each row is appended as soon as it is fetched, so a crash never
loses a row or writes one twice. Credentials come from publish_queue.build_client, and the client is
built only when something is due, so a run with nothing due needs no credentials.
Standard library only, plus scripts/instagram_api.py and scripts/publish_queue.py.
"""

from __future__ import annotations

import argparse
import csv
import sys
from datetime import datetime, timedelta
from pathlib import Path
from typing import Callable

import instagram_api as ia
import publish_queue as pq

CHECKPOINTS = (("24h", timedelta(hours=24)), ("72h", timedelta(hours=72)), ("7d", timedelta(days=7)))
PERFORMANCE_COLUMNS = [
    "media_id", "permalink", "published_at", "checkpoint", "collected_at", *ia.INSIGHT_METRICS, "note",
]
DEFAULT_PERFORMANCE = pq.PROJECT_ROOT / "content" / "performance.tsv"
# Meta can lag up to 48 h. A checkpoint with no data at all stays due and is retried until it is
# this far past its checkpoint age; then a row with note "no data" is written so it stops retrying.
NO_DATA_GIVE_UP = timedelta(days=7)
NO_DATA_NOTE = "no data"

EXIT_OK = 0
EXIT_ERROR = 1


def recorded_checkpoints(out_path: Path) -> set[tuple[str, str]]:
    """(media_id, checkpoint) pairs already in the TSV."""
    if not out_path.exists():
        return set()
    with out_path.open(encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh, delimiter="\t")
        return {(row.get("media_id") or "", row.get("checkpoint") or "") for row in reader}


def _cell(value) -> str:
    if value is None:
        return ""
    return str(value).replace("\t", " ").replace("\r", " ").replace("\n", " ")


def append_row(out_path: Path, row: dict) -> None:
    """Append one row, writing the header first when the file is new or empty."""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    needs_header = not out_path.exists() or out_path.stat().st_size == 0
    with out_path.open("a", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh, delimiter="\t", lineterminator="\n")
        if needs_header:
            writer.writerow(PERFORMANCE_COLUMNS)
        writer.writerow([_cell(row.get(column)) for column in PERFORMANCE_COLUMNS])


def collect(
    entries: list[dict],
    now: datetime,
    client_factory: Callable[[], ia.Client],
    out_path: Path,
    fetch: Callable[..., dict] | None = None,
    dry_run: bool = False,
) -> dict:
    """Fetch and append every due, unrecorded checkpoint.

    A fetch where every metric is None is not written while the checkpoint is younger than
    checkpoint age + NO_DATA_GIVE_UP: it stays due for the next run. After that it is written
    with note "no data". A fetch with any metric value is written with an empty note.

    Returns {"appended": [(media_id, checkpoint)], "due": [...] (dry run only),
    "not_ready": [(media_id, checkpoint)], "errors": [str]}.
    """
    fetch = fetch or ia.get_reel_insights
    done = recorded_checkpoints(out_path)
    appended: list[tuple[str, str]] = []
    due: list[tuple[str, str]] = []
    not_ready: list[tuple[str, str]] = []
    errors: list[str] = []
    client: ia.Client | None = None

    for entry in entries:
        if entry.get("status") != "published":
            continue
        media_id = entry.get("media_id")
        published_at = pq.parse_ts(entry.get("published_at"))
        if not media_id or published_at is None:
            continue
        media_id = str(media_id)
        age = now - published_at
        for name, delta in CHECKPOINTS:
            if age < delta or (media_id, name) in done:
                continue
            if dry_run:
                due.append((media_id, name))
                continue
            if client is None:
                client = client_factory()
            try:
                metrics = fetch(media_id, client=client)
            except ia.MetaError as err:
                errors.append(f"{media_id} {name}: {client.redact(str(err))}")
                continue
            no_data = all(metrics.get(m) is None for m in ia.INSIGHT_METRICS)
            if no_data and age < delta + NO_DATA_GIVE_UP:
                not_ready.append((media_id, name))
                continue
            row = {
                "media_id": media_id,
                "permalink": entry.get("permalink"),
                "published_at": entry.get("published_at"),
                "checkpoint": name,
                "collected_at": pq._iso(pq._now()),
                **metrics,
                "note": NO_DATA_NOTE if no_data else "",
            }
            append_row(out_path, row)
            done.add((media_id, name))
            appended.append((media_id, name))
    return {"appended": appended, "due": due, "not_ready": not_ready, "errors": errors}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Collect 24 h / 72 h / 7 d Reel insights into a TSV.")
    parser.add_argument("--queue", type=Path, default=pq.DEFAULT_QUEUE)
    parser.add_argument("--out", type=Path, default=DEFAULT_PERFORMANCE)
    parser.add_argument("--log", type=Path, default=pq.DEFAULT_LOG)
    parser.add_argument("--dry-run", action="store_true", help="list the due checkpoints; call nothing")
    args = parser.parse_args(argv)
    pq._force_utf8_stdout()
    try:
        entries = pq.load_queue(args.queue)
        now = pq._now()
        result = collect(entries, now, pq.build_client, args.out, dry_run=args.dry_run)
    except (pq.QueueError, ia.MetaError, ValueError, OSError) as err:
        print(f"error: {err}", file=sys.stderr)
        return EXIT_ERROR

    tag = "[dry-run] " if args.dry_run else ""
    for media_id, name in result["due"]:
        print(f"{tag}due: {media_id} {name}")
    for media_id, name in result["appended"]:
        text = f"appended {media_id} {name} to {args.out}"
        print(text)
        pq.log_line(args.log, f"insights {text}", now)
    for media_id, name in result["not_ready"]:
        print(f"no data yet: {media_id} {name} (stays due)")
    for text in result["errors"]:
        print(f"error: {text}", file=sys.stderr)
        pq.log_line(args.log, f"insights error {text}", now)
    if not (result["due"] or result["appended"] or result["not_ready"] or result["errors"]):
        print("no checkpoint due")
    return EXIT_ERROR if result["errors"] else EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
