"""Cloud insights: runs daily in GitHub Actions (.github/workflows/insights.yml).

Collects the 24 h / 72 h / 7 d Reel insights of every published entry in the repo's queue.json
(scripts/collect_insights.py logic) and appends new rows to performance.tsv in the repo. Every run
also writes heartbeat.txt (UTC time), so each daily run makes one commit even when there is no new
insights row: that keeps the repo active, so GitHub does not switch off the scheduled workflows
after 60 days without activity. Insights and heartbeat share one commit. Usage, from the repo root:
    python ops/cloud_insights.py [--repo PATH]
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

import collect_insights as ci
import instagram_api as ia
import publish_queue as pq
import repo_tree

REPO_ROOT = Path(__file__).resolve().parent.parent
QUEUE_NAME = "queue.json"
PERFORMANCE_NAME = "performance.tsv"
HEARTBEAT_NAME = "heartbeat.txt"
COMMIT_MESSAGE = "insights: update performance.tsv"

EXIT_OK = 0
EXIT_ERROR = 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Collect cloud-queue Reel insights into performance.tsv.")
    parser.add_argument("--repo", type=Path, default=REPO_ROOT, help="repo root (default: this repo)")
    args = parser.parse_args(argv)
    root: Path = args.repo
    now = pq._now()
    errors: list[str] = []
    rows_added: list[bool] = []

    def apply(clone: Path) -> bool:
        entries = pq.load_queue(clone / QUEUE_NAME)
        out = clone / PERFORMANCE_NAME
        before = out.read_bytes() if out.exists() else None
        try:
            result = ci.collect(entries, now, pq.build_client, out)
        except (pq.QueueError, ia.MetaError, ValueError, OSError) as err:
            # Still write the heartbeat: a failing collection must not let the repo go quiet.
            errors.append(str(err))
        else:
            for media_id, checkpoint in result["appended"]:
                print(f"appended {media_id} {checkpoint}")
            for media_id, checkpoint in result["not_ready"]:
                print(f"no data yet: {media_id} {checkpoint} (stays due)")
            errors.extend(result["errors"])
        after = out.read_bytes() if out.exists() else None
        rows_added[:] = [after != before]
        (clone / HEARTBEAT_NAME).write_text(f"{pq._iso(now)}\n", encoding="utf-8")
        return True  # the heartbeat changes every run, so there is always a commit

    try:
        pushed = repo_tree.transact(
            root, "origin", apply, repo_tree.process_runner,
            author_env=repo_tree.ACTIONS_AUTHOR, message=COMMIT_MESSAGE,
        )
    except (pq.QueueError, ia.MetaError, repo_tree.TreeError, ValueError, OSError) as err:
        print(f"error: {err}", file=sys.stderr)
        return EXIT_ERROR
    for text in errors:
        print(f"error: {text}", file=sys.stderr)
    if not pushed:
        print("no change to push")
    elif rows_added and rows_added[0]:
        print("pushed performance.tsv and heartbeat.txt")
    else:
        print("no new insights rows; pushed heartbeat.txt")
    return EXIT_ERROR if errors else EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
