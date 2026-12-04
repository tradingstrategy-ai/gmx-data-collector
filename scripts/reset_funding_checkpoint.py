#!/usr/bin/env python3
"""Rewind the global funding-factor cursor that a market-filtered run advanced past other markets' events.

Before ``scoped_checkpoint_path`` a ``--market BTC/USD --resume`` run saved the chain tip into
``funding_factor_checkpoint.json`` while collecting only BTC events, so an all-market ``--resume`` would
start after every other market's events since the last all-market run. Raw appends deduplicate on
``(block_number, log_index)``, so re-reading from an older block is safe.

``--apply`` does, in order, under the refresh locks:

1. seeds ``funding_factor_checkpoint.BTC.json`` from the polluted global cursor (correct for BTC, whose
   runs wrote it) so the BTC job does not rescan from genesis once the global cursor moves back;
2. keeps the old global file as ``.bak-<UTC stamp>`` and rewinds it to the fee-per-size cursor;
3. writes ``funding_factor_reset.json``, the marker that ``--check`` (and the refresh script) accept.

Dry run unless ``--apply``. ``--check`` exits 3 while the global cursor is flagged polluted.

    python scripts/reset_funding_checkpoint.py --checkpoint-dir /srv/gmx/funding/arbitrum/checkpoints --check
    python scripts/reset_funding_checkpoint.py --checkpoint-dir ... --apply
"""

from __future__ import annotations

import argparse
import fcntl
import json
import os
import shutil
import sys
from contextlib import ExitStack
from datetime import UTC, datetime
from pathlib import Path

from gmx_historical_data.funding_state import (
    RESET_MARKER,
    global_cursor_polluted,
    prepare_scoped_checkpoint,
)

#: Same order as ``gmx-market-companions-refresh.sh``: BTC lock first, then the companions lock.
LOCK_NAMES = ("btc-refresh.lock", "market-companions.lock")
EXIT_POLLUTED = 3
EXIT_LOCKED = 75


def plan(checkpoint_dir: Path, to_block: int | None) -> dict:
    """Return the rewind plan: the all-market block cursor to restore, taken from the fee-per-size cursor by default."""
    factor = json.loads((checkpoint_dir / "funding_factor_checkpoint.json").read_text())
    if to_block is None:
        to_block = int(
            json.loads((checkpoint_dir / "fee_per_size_checkpoint.json").read_text())["last_block"]
        )
    return {
        "from_block": int(factor["last_block"]),
        "to_block": to_block,
        "rewind": to_block < int(factor["last_block"]),
        "markets_seen": factor.get("metadata", {}).get("markets_seen"),
        "polluted": global_cursor_polluted(checkpoint_dir),
    }


def _acquire_locks(stack: ExitStack, lock_dir: Path) -> bool:
    for name in LOCK_NAMES:
        handle = stack.enter_context(open(lock_dir / name, "a"))
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return False
    return True


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--checkpoint-dir", type=Path, default=Path("/srv/gmx/funding/arbitrum/checkpoints")
    )
    parser.add_argument(
        "--lock-dir",
        type=Path,
        help="directory of the refresh lock files (default: <checkpoint-dir>/../..)",
    )
    parser.add_argument(
        "--to-block", type=int, help="block to rewind to (default: fee_per_size cursor)"
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help=f"exit {EXIT_POLLUTED} while the global cursor is polluted",
    )
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args(argv)

    if args.check:
        if global_cursor_polluted(args.checkpoint_dir):
            print(
                "global funding_factor cursor is flagged polluted (markets_seen=1, no reset marker): "
                "run reset_funding_checkpoint.py --apply first (deploy/server/README.md)",
                file=sys.stderr,
            )
            return EXIT_POLLUTED
        return 0

    result = plan(args.checkpoint_dir, args.to_block)
    print(json.dumps(result))
    if not result["rewind"]:
        print("nothing to rewind")
        return 0
    if not args.apply:
        print("dry run: pass --apply to rewrite funding_factor_checkpoint.json")
        return 0

    lock_dir = args.lock_dir or args.checkpoint_dir.parents[1]
    with ExitStack() as stack:
        if not _acquire_locks(stack, lock_dir):
            print(
                "a funding refresh holds its lock; refusing to touch checkpoints", file=sys.stderr
            )
            return EXIT_LOCKED
        path = args.checkpoint_dir / "funding_factor_checkpoint.json"
        # Seed BTC first: once the global cursor moves back, BTC's own position would be lost.
        seeded = prepare_scoped_checkpoint(
            args.checkpoint_dir, "funding_factor", "BTC/USD", resume=True
        )
        stamp = f"{datetime.now(UTC):%Y%m%dT%H%M%SZ}"
        shutil.copy2(path, path.with_name(f"{path.name}.bak-{stamp}"))
        data = json.loads(path.read_text())
        data["last_block"] = result["to_block"]
        tmp = path.with_name(f".{path.name}.tmp")
        tmp.write_text(json.dumps(data, indent=2) + "\n")
        os.replace(tmp, path)
        marker = args.checkpoint_dir / RESET_MARKER
        marker.write_text(
            json.dumps(
                {
                    "reset_at": stamp,
                    "from_block": result["from_block"],
                    "to_block": result["to_block"],
                },
                indent=2,
            )
            + "\n"
        )
    print(f"BTC scoped checkpoint: {seeded}")
    print(f"rewound to block {result['to_block']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
