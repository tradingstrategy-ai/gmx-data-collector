#!/usr/bin/env python3
"""Rewind the global funding-factor cursor that a market-filtered run advanced past other markets' events.

Before ``scoped_checkpoint_path`` a ``--market BTC/USD --resume`` run saved the chain tip into
``funding_factor_checkpoint.json`` while collecting only BTC events, so an all-market ``--resume`` would
start after every other market's events since the last all-market run. Raw appends deduplicate on
``(block_number, log_index)``, so re-reading from an older block is safe.

Dry run unless ``--apply`` (the old file is kept as ``.bak-<UTC stamp>``).

    python scripts/reset_funding_checkpoint.py --checkpoint-dir /srv/gmx/funding/arbitrum/checkpoints
    python scripts/reset_funding_checkpoint.py --checkpoint-dir ... --apply
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
from datetime import UTC, datetime
from pathlib import Path


def plan(checkpoint_dir: Path, to_block: int | None) -> dict:
    """Return the rewind plan: the all-market block cursor to restore, taken from the fee-per-size cursor by default."""
    factor = json.loads((checkpoint_dir / "funding_factor_checkpoint.json").read_text())
    if to_block is None:
        to_block = int(json.loads((checkpoint_dir / "fee_per_size_checkpoint.json").read_text())["last_block"])
    return {
        "from_block": int(factor["last_block"]),
        "to_block": to_block,
        "rewind": to_block < int(factor["last_block"]),
        "markets_seen": factor.get("metadata", {}).get("markets_seen"),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--checkpoint-dir", type=Path, default=Path("/srv/gmx/funding/arbitrum/checkpoints"))
    parser.add_argument("--to-block", type=int, help="block to rewind to (default: fee_per_size cursor)")
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args(argv)
    result = plan(args.checkpoint_dir, args.to_block)
    print(json.dumps(result))
    if not result["rewind"]:
        print("nothing to rewind")
        return 0
    if not args.apply:
        print("dry run: pass --apply to rewrite funding_factor_checkpoint.json")
        return 0
    path = args.checkpoint_dir / "funding_factor_checkpoint.json"
    shutil.copy2(path, path.with_name(f"{path.name}.bak-{datetime.now(UTC):%Y%m%dT%H%M%SZ}"))
    data = json.loads(path.read_text())
    data["last_block"] = result["to_block"]
    tmp = path.with_name(f".{path.name}.tmp")
    tmp.write_text(json.dumps(data, indent=2) + "\n")
    os.replace(tmp, path)
    print(f"rewound to block {result['to_block']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
