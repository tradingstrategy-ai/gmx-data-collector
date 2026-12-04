#!/usr/bin/env python3
"""Refresh mark and funding companions of the non-BTC/ETH markets on the native server root.

Dry run unless ``--apply``. Exit 1 when any live market cannot be brought current (stale funding
source, missing export), so the systemd unit fails and the data guard sees it.

    python scripts/refresh_native_companions.py --gmx-root /srv/gmx            # dry run, writes nothing
    python scripts/refresh_native_companions.py --gmx-root /srv/gmx --apply
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from gmx_historical_data.native_companions import DEFAULT_EXCLUDE, refresh_native_companions


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--gmx-root", type=Path, default=Path("/srv/gmx"))
    parser.add_argument(
        "--apply", action="store_true", help="publish passing symbols (default: dry run)"
    )
    parser.add_argument("--symbol", action="append", help="restrict to this symbol (repeatable)")
    parser.add_argument("--exclude", action="append", default=list(DEFAULT_EXCLUDE))
    parser.add_argument("--stage-root", type=Path, help="scratch directory (default: temp dir)")
    parser.add_argument("--max-funding-age-hours", type=float, default=12.0)
    args = parser.parse_args(argv)
    report = refresh_native_companions(
        args.gmx_root,
        apply=args.apply,
        symbols=args.symbol,
        exclude=tuple(args.exclude),
        stage_root=args.stage_root,
        max_funding_age_hours=args.max_funding_age_hours,
    )
    summary = {k: report[k] for k in ("status", "applied", "checked", "mark_source")}
    summary |= {
        "ok": len(report["ok"]),
        "skipped": report["skipped"],
        "failed": report["failed"],
        "published": len(report["published"]),
        "missing_8h_funding": report["missing_8h_funding"],
        "backup": report["backup"],
    }
    print(json.dumps(summary))
    for symbol in report["failed"]:
        print(
            f"FAILED {symbol}: {'; '.join(report['grades'][symbol]['problems'])}", file=sys.stderr
        )
    return 1 if report["failed"] else 0


if __name__ == "__main__":
    sys.exit(main())
