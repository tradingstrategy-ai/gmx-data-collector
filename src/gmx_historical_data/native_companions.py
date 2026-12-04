"""Refresh the GMX mark and funding companions of every market on the native server root.

The native systemd jobs collect candles (``gmx-ohlcv-collection``) and the
BTC/ETH funding companions, but nothing refreshed the mark and funding
feathers of the other markets once the legacy cron path stopped on 2026-10-24.
Replays and the data guard read ``{SYMBOL}_USDC_USDC-1h-mark.feather`` and
``{SYMBOL}_USDC_USDC-8h-funding_rate.feather`` (the hourly funding export under
Freqtrade's ``funding_fee_timeframe`` name), so they went stale silently.

:func:`refresh_native_companions` stages both with the shared exporter
(:func:`gmx_historical_data.funding_release.stage_companions`), grades every
symbol against its own source tips, and publishes only the symbols that pass.
It is a dry run unless ``apply`` is set and never touches ``funding/``.
"""

from __future__ import annotations

import json
import logging
import os
import shutil
import tempfile
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import polars as pl

from gmx_historical_data.funding_release import _futures_symbols, companion_dir, stage_companions

logger = logging.getLogger(__name__)

#: BTC and ETH have their own publishers (``gmx-btc-funding-refresh``, ``gmx-btc-eth-archive-refresh``).
DEFAULT_EXCLUDE = ("BTC", "ETH")
STATUS_FILE = "market_companion_refresh.json"
_Q = "USDC_USDC"
#: The published ``-1h-mark`` is a copy of the oracle candle (volume 0), not an exchange mark price.
#: Consumers (live-vs-backtest) must be able to see that, so it is stated in every report.
MARK_SOURCE = "oracle_candle_proxy"
BACKUP_DIR = "research/companion-backups"
BACKUP_RETENTION = timedelta(days=14)
#: Holes are judged over this recent window; older gaps are history the source never had.
HOLE_WINDOW = timedelta(days=45)
FILE_MODE = 0o660
FILE_GROUP = "data"


def _utc(value: datetime | None) -> datetime | None:
    """Treat a naive timestamp as UTC (feathers written without a timezone)."""
    if value is None:
        return None
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def _read_frame(path: Path) -> pl.DataFrame | None:
    if not path.is_file():
        return None
    return pl.read_ipc(path, memory_map=False)


def _last_date(path: Path) -> datetime | None:
    if not path.is_file():
        return None
    frame = pl.read_ipc(path, columns=["date"], memory_map=False)
    return None if frame.is_empty() else _utc(frame["date"].max())


def _lost_rows(published_path: Path, staged: pl.DataFrame) -> int:
    """Published bars that the staged file no longer has (rows dropped, or a shorter file)."""
    published = _read_frame(published_path)
    if published is None or published.is_empty():
        return 0
    return (
        published.select("date")
        .unique()
        .join(staged.select("date").unique(), on="date", how="anti")
        .height
    )


def _recent_hole_hours(frame: pl.DataFrame, tip: datetime) -> int:
    """Missing hourly bars inside the recent window ending at ``tip``."""
    dates = sorted(_utc(d) for d in frame["date"].unique().to_list() if d is not None)
    dates = [d for d in dates if d >= tip - HOLE_WINDOW]
    return sum(
        int((b - a) / timedelta(hours=1)) - 1
        for a, b in zip(dates, dates[1:])
        if b - a > timedelta(hours=1)
    )


def _grade(
    symbol: str,
    futures: Path,
    staged: Path,
    now: datetime,
    max_funding_age: timedelta,
    max_futures_age: timedelta,
) -> dict[str, Any]:
    """Grade one staged symbol. ``status`` is ``ok``, ``skipped`` (market not live) or ``failed``.

    A symbol fails on a stale tip, a hole in the recent window, or a staged file with fewer rows than the
    one already published (history must never shrink silently).
    """
    candle_tip = _last_date(futures / f"{symbol}_{_Q}-1h-futures.feather")
    base = {"mark_source": MARK_SOURCE}
    if candle_tip is None or candle_tip < now - max_futures_age:
        return {
            **base,
            "status": "skipped",
            "reason": "futures_not_live",
            "problems": [],
            "futures_tip": candle_tip and candle_tip.isoformat(),
        }
    problems: list[str] = []
    mark_path = staged / f"{symbol}_{_Q}-1h-mark.feather"
    mark_tip = _last_date(mark_path)
    if mark_tip is None or mark_tip < candle_tip:
        problems.append(f"mark ends {mark_tip} before candles {candle_tip}")
    mark = _read_frame(mark_path)
    if mark is not None and mark_tip is not None:
        if holes := _recent_hole_hours(mark, mark_tip):
            problems.append(
                f"mark has {holes} missing hourly bars (hole) in the last {HOLE_WINDOW.days} days"
            )
        if lost := _lost_rows(futures / f"{symbol}_{_Q}-1h-mark.feather", mark):
            problems.append(
                f"mark rows lost: {lost} published rows are missing from the staged file"
            )
    funding_path = staged / f"{symbol}_{_Q}-1h-funding_rate.feather"
    funding_tip = _last_date(funding_path)
    if funding_tip is None:
        problems.append("no funding export")
    else:
        if funding_tip < now - max_funding_age:
            problems.append(f"funding ends {funding_tip}, older than {max_funding_age}")
        frame = pl.read_ipc(funding_path, memory_map=False)
        if frame["date"].n_unique() != frame.height:
            problems.append("duplicate funding timestamps")
        if frame["close"].null_count():
            problems.append("null funding rates")
        if holes := _recent_hole_hours(frame, funding_tip):
            problems.append(
                f"funding has {holes} missing hourly bars (hole) in the last {HOLE_WINDOW.days} days"
            )
        if lost := _lost_rows(futures / f"{symbol}_{_Q}-8h-funding_rate.feather", frame):
            problems.append(
                f"funding rows lost: {lost} published rows are missing from the staged file"
            )
    return {
        **base,
        "status": "failed" if problems else "ok",
        "problems": problems,
        "futures_tip": candle_tip.isoformat(),
        "mark_tip": mark_tip and mark_tip.isoformat(),
        "funding_tip": funding_tip and funding_tip.isoformat(),
    }


def _share(path: Path, group: str | None) -> None:
    """Make a published file ``0660`` and owned by the shared data group (best effort on the group)."""
    os.chmod(path, FILE_MODE)
    if group:
        try:
            shutil.chown(path, group=group)
        except (LookupError, PermissionError, OSError):
            logger.warning("could not set group %s on %s", group, path)


def _backup(symbols: list[str], futures: Path, backup_root: Path, now: datetime) -> Path | None:
    """Copy the files about to be replaced into ``backup_root/<stamp>`` and prune backups older than 14 days."""
    backup_root.mkdir(parents=True, exist_ok=True)
    backup = backup_root / now.strftime("%Y%m%dT%H%M%SZ")
    copied = 0
    for symbol in symbols:
        for name in (f"{symbol}_{_Q}-1h-mark.feather", f"{symbol}_{_Q}-8h-funding_rate.feather"):
            if (futures / name).is_file():
                backup.mkdir(exist_ok=True)
                shutil.copy2(futures / name, backup / name)
                copied += 1
    for path in sorted(backup_root.iterdir()):
        try:
            stamp = datetime.strptime(path.name, "%Y%m%dT%H%M%SZ").replace(tzinfo=UTC)
        except ValueError:
            continue
        if path.is_dir() and stamp < now - BACKUP_RETENTION:
            shutil.rmtree(path, ignore_errors=True)
    return backup if copied else None


def _publish(symbol: str, staged: Path, futures: Path, group: str | None = FILE_GROUP) -> list[str]:
    """Atomically replace one symbol's mark and ``-8h-`` funding feathers. Never writes a ``-1h-funding_rate``."""
    pairs = (
        (staged / f"{symbol}_{_Q}-1h-mark.feather", futures / f"{symbol}_{_Q}-1h-mark.feather"),
        (
            staged / f"{symbol}_{_Q}-1h-funding_rate.feather",
            futures / f"{symbol}_{_Q}-8h-funding_rate.feather",
        ),
    )
    written = []
    for source, target in pairs:
        tmp = target.with_name(f".{target.name}.refresh-tmp")
        shutil.copy2(source, tmp)
        _share(tmp, group)
        os.replace(tmp, target)
        written.append(target.name)
    return written


def refresh_native_companions(
    gmx_root: Path,
    *,
    apply: bool = False,
    now: datetime | None = None,
    symbols: list[str] | None = None,
    exclude: tuple[str, ...] = DEFAULT_EXCLUDE,
    stage_root: Path | None = None,
    max_funding_age_hours: float = 12.0,
    max_futures_age_hours: float = 12.0,
    group: str | None = FILE_GROUP,
) -> dict[str, Any]:
    """Stage, grade and (with ``apply``) publish mark and funding companions.

    :param gmx_root: Native data root holding ``futures/`` and ``funding/arbitrum/rates``.
    :param apply: Publish the symbols that pass. Default is a dry run (nothing under ``gmx_root`` is written).
    :param symbols: Restrict to these symbols (default: every market with a 1h futures feather).
    :param exclude: Symbols owned by another publisher.
    :param stage_root: Scratch directory (default: a fresh temp dir, removed afterwards).
    :param max_funding_age_hours: A funding export older than this fails its symbol.
    :param max_futures_age_hours: A market whose candles are older than this is skipped as not live.
    :returns: Report with per-symbol grades; ``failed`` lists symbols that need attention.
    """
    gmx_root = Path(gmx_root)
    now = now or datetime.now(UTC)
    futures = gmx_root / "futures"
    scratch = Path(stage_root) if stage_root else Path(tempfile.mkdtemp(prefix="gmx-companions-"))
    try:
        available = _futures_symbols(futures)
        chosen = [s for s in available if s not in exclude and (not symbols or s in symbols)]
        # ``stage_companions`` enumerates every futures symbol; narrow it by staging a view of the root.
        view = scratch / "view"
        _link_view(gmx_root, view, chosen)
        export = stage_companions(view, scratch / "stage")
        staged = companion_dir(scratch / "stage")
        grades = {
            s: _grade(
                s,
                futures,
                staged,
                now,
                timedelta(hours=max_funding_age_hours),
                timedelta(hours=max_futures_age_hours),
            )
            for s in chosen
        }
        published: dict[str, list[str]] = {}
        backup: Path | None = None
        if apply:
            passing = [s for s, g in grades.items() if g["status"] == "ok"]
            backup = _backup(passing, futures, gmx_root / BACKUP_DIR, now)
            for symbol in passing:
                published[symbol] = _publish(symbol, staged, futures, group)
        # Live symbols that have no ``-8h-`` funding file and cannot get one from this run.
        missing = sorted(
            s
            for s, g in grades.items()
            if g["status"] != "skipped"
            and g["status"] != "ok"
            and not (futures / f"{s}_{_Q}-8h-funding_rate.feather").is_file()
        )
        failed = sorted(s for s, g in grades.items() if g["status"] == "failed")
        report = {
            "status": "failed" if failed else "ok",
            "applied": apply,
            "mark_source": MARK_SOURCE,
            "updated_at": now.isoformat(),
            "checked": len(chosen),
            "ok": sorted(s for s, g in grades.items() if g["status"] == "ok"),
            "failed": failed,
            "skipped": sorted(s for s, g in grades.items() if g["status"] == "skipped"),
            "grades": grades,
            "published": published,
            "backup": str(backup) if backup else None,
            "dropped_rejected_hours": export.get("dropped_rejected_hours", {}),
            "missing_8h_funding": missing,
            "export_failures": export["failures"] + export["mark_failures"],
        }
        if apply:
            status_dir = gmx_root / "funding"
            status_dir.mkdir(parents=True, exist_ok=True)
            tmp = status_dir / f".{STATUS_FILE}.tmp"
            tmp.write_text(json.dumps(report, indent=2) + "\n")
            _share(tmp, group)
            os.replace(tmp, status_dir / STATUS_FILE)
        return report
    finally:
        if stage_root is None:
            shutil.rmtree(scratch, ignore_errors=True)


def _link_view(gmx_root: Path, view: Path, symbols: list[str]) -> None:
    """Build ``view/`` with symlinks to the real roots, narrowed to ``symbols`` for ``futures/``."""
    futures_view = view / "futures"
    futures_view.mkdir(parents=True)
    for path in (gmx_root / "futures").iterdir():
        if any(path.name.startswith(f"{s}_{_Q}-") for s in symbols):
            (futures_view / path.name).symlink_to(path)
    for name in ("funding", "snapshots"):
        if (gmx_root / name).exists():
            (view / name).symlink_to(gmx_root / name)
