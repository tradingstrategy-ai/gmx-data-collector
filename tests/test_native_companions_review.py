"""Review defects of the native companion refresh (#89): holes, shrinkage, backups, migration, locks."""

from __future__ import annotations

import json
import os
import stat
import sys
from datetime import datetime, timedelta
from pathlib import Path

import polars as pl
import pytest

from gmx_historical_data import funding_release, funding_state
from gmx_historical_data.funding_state import scoped_checkpoint_path
from gmx_historical_data.native_companions import refresh_native_companions
from tests._funding_release_fixtures import HOUR, hours, write_companion, write_futures
from tests.test_native_companions import NOW, OLD_TIP, START, TIP, _root

REPO = Path(__file__).parents[1]
sys.path.insert(0, str(REPO / "scripts"))


def _write_rates(
    root: Path, symbol: str, stamps: list[datetime], *, unknown: set[datetime] = frozenset()
) -> None:
    rates = root / "funding" / "arbitrum" / "rates" / symbol
    rates.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        {
            "timestamp": stamps,
            "funding_rate_hourly": [1e-6] * len(stamps),
            "longs_pay_shorts": [None if s in unknown else True for s in stamps],
        }
    ).with_columns(pl.col("timestamp").dt.replace_time_zone("UTC")).write_parquet(
        rates / "1h.parquet"
    )


def _all_stamps() -> list[datetime]:
    return hours(START, int((TIP - START) / HOUR) + 1)


# --- defect 3: grading must see holes and shrinkage -------------------------------------------------


def test_recent_hole_in_the_funding_source_fails_the_symbol(tmp_path: Path) -> None:
    root = _root(tmp_path)
    hole = {TIP - timedelta(hours=h) for h in range(24, 72)}
    _write_rates(root, "AAVE", [s for s in _all_stamps() if s not in hole])
    before = (root / "futures" / "AAVE_USDC_USDC-8h-funding_rate.feather").read_bytes()

    report = refresh_native_companions(root, apply=True, now=NOW)

    assert report["failed"] == ["AAVE"]
    assert any("hole" in p for p in report["grades"]["AAVE"]["problems"])
    assert (root / "futures" / "AAVE_USDC_USDC-8h-funding_rate.feather").read_bytes() == before


def test_dropping_published_rows_fails_instead_of_shrinking_the_published_file(
    tmp_path: Path,
) -> None:
    root = _root(tmp_path)
    old = hours(START, int((OLD_TIP - START) / HOUR) + 1)
    unknown = set(old[100:125])  # 25 hours the source cannot give a direction for
    _write_rates(root, "AAVE", _all_stamps(), unknown=unknown)
    published = root / "futures" / "AAVE_USDC_USDC-8h-funding_rate.feather"
    rows_before = pl.read_ipc(published, memory_map=False).height

    report = refresh_native_companions(root, apply=True, now=NOW)

    assert report["failed"] == ["AAVE"]
    assert any("rows" in p for p in report["grades"]["AAVE"]["problems"])
    assert pl.read_ipc(published, memory_map=False).height == rows_before
    assert report["dropped_rejected_hours"]["AAVE"] >= 25


def test_publish_backs_up_replaced_files_and_prunes_old_backups(tmp_path: Path) -> None:
    root = _root(tmp_path)
    old_dir = root / "research" / "companion-backups" / "20260101T000000Z"
    old_dir.mkdir(parents=True)
    (old_dir / "x.feather").write_bytes(b"x")
    published = root / "futures" / "AAVE_USDC_USDC-8h-funding_rate.feather"
    original = published.read_bytes()

    report = refresh_native_companions(root, apply=True, now=NOW)

    backups = sorted(
        p for p in (root / "research" / "companion-backups").iterdir() if p.name != old_dir.name
    )
    assert len(backups) == 1
    assert (backups[0] / published.name).read_bytes() == original
    assert not old_dir.exists()
    assert report["backup"] == str(backups[0])


def test_report_marks_the_mark_series_as_an_oracle_candle_proxy(tmp_path: Path) -> None:
    root = _root(tmp_path)

    report = refresh_native_companions(root, apply=True, now=NOW)

    assert report["mark_source"] == "oracle_candle_proxy"
    assert report["grades"]["AAVE"]["mark_source"] == "oracle_candle_proxy"
    on_disk = json.loads((root / "funding" / "market_companion_refresh.json").read_text())
    assert on_disk["mark_source"] == "oracle_candle_proxy"
    assert "dropped_rejected_hours" in on_disk


def test_published_files_are_group_writable_0660(tmp_path: Path) -> None:
    root = _root(tmp_path)
    old = os.umask(0o077)
    try:
        refresh_native_companions(root, apply=True, now=NOW)
    finally:
        os.umask(old)
    for name in ("AAVE_USDC_USDC-1h-mark.feather", "AAVE_USDC_USDC-8h-funding_rate.feather"):
        assert stat.S_IMODE((root / "futures" / name).stat().st_mode) == 0o660
    status = root / "funding" / "market_companion_refresh.json"
    assert stat.S_IMODE(status.stat().st_mode) == 0o660


def test_naive_candle_timestamps_do_not_crash_the_grade(tmp_path: Path) -> None:
    root = _root(tmp_path)
    path = root / "futures" / "AAVE_USDC_USDC-1h-futures.feather"
    frame = pl.read_ipc(path, memory_map=False).with_columns(
        pl.col("date").dt.replace_time_zone(None)
    )
    frame.write_ipc(path)

    report = refresh_native_companions(root, now=NOW)

    assert report["grades"]["AAVE"]["status"] in {"ok", "failed"}


def test_live_symbol_without_any_8h_funding_is_reported_missing(tmp_path: Path) -> None:
    root = _root(tmp_path)
    write_futures(
        root / "futures", "ANT", START, int((TIP - START) / HOUR) + 1
    )  # live, no rates, no -8h- file

    report = refresh_native_companions(root, now=NOW)

    assert "ANT" in report["failed"]
    assert report["missing_8h_funding"] == ["ANT"]


# --- nits in funding_release.stage_companions -------------------------------------------------------


def test_8h_history_is_seeded_when_the_source_starts_later(tmp_path: Path) -> None:
    """The source holds only the recent hours; the older history exists only under the -8h- name."""
    root = tmp_path / "gmx"
    count = int((TIP - START) / HOUR) + 1
    write_futures(root / "futures", "AAVE", START, count)
    _write_rates(root, "AAVE", hours(START + timedelta(days=20), count - 20 * 24))
    write_companion(root / "futures", "AAVE", "funding_rate", hours(START, 10 * 24), tf="8h")

    funding_release.stage_companions(root, tmp_path / "stage")

    staged = (
        funding_release.companion_dir(tmp_path / "stage") / "AAVE_USDC_USDC-1h-funding_rate.feather"
    )
    assert pl.read_ipc(staged, memory_map=False)["date"].min() == START


def test_8h_history_is_merged_even_when_a_1h_file_also_exists(tmp_path: Path) -> None:
    """XAUT.v2 case: a -1h- file exists beside the older -8h- history; neither may be lost."""
    root = tmp_path / "gmx"
    count = int((TIP - START) / HOUR) + 1
    write_futures(root / "futures", "AAVE", START, count)
    _write_rates(root, "AAVE", hours(START + timedelta(days=20), count - 20 * 24))
    write_companion(root / "futures", "AAVE", "funding_rate", hours(START, 10 * 24), tf="8h")
    write_companion(
        root / "futures", "AAVE", "funding_rate", hours(START + timedelta(days=10), 5 * 24), tf="1h"
    )

    funding_release.stage_companions(root, tmp_path / "stage")

    staged = (
        funding_release.companion_dir(tmp_path / "stage") / "AAVE_USDC_USDC-1h-funding_rate.feather"
    )
    dates = pl.read_ipc(staged, memory_map=False)["date"]
    assert dates.min() == START
    assert START + timedelta(days=12) in dates.to_list()


# --- defect 1: checkpoint migration -----------------------------------------------------------------


def prepare_scoped_checkpoint(*args, **kwargs):
    return funding_state.prepare_scoped_checkpoint(*args, **kwargs)


def _checkpoints(
    tmp_path: Path, *, factor: int = 529_972_506, fee: int | None = 517_764_114, seen: int = 1
) -> Path:
    cp = tmp_path / "checkpoints"
    cp.mkdir()
    (cp / "funding_factor_checkpoint.json").write_text(
        json.dumps(
            {
                "symbol": "funding_factor_all",
                "last_block": factor,
                "last_timestamp": 1796353081,
                "total_events": 5,
                "metadata": {"markets_seen": seen},
            }
        )
    )
    if fee is not None:
        (cp / "fee_per_size_checkpoint.json").write_text(
            json.dumps(
                {
                    "symbol": "fee_per_size_all",
                    "last_block": fee,
                    "last_timestamp": 1792824232,
                    "total_events": 9,
                    "metadata": {"markets_seen": 74},
                }
            )
        )
    return cp


def test_scoped_checkpoint_path_is_case_insensitive(tmp_path: Path) -> None:
    assert (
        scoped_checkpoint_path(tmp_path, "funding_factor", "btc/usd")
        == tmp_path / "funding_factor_checkpoint.BTC.json"
    )
    assert (
        scoped_checkpoint_path(tmp_path, "funding_factor", " Btc ")
        == tmp_path / "funding_factor_checkpoint.BTC.json"
    )


def test_btc_scoped_checkpoint_is_seeded_from_the_global_cursor_on_resume(tmp_path: Path) -> None:
    cp = _checkpoints(tmp_path)

    path = prepare_scoped_checkpoint(cp, "funding_factor", "BTC/USD", resume=True)

    assert path == cp / "funding_factor_checkpoint.BTC.json"
    assert json.loads(path.read_text())["last_block"] == 529_972_506


def test_other_symbols_start_from_the_fee_per_size_cursor_not_the_polluted_global(
    tmp_path: Path,
) -> None:
    cp = _checkpoints(tmp_path)

    path = prepare_scoped_checkpoint(cp, "funding_factor", "AAVE/USD", resume=True)

    assert json.loads(path.read_text())["last_block"] == 517_764_114


def test_other_symbol_without_a_clean_cursor_is_not_seeded(tmp_path: Path) -> None:
    cp = _checkpoints(tmp_path, fee=None)

    path = prepare_scoped_checkpoint(cp, "funding_factor", "AAVE/USD", resume=True)

    assert not path.exists()


def test_seeding_never_overwrites_and_needs_resume(tmp_path: Path) -> None:
    cp = _checkpoints(tmp_path)
    assert not prepare_scoped_checkpoint(cp, "funding_factor", "BTC/USD", resume=False).exists()
    existing = cp / "funding_factor_checkpoint.BTC.json"
    existing.write_text(json.dumps({"last_block": 7}))
    prepare_scoped_checkpoint(cp, "funding_factor", "btc/usd", resume=True)
    assert json.loads(existing.read_text())["last_block"] == 7


def test_unfiltered_runs_keep_the_global_checkpoint(tmp_path: Path) -> None:
    cp = _checkpoints(tmp_path)
    assert (
        prepare_scoped_checkpoint(cp, "funding_factor", None, resume=True)
        == cp / "funding_factor_checkpoint.json"
    )


@pytest.mark.parametrize("script", ["extract_funding_factor.py", "extract_funding_fee_per_size.py"])
def test_extractors_seed_through_prepare_scoped_checkpoint(script: str) -> None:
    text = (REPO / "scripts" / script).read_text()
    assert "prepare_scoped_checkpoint(" in text
    assert "resume=args.resume" in text


# --- defect 4: reset footgun ------------------------------------------------------------------------


def test_reset_seeds_btc_scoped_before_rewinding_and_marks_the_cursor_trusted(
    tmp_path: Path,
) -> None:
    import reset_funding_checkpoint as reset

    cp = _checkpoints(tmp_path)
    assert reset.main(["--checkpoint-dir", str(cp), "--check"]) != 0  # polluted: markets_seen == 1

    assert reset.main(["--checkpoint-dir", str(cp), "--lock-dir", str(tmp_path), "--apply"]) == 0

    assert (
        json.loads((cp / "funding_factor_checkpoint.BTC.json").read_text())["last_block"]
        == 529_972_506
    )
    assert (
        json.loads((cp / "funding_factor_checkpoint.json").read_text())["last_block"] == 517_764_114
    )
    assert reset.main(["--checkpoint-dir", str(cp), "--check"]) == 0


def test_reset_refuses_while_a_refresh_holds_the_lock(tmp_path: Path) -> None:
    import fcntl

    import reset_funding_checkpoint as reset

    cp = _checkpoints(tmp_path)
    with open(tmp_path / "market-companions.lock", "w") as held:
        fcntl.flock(held, fcntl.LOCK_EX)
        assert (
            reset.main(["--checkpoint-dir", str(cp), "--lock-dir", str(tmp_path), "--apply"]) != 0
        )
    assert (
        json.loads((cp / "funding_factor_checkpoint.json").read_text())["last_block"] == 529_972_506
    )


def test_clean_global_cursor_passes_the_check(tmp_path: Path) -> None:
    import reset_funding_checkpoint as reset

    cp = _checkpoints(tmp_path, seen=74)
    assert reset.main(["--checkpoint-dir", str(cp), "--check"]) == 0


# --- defect 2: locks --------------------------------------------------------------------------------


def _script() -> str:
    return (REPO / "deploy/server/gmx-market-companions-refresh.sh").read_text()


def test_refresh_script_takes_the_btc_lock_before_its_own_and_gates_on_the_reset_marker() -> None:
    text = _script()
    assert text.index("btc-refresh.lock") < text.index("market-companions.lock")
    assert "reset_funding_checkpoint.py" in text and "--check" in text
    assert text.index("--check") < text.index("extract_unified_funding.py")


def test_refresh_service_is_ordered_after_the_btc_job_without_killing_it() -> None:
    unit = (REPO / "deploy/systemd/user/gmx-market-companions-refresh.service").read_text()
    assert "After=" in unit and "gmx-btc-funding-refresh.service" in unit
    assert "Conflicts=" not in unit
    assert "TimeoutStartSec=90min" in unit


def test_readme_has_the_ordered_runbook() -> None:
    text = (REPO / "deploy/server/README.md").read_text()
    assert "PR notes" not in text
    text = text[text.index("Reset runbook") :]
    steps = [
        "reset_funding_checkpoint.py --check",
        "--apply",
        "market_companion_refresh.json",
        "enable --now",
    ]
    positions = [text.index(s) for s in steps]
    assert positions == sorted(positions)
