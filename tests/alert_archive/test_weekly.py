import shutil
from pathlib import Path

import hats
import lsdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from alert_archive.baseline import CATALOG_NAME
from alert_archive.collection import collection_versions, current_catalog_dir
from alert_archive.config import ImportConfig, PathConfig, get_default_config
from alert_archive.daily.increment import (
    consolidated_file_name,
    leaf_files,
    update_metadata,
    update_skymaps,
)
from alert_archive.daily.run import DailyPipeline
from alert_archive.state import PipelineState, RunRecord
from alert_archive.weekly import run as weekly_run
from alert_archive.weekly.reimport import INDEX_COLUMN, copy_to_daily
from alert_archive.weekly.run import WEEKLY_DASK, WeeklyPipeline, main
from conftest import ADOPTED, shift_ids
from dask.distributed import Client

BASELINE_ROWS = 12
"""Alerts in the baseline: the whole sample (see data/README.md)."""

DAILY_ROWS = 3
"""Alerts :func:`add_daily_run` adds."""

PIXEL_THRESHOLD = 4
"""Rows per partition for the re-import, small enough to split the sample alerts."""

DAILY_RUN = "20261102T225212Z"
"""The run ID of a daily run after the baseline."""

FIRST_WEEKLY = "20261107"
"""The version the test re-imports make."""

SECOND_WEEKLY = "20261114"
"""The version the re-import a week later makes."""


def run_weekly(config, version):
    """Run the weekly re-import as if on the day ``version``, with a small in-process Dask client."""
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(weekly_run, "new_run_id", lambda date_only=False: version)
        with Client(n_workers=1, threads_per_worker=1, processes=False) as client:
            return WeeklyPipeline(config).run(client, config.paths.tmp_dir)


def add_daily_run(config) -> Path:
    """Add the run :data:`DAILY_RUN` as the daily pipeline leaves it: a file, a log line, fresh metadata.

    The file goes into the first pixel and holds copies of its first alerts,
    with new, higher ``diaSourceId``s so every alert stays unique. Returns the file's path.
    """
    catalog_dir = current_catalog_dir(config.paths)
    first_file = next(iter(leaf_files(catalog_dir).values()))[0]
    table = shift_ids(pq.ParquetFile(first_file).read().slice(0, DAILY_ROWS), 10**15)
    path = first_file.parent / f"{DAILY_RUN}.parquet"
    pq.write_table(table, path)
    run = RunRecord(DAILY_RUN, started=DAILY_RUN, chunks=["chunk"], num_rows=DAILY_ROWS)
    PipelineState(config.paths.state_dir).append_run(run)
    update_skymaps(hats.read_hats(catalog_dir))
    update_metadata(hats.read_hats(catalog_dir))
    return path


def flat_files(catalog_dir) -> list[Path]:
    """A catalog's flat pixel files, ``Npix=N.parquet``."""
    return sorted((Path(catalog_dir) / "dataset").glob("Norder=*/Dir=*/Npix=*.parquet"))


def read_alerts(catalog_dir) -> pa.Table:
    """Every alert in a catalog's files, flat or in leaf directories, sorted by ``diaSourceId``."""
    files = [path for pixel_files in leaf_files(catalog_dir).values() for path in pixel_files]
    files += flat_files(catalog_dir)
    return pa.concat_tables(pq.ParquetFile(path).read() for path in files).sort_by(INDEX_COLUMN)


def assert_same_alerts(actual: pa.Table, expected: pa.Table):
    """Check two tables have the same schema and the same values in every row.

    The rows are compared by their ``repr``, in which NaN equals NaN: the nested
    float columns have NaNs, which ``Table.equals`` treats as different.
    """
    assert actual.schema.equals(expected.schema)
    assert [repr(row) for row in actual.to_pylist()] == [repr(row) for row in expected.to_pylist()]


def logged_runs(config) -> dict[str, RunRecord]:
    """The runs in the ingested log, by run ID."""
    return {run.run_id: run for run in PipelineState(config.paths.state_dir).runs()}


@pytest.fixture
def config(v2_config):
    """:func:`v2_config`'s copy of the adopted baseline, with a pixel threshold the sample alerts exceed."""
    return get_default_config(
        paths=v2_config.paths, import_config=ImportConfig(pixel_threshold=PIXEL_THRESHOLD)
    )


def test_weekly_makes_new_version_current(config):
    """A re-import merges the daily runs into a new version, rebalanced and with a margin and an
    index, flat in the weekly tree and in leaf directories in the daily tree, and makes it current."""
    paths = config.paths
    previous_dir = current_catalog_dir(paths)
    add_daily_run(config)
    alerts = read_alerts(previous_dir)

    weekly_catalog = run_weekly(config, FIRST_WEEKLY)

    name = f"{CATALOG_NAME}_{FIRST_WEEKLY}"
    assert weekly_catalog == paths.weekly_dir / FIRST_WEEKLY / name
    daily_catalog = current_catalog_dir(paths)
    assert daily_catalog == paths.daily_dir / FIRST_WEEKLY / name

    # The weekly catalog has every alert, in more, smaller pixels, each one flat file.
    assert_same_alerts(read_alerts(weekly_catalog), alerts)
    files = flat_files(weekly_catalog)
    assert len(files) > 1
    for path in files:
        assert pq.read_metadata(path).num_rows <= PIXEL_THRESHOLD
    assert hats.read_hats(weekly_catalog).catalog_info.npix_suffix == ".parquet"

    # The daily catalog has the same pixels, in the leaf directories the daily runs add files to.
    assert_same_alerts(read_alerts(daily_catalog), alerts)
    daily_files = leaf_files(daily_catalog)
    assert set(daily_files) == set(hats.read_hats(weekly_catalog).get_healpix_pixels())
    for pixel, pixel_files in daily_files.items():
        assert [p.name for p in pixel_files] == [consolidated_file_name(pixel)]
    assert hats.read_hats(daily_catalog).catalog_info.npix_suffix == "/"

    # The root and both trees open with their margin and index.
    daily_alert = alerts[INDEX_COLUMN][-1].as_py()  # the highest ID is a daily run's
    for path in (paths.collections_dir, paths.daily_dir, paths.weekly_dir):
        catalog = lsdb.open_catalog(path)
        assert catalog.margin is not None
        assert len(catalog.id_search(values={INDEX_COLUMN: daily_alert}).compute()) == 1

    assert all(run.consolidated for run in logged_runs(config).values())


def test_daily_run_after_weekly(config, raw_alerts):
    """The real daily run adds its alerts to the new version the re-import made in the daily tree."""
    run_weekly(config, FIRST_WEEKLY)
    landing = config.paths.landing_dir
    landing.mkdir()
    pq.write_table(shift_ids(raw_alerts.slice(0, 4), 1), landing / "313629__00000000-00000004.parquet")

    with Client(n_workers=1, threads_per_worker=1, processes=False) as client:
        record = DailyPipeline(config).run(client, config.paths.tmp_dir, email=False)

    assert record.num_rows == 4
    catalog_dir = current_catalog_dir(config.paths)
    assert catalog_dir.parent.name == FIRST_WEEKLY
    assert hats.read_hats(catalog_dir).catalog_info.total_rows == BASELINE_ROWS + 4


def test_weekly_keeps_previous_version(config):
    """The version the re-import read is kept and still opens on its own; older ones are deleted."""
    add_daily_run(config)
    paths = config.paths
    for tree in (paths.daily_dir, paths.weekly_dir):
        (tree / "20261025").mkdir(parents=True)  # a version older than the current one

    run_weekly(config, FIRST_WEEKLY)

    assert collection_versions(paths.daily_dir) == {ADOPTED, FIRST_WEEKLY}
    assert collection_versions(paths.weekly_dir) == {FIRST_WEEKLY}
    previous = lsdb.open_catalog(paths.daily_dir / ADOPTED)
    assert len(previous.compute()) == BASELINE_ROWS + DAILY_ROWS


def test_failed_weekly_changes_nothing(config, monkeypatch):
    """A re-import that fails after building the version leaves every pointer and the log as they were,
    and a retry the same day replaces the directories it left behind."""
    paths = config.paths
    run_weekly(config, FIRST_WEEKLY)
    add_daily_run(config)
    dirs = (paths.collections_dir, paths.daily_dir, paths.weekly_dir)
    pointers = [d / "collection.properties" for d in dirs]
    before = [p.read_bytes() for p in pointers]

    def copy_then_fail(*args):
        copy_to_daily(*args)
        raise RuntimeError("failed on purpose")

    with monkeypatch.context() as mp:
        mp.setattr(weekly_run, "copy_to_daily", copy_then_fail)
        with pytest.raises(RuntimeError, match="failed on purpose"):
            run_weekly(config, SECOND_WEEKLY)

    assert [p.read_bytes() for p in pointers] == before
    assert not logged_runs(config)[DAILY_RUN].consolidated

    catalog_dir = run_weekly(config, SECOND_WEEKLY)

    assert current_catalog_dir(paths).parent.name == SECOND_WEEKLY
    assert len(read_alerts(catalog_dir)) == BASELINE_ROWS + DAILY_ROWS
    for tree in (paths.daily_dir, paths.weekly_dir):
        assert collection_versions(tree) == {FIRST_WEEKLY, SECOND_WEEKLY}


def test_copy_to_daily_checks_rows(config, tmp_path):
    """A daily copy with fewer rows than the weekly catalog is refused."""
    weekly_catalog = run_weekly(config, FIRST_WEEKLY)
    shutil.copytree(weekly_catalog.parent, tmp_path / "weekly" / FIRST_WEEKLY)
    broken = tmp_path / "weekly" / FIRST_WEEKLY / weekly_catalog.name
    flat_files(broken)[0].unlink()

    with pytest.raises(ValueError, match="rows, but"):
        copy_to_daily(broken, tmp_path / "daily")


def test_weekly_runs_once_a_day(config):
    """A second re-import on the current version's day would have to delete it, so it's refused."""
    catalog_dir = current_catalog_dir(config.paths)

    with pytest.raises(ValueError, match="at most once a day"):
        run_weekly(config, ADOPTED)

    assert current_catalog_dir(config.paths) == catalog_dir


def test_weekly_skips_while_format_change_flagged(config, monkeypatch):
    """With the format-change flag set, nothing is written and an email says why."""
    emails = []
    monkeypatch.setattr(weekly_run, "send_email", lambda subject, body: emails.append((subject, body)))
    state = PipelineState(config.paths.state_dir)
    state.flag_format_change(DAILY_RUN, {"unknown": [9999]})

    assert run_weekly(config, FIRST_WEEKLY) is None

    assert collection_versions(config.paths.daily_dir) == {ADOPTED}
    assert not config.paths.weekly_dir.exists()
    [(subject, body)] = emails
    assert "weekly: skipped, format-change flag set since" in subject
    assert DAILY_RUN in body


def test_weekly_deletes_orphans(config):
    """Files left by a crashed daily run are deleted, not merged: their chunks get ingested again."""
    daily_file = add_daily_run(config)
    orphan = daily_file.with_name("20261103T225212Z.parquet")  # a later run, not in the log
    shutil.copy(daily_file, orphan)

    catalog_dir = run_weekly(config, FIRST_WEEKLY)

    assert not orphan.exists()
    assert len(read_alerts(catalog_dir)) == BASELINE_ROWS + DAILY_ROWS


def test_weekly_rebuilds_stale_metadata(config):
    """A re-ingest deletes a run's files but leaves them counted in the metadata, which would
    fail hats-import's row check, so the re-import rebuilds the metadata first."""
    source_dir = current_catalog_dir(config.paths)
    add_daily_run(config)
    PipelineState(config.paths.state_dir).reingest_runs(source_dir, [DAILY_RUN])
    assert hats.read_hats(source_dir).catalog_info.total_rows == BASELINE_ROWS + DAILY_ROWS  # stale

    catalog_dir = run_weekly(config, FIRST_WEEKLY)

    assert hats.read_hats(catalog_dir).catalog_info.total_rows == BASELINE_ROWS


def test_main_defaults_to_weekly_dask(monkeypatch, tmp_path):
    """``main`` uses the bigger Dask settings, on the real root or the one given."""
    seen = []
    monkeypatch.setattr(WeeklyPipeline, "execute", lambda self: seen.append(self.config))
    main()
    main(str(tmp_path))
    assert [c.dask for c in seen] == [WEEKLY_DASK, WEEKLY_DASK]
    assert [c.paths.root for c in seen] == [PathConfig().root, tmp_path]
