"""Weekly re-import: rebalance the daily catalog as a new version of both catalogs.

The daily runs only add files to existing pixels, and the margin and index don't
cover their alerts. Once a week, this re-imports the daily catalog as a new
version, with a margin and a ``diaSourceId`` index, in both trees, and makes it
current. One previous version is kept. Versions are UTC dates (see
:mod:`alert_archive.collection` for the layout).
"""

import logging
from pathlib import Path

import hats
from dask.distributed import Client

from ..collection import (
    DAILY,
    WEEKLY,
    collection_versions,
    current_catalog_dir,
    remove_versions,
    set_current_version,
    tree_dir,
)
from ..config import DaskConfig, PathConfig, get_default_config
from ..daily.increment import remove_orphan_files, update_metadata
from ..notify import send_email, weekly_skipped_summary
from ..pipeline import Pipeline
from ..state import PipelineState, new_run_id
from .reimport import build_version, copy_to_daily

logger = logging.getLogger(__name__)

WEEKLY_DASK = DaskConfig(n_workers=8, memory_limit="50GiB")
"""Dask settings for the re-import, on a whole milano node: fewer, bigger workers than the baseline's."""


class WeeklyPipeline(Pipeline):
    """Re-import the daily catalog as a new version of both catalogs and make it current."""

    def run(self, client: Client, tmp_dir: Path) -> Path | None:
        """Re-import the daily catalog as a new version and make it current.

        It reads the daily catalog's current main catalog
        (:func:`~alert_archive.collection.current_catalog_dir`). Holding the
        pipeline lock, it:

        1. skips, with an email, if the format-change flag is set, and refuses if
           the current version is already today's;
        2. deletes orphaned daily files and rebuilds the metadata from disk, so
           the re-import neither merges orphans nor counts deleted files;
        3. re-imports into ``weekly/<version>/``, with the margin and index
           (hats-import checks that no rows were lost);
        4. copies that into ``daily/<version>/``, in leaf directories;
        5. marks the merged runs consolidated;
        6. points the daily tree, the weekly tree and the root at the new version;
        7. deletes every version but the new and previous ones, in both trees.

        If a step before 6 fails, no pointer changes, and the next run (even a
        retry the same day) deletes the failed version's directories.

        Returns
        -------
        pathlib.Path or None
            The new weekly main catalog, or None if the format-change flag is set.

        Raises
        ------
        FileNotFoundError
            If the daily tree has no current version yet.
        ValueError
            If the current version is already today's, or the new version lost rows.
        alert_archive.state.LockHeldError
            If another job holds the pipeline lock.
        """
        paths = self.config.paths
        state = PipelineState(paths.state_dir)

        with state.lock("weekly"):
            if flag := state.format_change():
                logger.warning("Format-change flag set since %s; skipping the re-import.", flag["flagged_at"])
                send_email(*weekly_skipped_summary(flag))
                return None

            daily_tree, weekly_tree = tree_dir(paths, DAILY), tree_dir(paths, WEEKLY)
            source_dir = current_catalog_dir(paths)
            previous = source_dir.parent.name
            version = new_run_id(date_only=True)
            if version == previous:
                raise ValueError(
                    f"{source_dir} is already today's version. Versions are named by their date, "
                    "so the re-import runs at most once a day."
                )
            for tree in (daily_tree, weekly_tree):
                remove_versions(tree, {version})

            runs = state.runs()
            remove_orphan_files(source_dir, [r.file_name for r in runs if r.file_name])
            update_metadata(hats.read_hats(source_dir))

            catalog_dir = build_version(client, source_dir, weekly_tree, version, self.config.import_config)
            copy_to_daily(weekly_tree / version, daily_tree)

            state._mark_consolidated(r.run_id for r in runs if not r.consolidated)
            set_current_version(paths, version)
            logger.info("Version %s is now current.", version)
            for tree in (daily_tree, weekly_tree):
                remove_versions(tree, collection_versions(tree) - {version, previous})
        return catalog_dir


def main(root=None):
    """Run the re-import on the archive under ``root`` (by default the real one)."""
    paths = PathConfig() if root is None else PathConfig(root=root)
    config = get_default_config(paths=paths, dask=WEEKLY_DASK)
    return WeeklyPipeline(config).execute()
