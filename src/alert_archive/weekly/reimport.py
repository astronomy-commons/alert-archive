"""Re-import the daily catalog as a new version, with a margin and an index, in both trees.

:func:`build_version` writes the weekly version, in flat files, and
:func:`copy_to_daily` copies it into the daily tree, in leaf directories.

Needs the hats and hats-import fixes that let ``ImportArguments.reimport_from_hats``
read, and strictly validate, leaf pixel directories holding several files.
"""

import logging
import shutil
from pathlib import Path

import hats
from dask.distributed import Client
from hats.catalog.dataset.collection_properties import CollectionProperties
from hats_import import CollectionArguments, ImportArguments, pipeline_with_client

from ..baseline import CATALOG_NAME
from ..config import ImportConfig
from ..daily.increment import update_metadata

logger = logging.getLogger(__name__)

MARGIN_THRESHOLD = 10.0
"""Width of the margin catalog, in arcseconds."""

INDEX_COLUMN = "diaSourceId"
"""Column the index catalog is built on. Each alert has its own ``diaSourceId``."""


def build_version(
    client: Client,
    source_dir: Path,
    collection_dir: Path,
    version: str,
    import_config: ImportConfig,
) -> Path:
    """Re-import a catalog as a versioned collection, and return its main catalog.

    The main catalog, ``rubin_alert_archive_<version>``, is repartitioned to at
    most ``import_config.pixel_threshold`` rows per pixel, in flat files
    (``Npix=N.parquet``) that any recent lsdb can read over HTTP. hats-import
    then adds the margin and index and writes the version's
    ``collection.properties``.

    hats-import keeps ``source_dir``'s schema and raises a ``ValueError`` unless
    it reads as many rows as ``source_dir``'s metadata counts.
    """
    name = f"{CATALOG_NAME}_{version}"
    logger.info("Re-importing %s as %s/%s...", source_dir, version, name)
    import_args = ImportArguments.reimport_from_hats(
        source_dir,
        collection_dir / version,
        output_artifact_name=name,
        npix_suffix=".parquet",
        pixel_threshold=import_config.pixel_threshold,
        resume=False,
        simple_progress_bar=import_config.simple_progress_bar,
        # No summary images or pages (on by default since hats-import 0.12).
        create_skymap_png=False,
        create_partition_info_png=False,
        create_summary_html=False,
        create_summary_md=False,
    )
    pipeline_with_client(import_args, client)

    logger.info("Adding a %s arcsec margin and a %s index...", MARGIN_THRESHOLD, INDEX_COLUMN)
    catalog_dir = collection_dir / version / name
    collection_args = (
        CollectionArguments(
            output_path=collection_dir,
            output_artifact_name=version,
            simple_progress_bar=import_config.simple_progress_bar,
            # Also passed on to the margin and index imports.
            create_skymap_png=False,
            create_partition_info_png=False,
            create_summary_html=False,
            create_summary_md=False,
        )
        .catalog(catalog_path=catalog_dir)
        .add_margin(margin_threshold=MARGIN_THRESHOLD, is_default=True, resume=False)
        .add_index(indexing_column=INDEX_COLUMN, resume=False)
    )
    pipeline_with_client(collection_args, client)
    return catalog_dir


def copy_to_daily(weekly_version_dir: Path, daily_tree: Path):
    """Copy a weekly version into the daily tree, moving each ``Npix=N.parquet`` to ``Npix=N/Npix=N.parquet``.

    Raises
    ------
    ValueError
        If the copy doesn't have as many rows as the weekly main catalog.
    """
    daily_version_dir = daily_tree / weekly_version_dir.name
    logger.info("Copying %s to %s...", weekly_version_dir, daily_version_dir)
    shutil.copytree(weekly_version_dir, daily_version_dir)

    name = CollectionProperties.read_from_dir(weekly_version_dir).hats_primary_table_url
    weekly_info = hats.read_hats(weekly_version_dir / name).catalog_info
    daily_catalog_dir = daily_version_dir / name
    for path in sorted((daily_catalog_dir / "dataset").glob("Norder=*/Dir=*/Npix=*.parquet")):
        leaf_dir = path.with_suffix("")  # Npix=N
        leaf_dir.mkdir()
        path.rename(leaf_dir / path.name)
    weekly_info.copy_and_update(npix_suffix="/").to_properties_file(daily_catalog_dir)
    update_metadata(hats.read_hats(daily_catalog_dir))

    rows = hats.read_hats(daily_catalog_dir).catalog_info.total_rows
    if rows != weekly_info.total_rows:
        raise ValueError(
            f"{daily_catalog_dir} has {rows} rows, but the weekly one has {weekly_info.total_rows}"
        )
