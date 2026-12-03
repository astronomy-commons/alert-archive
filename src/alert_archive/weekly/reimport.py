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
from hats.catalog import TableProperties
from hats.pixel_math.spatial_index import SPATIAL_INDEX_COLUMN, SPATIAL_INDEX_ORDER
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
        # Needed until hats-import#764 is not released.
        addl_hats_properties={
            "hats_col_healpix": SPATIAL_INDEX_COLUMN,
            "hats_col_healpix_order": SPATIAL_INDEX_ORDER,
        },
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


def copy_to_daily(weekly_catalog_dir: Path, daily_tree: Path):
    """Copy the weekly catalog's version into the daily tree, with the main catalog in leaf directories.

    Raises
    ------
    ValueError
        If the daily catalog doesn't have as many rows as the weekly one.
    """
    weekly_version_dir = weekly_catalog_dir.parent
    daily_catalog_dir = daily_tree / weekly_version_dir.name / weekly_catalog_dir.name
    logger.info("Copying %s to %s...", weekly_version_dir, daily_catalog_dir.parent)
    shutil.copytree(weekly_version_dir, daily_catalog_dir.parent)

    _move_into_leaf_dirs(daily_catalog_dir)
    update_metadata(hats.read_hats(daily_catalog_dir))

    rows = hats.read_hats(daily_catalog_dir).catalog_info.total_rows
    expected = hats.read_hats(weekly_catalog_dir).catalog_info.total_rows
    if rows != expected:
        raise ValueError(f"{daily_catalog_dir} has {rows} rows, but the weekly catalog has {expected}")


def _move_into_leaf_dirs(catalog_dir: Path):
    """Move each ``Npix=N.parquet`` to ``Npix=N/Npix=N.parquet``, where the daily runs add their files."""
    for path in sorted((catalog_dir / "dataset").glob("Norder=*/Dir=*/Npix=*.parquet")):
        leaf_dir = path.with_suffix("")
        leaf_dir.mkdir()
        path.rename(leaf_dir / path.name)
    properties = TableProperties.read_from_dir(catalog_dir)
    properties.copy_and_update(npix_suffix="/").to_properties_file(catalog_dir)
