"""The collections and their versions.

The same versions are kept in two trees: ``weekly/``, with the main catalog in
flat files that any recent lsdb reads, and ``daily/``, in leaf directories the
daily runs add files to. Each version is a collection named by its ID, the UTC
date of the re-import that made it. Each tree's ``collection.properties`` points
at its current version, and the root's points into one of the trees::

    collections/
    ├── collection.properties                 -> weekly/<B>/... (or daily/<B>/...)
    ├── weekly/
    │   ├── collection.properties             -> <B>/rubin_alert_archive_<B>, ...
    │   ├── <A>/                              previous version, kept for users
    │   └── <B>/                              current version
    │       ├── collection.properties
    │       ├── rubin_alert_archive_<B>/      Npix=N.parquet
    │       ├── rubin_alert_archive_<B>_10arcs/
    │       └── rubin_alert_archive_<B>_diaSourceId/
    └── daily/                                the same, but the main catalog has
                                              Npix=N/Npix=N.parquet and Npix=N/<run_id>.parquet

The first version is the baseline's ``working/`` catalog, moved into ``daily/``
by :func:`adopt_working`, with no margin, index or weekly copy.
"""

import logging
import re
import shutil
from pathlib import Path

from hats.catalog.dataset.collection_properties import CollectionProperties

from .baseline import CATALOG_NAME
from .config import PathConfig
from .state import PipelineState, new_run_id, write_atomic

logger = logging.getLogger(__name__)

DAILY = "daily"
"""The catalog the daily runs add to. Over HTTP, only hats >= 0.11.3 reads it."""

WEEKLY = "weekly"
"""The last weekly re-import, which any recent lsdb reads."""

DEFAULT_CATALOG = WEEKLY
"""The catalog the root first points into. It stays there until ``alert-archive set-default`` moves it."""

VERSION_DIR = re.compile(r"\d{8}")
"""A version's directory name: its ID, e.g. ``20261107``."""


def collections_dir(paths: PathConfig) -> Path:
    """The collection users read and the pipeline maintains, ``collections/``."""
    return paths.root / "collections"


def tree_dir(paths: PathConfig, catalog: str) -> Path:
    """The tree of the daily or weekly catalog's versions."""
    return collections_dir(paths) / catalog


def current_catalog_dir(paths: PathConfig) -> Path:
    """The daily catalog's current main catalog, which the daily runs write to and the weekly re-import reads.

    Raises
    ------
    FileNotFoundError
        If the daily tree has no current version yet (see :func:`adopt_working`).
    """
    daily = tree_dir(paths, DAILY)
    if not (daily / "collection.properties").exists():
        raise FileNotFoundError(f"{daily} has no current version; move working/ in with adopt_working")
    return daily / CollectionProperties.read_from_dir(daily).hats_primary_table_url


def adopt_working(paths: PathConfig, version: str | None = None) -> Path:
    """Move ``working/`` into the daily tree as its first, current version, and return it.

    It lands in ``daily/<version>/rubin_alert_archive_<version>/`` (``version``
    defaults to today's UTC date). The weekly tree and the root get their
    pointers from the next re-import. It holds the pipeline lock, so no daily
    run writes at the same time.

    Raises
    ------
    FileExistsError
        If the daily tree already has a current version.
    FileNotFoundError
        If there's no ``working/`` to move.
    alert_archive.state.LockHeldError
        If another job holds the pipeline lock.
    """
    daily = tree_dir(paths, DAILY)
    with PipelineState(paths.state_dir).lock("adopt"):
        if (daily / "collection.properties").exists():
            raise FileExistsError(f"{daily} already has a current version")
        if not paths.working_dir.is_dir():
            raise FileNotFoundError(f"{paths.working_dir} doesn't exist")

        version = version or new_run_id(date_only=True)
        version_dir = daily / version
        catalog_dir = version_dir / f"{CATALOG_NAME}_{version}"
        version_dir.mkdir(parents=True)
        properties = CollectionProperties(name=version, hats_primary_table_url=catalog_dir.name)
        properties.to_properties_file(version_dir)
        logger.info("Moving %s to %s...", paths.working_dir, catalog_dir)
        paths.working_dir.rename(catalog_dir)
        _write_pointer(daily, version_dir)
    return catalog_dir


def default_catalog(paths: PathConfig) -> str:
    """The catalog the root points into, or :data:`DEFAULT_CATALOG` if it has no pointer yet."""
    collection_dir = collections_dir(paths)
    if not (collection_dir / "collection.properties").exists():
        return DEFAULT_CATALOG
    return CollectionProperties.read_from_dir(collection_dir).hats_primary_table_url.split("/")[0]


def set_current_version(paths: PathConfig, version: str):
    """Point the daily tree, then the weekly tree, then the root at a version that's complete in both trees.

    The root stays on the catalog it points into.
    """
    catalog = default_catalog(paths)
    for tree in (tree_dir(paths, DAILY), tree_dir(paths, WEEKLY)):
        _write_pointer(tree, tree / version)
    _write_pointer(collections_dir(paths), tree_dir(paths, catalog) / version)


def set_default_catalog(paths: PathConfig, catalog: str):
    """Point the root at the daily or weekly catalog's current version, holding the pipeline lock.

    Raises
    ------
    FileNotFoundError
        If that catalog has no current version yet.
    alert_archive.state.LockHeldError
        If another job holds the pipeline lock.
    """
    tree = tree_dir(paths, catalog)
    with PipelineState(paths.state_dir).lock("set-default"):
        if not (tree / "collection.properties").exists():
            raise FileNotFoundError(f"{tree} has no current version yet")
        version = CollectionProperties.read_from_dir(tree).hats_primary_table_url.split("/")[0]
        _write_pointer(collections_dir(paths), tree / version)


def _write_pointer(pointer_dir: Path, version_dir: Path):
    """Point ``pointer_dir`` at a version, in one atomic write of its ``collection.properties``.

    The version's paths are prefixed by its path from ``pointer_dir``, e.g. ``weekly/<B>/``.
    """
    properties = CollectionProperties.read_from_dir(version_dir)
    prefix = version_dir.relative_to(pointer_dir).as_posix()

    def in_version(path: str) -> str:
        return f"{prefix}/{path}"

    update = {
        "name": CATALOG_NAME,  # the version's own name is its ID
        "hats_primary_table_url": in_version(properties.hats_primary_table_url),
    }
    if properties.all_margins:  # the first version, from working/, has no margin or index
        update["all_margins"] = [in_version(m) for m in properties.all_margins]
        update["default_margin"] = in_version(properties.default_margin)
    if properties.all_indexes:
        update["all_indexes"] = {field: in_version(d) for field, d in properties.all_indexes.items()}
    current = properties.model_copy(update=update)
    # Not to_properties_file: users read this file, so it must be replaced atomically.
    lines = current.model_dump(by_alias=True, exclude_none=True)
    text = "".join(f"{key}={value}\n" for key, value in lines.items())
    write_atomic(pointer_dir / "collection.properties", text)


def collection_versions(collection_dir: Path) -> set[str]:
    """The IDs of the versions in the collection."""
    return {p.name for p in collection_dir.iterdir() if p.is_dir() and VERSION_DIR.fullmatch(p.name)}


def remove_versions(collection_dir: Path, versions: set[str]):
    """Delete the directories of the given versions, if they exist."""
    for version in sorted(versions):
        path = collection_dir / version
        if path.is_dir():
            logger.info("Deleting %s...", path)
            shutil.rmtree(path)
