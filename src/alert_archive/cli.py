"""The ``alert-archive`` command which the pipeline's jobs run.

Subcommands:

- ``convert-from-avro``: :mod:`alert_archive.convert_from_avro`.
- ``set-default``: :func:`alert_archive.collection.set_default_catalog`.
"""

import argparse
import logging
from collections import Counter
from pathlib import Path

from alert_archive import convert_from_avro
from alert_archive.collection import DAILY, WEEKLY, set_default_catalog
from alert_archive.config import PathConfig

logger = logging.getLogger(__name__)


def main(argv=None) -> int:
    """Run the command.

    Parameters
    ----------
    argv : list[str] or None
        Arguments, without the program name.

    Returns
    -------
    int
        Exit status: 0 on success, 1 if the step failed. Errors raise, so the log has their traceback.
    """
    args = _parser().parse_args(argv)
    logging.basicConfig(level=logging.WARNING, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("alert_archive").setLevel(logging.INFO)
    return args.handler(args)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="alert-archive", description="Run a step of the alert archive's pipeline."
    )
    commands = parser.add_subparsers(dest="command", required=True)

    convert_cmd = commands.add_parser(
        "convert-from-avro",
        help="convert the new raw Avro alerts to parquet chunks",
        description="Convert the archive subdirectories that are new. See scripts/README.md.",
    )
    convert_cmd.set_defaults(handler=_convert)
    convert_cmd.add_argument(
        "--out-dir",
        type=Path,
        required=True,
        help="directory for the chunks and manifest",
    )
    convert_cmd.add_argument(
        "--archive-dir",
        type=Path,
        default=convert_from_avro.ARCHIVE_DIR,
        help=f"default: {convert_from_avro.ARCHIVE_DIR}",
    )
    convert_cmd.add_argument(
        "--threads",
        type=int,
        default=convert_from_avro.THREADS,
        help=f"default: {convert_from_avro.THREADS}",
    )
    convert_cmd.add_argument(
        "--chunk-size",
        type=int,
        default=convert_from_avro.CHUNK_SIZE,
        help=f"alerts per chunk, for a new output directory; default: {convert_from_avro.CHUNK_SIZE}",
    )

    default_cmd = commands.add_parser(
        "set-default",
        help="point the root of collections/ at the daily or weekly catalog",
    )
    default_cmd.set_defaults(handler=_set_default)
    default_cmd.add_argument("catalog", choices=[DAILY, WEEKLY])
    default_cmd.add_argument("--root", type=Path, default=PathConfig().root, help="default: the real archive")
    return parser


def _convert(args) -> int:
    """Convert the new archive subdirectories. Returns 1 if a chunk failed."""
    results = convert_from_avro.update(args.out_dir, args.archive_dir, args.threads, args.chunk_size)
    counts = Counter(r.status for r in results)
    logger.info(
        "done: %d written, %d already converted, %d failed",
        counts["written"],
        counts["exists"],
        counts["failed"],
    )
    return 1 if counts["failed"] else 0


def _set_default(args) -> int:
    """Point the root at the given catalog."""
    set_default_catalog(PathConfig(root=args.root), args.catalog)
    return 0
