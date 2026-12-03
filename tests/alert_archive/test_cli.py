import shutil

from alert_archive.cli import main
from alert_archive.collection import set_current_version
from alert_archive.config import PathConfig
from hats.catalog.dataset.collection_properties import CollectionProperties


def test_convert_from_avro(avro_alerts, unknown_format_alert, tmp_path, caplog):
    """convert-from-avro returns 1 if a chunk failed, so the Slurm job fails and emails."""
    args = [
        "convert-from-avro",
        "--out-dir",
        str(tmp_path / "landing"),
        "--archive-dir",
        str(avro_alerts),
        "--threads",
        "2",
    ]
    assert main(args) == 0
    assert caplog.messages[-1] == "done: 4 written, 0 already converted, 0 failed"

    (avro_alerts / "new").mkdir()
    shutil.copy(unknown_format_alert, avro_alerts / "new")
    assert main(args) == 1
    assert caplog.messages[-1] == "done: 0 written, 0 already converted, 1 failed"


def test_set_default(tmp_path):
    """set-default points the root at a catalog's current version."""
    paths = PathConfig(root=tmp_path)
    paths.state_dir.mkdir()

    for tree in (paths.daily_dir, paths.weekly_dir):
        version_dir = tree / "20261109"
        version_dir.mkdir(parents=True)
        CollectionProperties(name="20261109", hats_primary_table_url="cat").to_properties_file(version_dir)

    set_current_version(paths, "20261109")  # the root points into weekly/

    assert main(["set-default", "daily", "--root", str(tmp_path)]) == 0

    root = CollectionProperties.read_from_dir(paths.collections_dir)
    assert root.hats_primary_table_url == "daily/20261109/cat"
