# How the catalog is built

Rubin archives every alert it sends as a separate Avro file. A converter batches
new alerts into Parquet files, and a daily run adds those to the HATS catalog
that people query.

```mermaid
flowchart LR
    raw[("Raw alert archive<br/>Avro, one file per alert")]
    conv["Converter<br/>Avro → Parquet"]
    landing[("landing/<br/>Parquet chunks")]
    daily["Daily run"]
    daily_catalog[("collections/daily/<br/>current version")]
    weekly_catalog[("collections/weekly/<br/>current version")]
    users["Users<br/>public URL + USDF path"]
    weekly["Weekly re-import"]
    dump[("Parquet dump<br/>(history)")]
    first["Baseline + replay<br/>(one time)"]

    raw --> conv --> landing --> daily --> daily_catalog --> users
    daily_catalog --> weekly -->|new version| daily_catalog & weekly_catalog
    weekly_catalog --> users
    dump -.-> first -.->|moved in once| daily_catalog
```

## The stages

**Raw alert archive.** Rubin writes each alert to
`/sdf/data/rubin/shared/alert-archive/v2/alerts/<prefix>/<alertId>.avro.gz`,
where `<prefix>` is the first six digits of the alert ID. A prefix holds roughly
one night of alerts. The `v2` in this path is the archive's own version and
has nothing to do with our catalog's `rubin_alert_archive_v2`.

**Converter (in progress).** A cron job converts each new prefix directory into Parquet chunks
of up to 50,000 alerts and writes them to `landing/`. More info coming soon!

**Daily run.** This finds the chunks in `landing/`
that no run has ingested yet, checks that their alert format is one the catalog
supports, and adds their alerts to the daily catalog's current version. Each run writes one new file into
every catalog pixel it touches and updates the catalog's metadata. See
[The daily run](daily_run.md).

**The catalogs.** Users read `collections/`, published as
`/sdf/data/rubin/cosmicdata/lsdb/rubin_alert_archive` (a symlink)
and at <http://slac.data.lsdb.io:10942/lsdb/rubin_alert_archive/>. It holds two
catalogs with the same versions:

- `weekly/` changes only when the weekly re-import makes a new version. Its
  pixels are flat `Npix=<pixel>.parquet` files, which any recent LSDB reads.
- `daily/` also has every night's alerts since: each pixel is a directory, and
  each daily run adds a file to it. Over HTTP, it needs LSDB 0.12 or later.

The root's `collection.properties` points at the weekly catalog's current version, until
`alert-archive set-default daily` moves it (see [Runbook](runbook.md)). Each
catalog also opens on its own, e.g. `lsdb.open_catalog(".../rubin_alert_archive/daily")`.
The pointers change in place, so the symlink never changes.

**Weekly re-import.** The daily runs never split a pixel, and the margin and
`diaSourceId` index don't cover their alerts. Once a week, `scripts/weekly.sbatch`
re-imports the daily catalog's current version, repartitioned and with a margin
and index, as a new version of both catalogs named by its UTC date, and makes it
current. The previous version is kept and opens on its own, e.g.
`lsdb.open_catalog(".../rubin_alert_archive/weekly/20261031")`.
See {py:mod}`alert_archive.weekly.run`.

**Scheduling.** Cron starts the daily run every night at 05:07 Pacific, after
the converter (04:00) and before the nightly benchmarks (06:17). The weekly
re-import runs on Saturdays at 8am Pacific. See "Schedule" in `scripts/README.md`.

**Baseline and replay (one time).** The catalog was started from Neven's
Parquet dump of the archive, until alerts stopped flowing in mid-July 2026
(`/sdf/data/rubin/user/ncaplar/alert-parquet`; its last alert is from July 14):
a full import of its first chunks, then the rest replayed through the daily run,
one night at a time. You don't need either to run the pipeline. See
[How the catalog was first built](first_build.md).

## Where everything lives

Everything the pipeline reads and writes is under one root,
`/sdf/data/rubin/shared/lsdb_commissioning/rubin_alert_archive_v2/`:

```text
rubin_alert_archive_v2/
├── landing/
│   ├── manifest.json                         the converter's list of converted prefixes
│   └── 171141__00000000-00050000.parquet     <prefix>__<first>-<last>.parquet
├── state/
│   ├── ingested.jsonl                        one line per run: its chunks and alert counts
│   ├── format_change.json                    only while the format-change flag is set
│   └── lock                                  only while a run is in progress
└── collections/                              the HATS collections users read
    ├── collection.properties                 points into weekly/ (or daily/)
    ├── weekly/
    │   ├── collection.properties             points to the current version
    │   ├── 20261031/                         the previous version
    │   └── 20261107/                         the current version
    │       ├── collection.properties
    │       ├── rubin_alert_archive_20261107/ the main catalog
    │       │   ├── hats.properties, partition_info.csv, skymap.fits, ...
    │       │   └── dataset/Norder=<k>/Dir=<d>/Npix=<pixel>.parquet
    │       ├── rubin_alert_archive_20261107_10arcs/
    │       └── rubin_alert_archive_20261107_diaSourceId/
    └── daily/                                the same, but each pixel is a directory:
        └── 20261107/rubin_alert_archive_20261107/dataset/Norder=<k>/Dir=<d>/Npix=<pixel>/
            ├── Npix=<pixel>.parquet          alerts from the re-import
            └── 20261108T225212Z.parquet      alerts from one daily run, named by its run ID
```

Note that `state/` sits next to the catalog and not inside it. [State and notifications](state_and_notifications.md)
explains each file.

You may also see `baseline_*` and `replay_*` directories next to these. They're
backups of the catalog and its state from the baseline and the replay, kept
until we're fully confident in the live catalog.

## The code

| Module | What it does |
|---|---|
| {py:mod}`alert_archive.daily.run` | The daily run, from finding new chunks to the summary email |
| {py:mod}`alert_archive.daily.increment` | Writes a run's alerts into the catalog's pixels, rebuilds the skymaps and metadata, and cleans up after a crashed run |
| {py:mod}`alert_archive.reader` | Reads landing chunks into the catalog's shape: adds `ra`/`dec`, nests the sources, drops the image cutouts |
| {py:mod}`alert_archive.schema` | The alert formats the catalog supports (1000, 1100, 1101) and how alerts are cast to the catalog's columns |
| {py:mod}`alert_archive.state` | The ingested log, the format-change flag and the lock |
| {py:mod}`alert_archive.notify` | The emails each run sends |
| {py:mod}`alert_archive.config` | Paths, Dask settings and hats-import settings, with defaults for S3DF |
| {py:mod}`alert_archive.weekly.run` | The weekly re-import, from the lock to making the new version current |
| {py:mod}`alert_archive.weekly.reimport` | Re-imports the daily catalog as a new version with a margin and an index, and copies it into the daily catalog |
| {py:mod}`alert_archive.collection` | Finds the daily catalog's current version, makes a version current, points the root at either catalog, deletes old versions, and moves `working/` in once |
| {py:mod}`alert_archive.baseline` | The one-time baseline import |

The Slurm scripts that run them are in `scripts/`: `daily.sbatch`, `weekly.sbatch`
and `baseline.sbatch`. The replay's code was removed after the first build; see
[First build](first_build.md#where-the-code-went). For why the pipeline is built this way,
see the [design doc](../design/incremental_data_flow.md).
