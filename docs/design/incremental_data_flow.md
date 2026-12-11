# Incremental alert archive: data flow

Draft design for nightly updates to the alert archive HATS catalog.
Weekly re-import and publishing are tracked in
[lsdb#1536](https://github.com/astronomy-commons/lsdb/issues/1536).

```mermaid
flowchart TD
    %% ---------- sources ----------
    subgraph SRC["Alert source"]
        LIVE[("Live alert archive<br/>Avro .avro.gz, 1 file per alert<br/><i>new path TBD</i>")]
        DUMP[("Existing parquet dump<br/>(Neven's 50k-alert chunks)")]
    end

    %% ---------- black box ----------
    BB["Avro → parquet converter<br/>(our copy of Neven's script, refactored)<br/>emits only new alerts, keeps all fields,<br/>adds schemaId from the Avro header"]
    LAND[("Landing dir<br/>parquet batches + manifest")]

    LIVE --> BB --> LAND
    DUMP -.->|"replay chunk by chunk<br/>(backfill + mock)"| LAND

    %% ---------- bootstrap ----------
    BASE["Baseline build: full hats-import<br/>of the Jun 26 chunks (baseline.py)"]
    DUMP --> BASE
    WORK[("Daily catalog<br/>Npix=N/ directories, 1101 columns<br/>main table only, grows nightly")]
    BASE --> WORK

    %% ---------- daily ----------
    subgraph DAILY["Daily pipeline (this repo)"]
        D1["Find unprocessed batches<br/>(compare with ingested-file list)"]
        D2["AlertReader transform<br/>add ra/dec, struct → nested, drop cutouts"]
        D3["Cast to catalog columns (1101)<br/>stop before writing on unknown format"]
        D4["Write Npix=N/&lt;run_id&gt;.parquet,<br/>update skymaps + metadata,<br/>add batches to ingested list<br/>(ppdb-hats increment.py)"]
        D1 --> D2 --> D3 --> D4
        D3 -->|"unknown format"| FLAG["Stop the run, write nothing,<br/>set format-change flag + email"]
    end

    LAND --> D1
    D4 --> WORK

    %% ---------- weekly (lsdb#1536) ----------
    subgraph WEEKLY["Weekly re-import, Saturday (lsdb#1536)"]
        W0{"Format-change<br/>flag set?"}
        W1["Merge each leaf dir's nightly files,<br/>rebalance, rebuild margin + diaSourceId index"]
        W2["hats-import validates<br/>the row count"]
        W3["Atomic promote<br/>(keep the previous version for rollback)"]
        SKIP["Skip this week + email"]
        W0 -->|no| W1 --> W2 --> W3
        W0 -->|yes| SKIP
    end

    WORK --> W0
    FLAG -.-> W0
    HUMAN["Human: add the new format;<br/>if the catalog schema changes,<br/>re-import everything;<br/>clear the flag, re-run weekly"]
    FLAG --> HUMAN
    SKIP --> HUMAN
    HUMAN -.-> W0

    PUB[("Published collection<br/>lsdb_commissioning/rubin_alert_archive_v2/")]
    W3 --> PUB
    PUB --> USERS["Users, nightly benchmarks"]
    WORK -.->|"daily updates<br/>(stale margin + index)"| USERS

    %% ---------- styling ----------
    classDef reuse fill:#d7ecd9,stroke:#2e7d32,color:#000
    classDef new fill:#dbe7f7,stroke:#1f5fa8,color:#000
    classDef tbd fill:#fbe6c9,stroke:#b26a00,color:#000,stroke-dasharray:4 3
    classDef fmt fill:#f6d5d5,stroke:#b3261e,color:#000
    class BASE,D2,D4 reuse
    class D1,D3,BB new
    class FLAG,SKIP,HUMAN,W0 fmt
    class LIVE tbd
```

Key: green = existing code (from the notebook or ppdb-hats), blue = new code
for this repo, red = alert-format-change handling, orange dashed = not settled yet.

## Decisions

### Catalog and storage

- **The frozen catalog is not touched or reused.** The new catalog is rebuilt
  in a new directory from the parquet dump: a baseline hats-import of the
  first chunks, then the remaining chunks replayed through the daily pipeline.
  The replay is also the mock source until live alerts flow, and it tests the
  increment code on real alerts. Its files fall into four write dates: 347
  from Jun 26 (the baseline), then 87 from Jul 13, 10 from Jul 21 and 66 from
  Jul 31 (to replay). The dump has 20.6M rows but only 16.5M unique alerts.
  The extra rows are exact copies, in chunks with 5-digit alertId prefixes.
  The frozen catalog, as rebuilt on 2026-10-20, holds exactly those
  16.5M alerts, so after the replay both catalogs should have the same alerts.
- **Location:** `/sdf/data/rubin/shared/lsdb_commissioning/rubin_alert_archive_v2/`,
  holding `collections/`, the collections users read and the pipeline writes to.
- **The baseline** (`baseline.py`) imports the 263 Jun 26 chunks with 6-digit
  prefixes (10.77M alerts) into an empty `working/` with hats-import. They are
  picked by name: all of them sort before every later chunk, up to
  `170587__00100000-00138048.parquet`. The 84 chunks with 5-digit prefixes
  (`17005__*`, `17006__*`) are skipped, and the replay must skip them too:
  the raw archive filed those alerts twice, so every one is also in a 6-digit
  chunk. It
  refuses to run if `working/` exists or the ingested log already has runs, and it
  stops on any format change. The import is logged as one run in
  `ingested.jsonl`, so the replay skips its chunks. The catalog is named
  `rubin_alert_archive` and has the frozen catalog's default columns.
  Partitions hold at most 200k rows (hats-import's `pixel_threshold`). The
  frozen catalog's largest partition is just under that, so it was probably
  built the same way. A 1 GiB `byte_pixel_threshold` was tried first, but
  hats-import's in-memory size estimate is large for these alerts, so it made
  1,417 partitions of about 8k rows.
  It's run once as a Slurm job, `scripts/baseline.sbatch` (usage in its header).
- **The replay** (`mock/replay.py`) feeds the dump's later chunks (72 alertId
  prefixes, 5.69M alerts) through the daily run, one prefix per run, since a
  prefix is roughly one night. For each prefix it copies the chunks into
  `landing/` and runs the daily pipeline, so the replay takes the same path as
  live alerts. Daily runs during the replay don't email; the replay sends one
  summary at the end. It skips prefixes that are already ingested, so it can be
  stopped and resubmitted, and it stops at the first format change. Chunks
  already in `landing/` (e.g. from the converter) get ingested with the first
  night. Run it with `scripts/replay.sbatch`. (Both were removed after the
  first build; commit `4ab5fea` is the last one that has them.)
- **The daily run** (`daily/run.py`), under the lock: stops if the
  format-change flag is set, removes orphans, finds landing chunks not yet
  ingested, checks every chunk's format from its parquet footer, then imports
  them with hats-import aligned to the daily catalog's pixels
  (`existing_pixels`) and writes them in with `write_partitions`. Chunks not
  named `<6-digit prefix>__<start>-<end>.parquet` are skipped and reported,
  which keeps out duplicate directories like `17005/`. A run with nothing new
  is still logged and emailed, so a missing email means a missing run.
- **File naming follows ppdb-hats.** Each pixel is a leaf directory. Its
  consolidated file, written by the baseline and later by each weekly
  re-import, keeps hats-import's default name `Npix=<pixel>.parquet`. Each
  daily run adds a `<run_id>.parquet` next to it.
- **The daily catalog's first version** is the baseline's `working/`, moved
  into `collections/daily/` once by `collection.adopt_working`, without a margin
  or index. From then on, the daily run and the weekly re-import only use the
  daily catalog's current version.
- **The weekly re-import** (`weekly/run.py`) re-imports the daily catalog's
  current version as a new version, named by its UTC date, so at most one a day.
  Each version is a collection of its own: the main catalog (at most 200k rows
  per pixel), a 10 arcsec margin and a `diaSourceId` index. It's written to
  `collections/weekly/` in flat files, and copied to `collections/daily/` for
  the daily runs to add to. It marks the merged runs `consolidated` before the
  swap, so none is ingested twice, then points both catalogs and the root at the
  new version and keeps only the previous version. If it fails before the swap,
  the collections are unchanged.
- **Pipeline state** lives in `rubin_alert_archive_v2/state/`, outside the
  catalog so it survives the weekly re-import:
  - `ingested.jsonl`: one line per daily run, with the run ID, its start
    time, its input chunks, its row count and its `schemaId` counts. It also
    lists the chunks the run skipped, with their errors, so the summary email
    can say how long a chunk has been failing. Only the input chunks count as
    ingested. Each run's files are named `<run ID>.parquet` (not by date), so
    the log doesn't store file names, and a manual re-run can't overwrite an
    earlier run's files.
    Re-ingesting a run (`PipelineState.reingest_runs`) deletes its files and
    takes it off the log, e.g. to redo runs that wrote bad data after a bug
    fix. The skymaps and metadata still count those files until the next
    daily run rebuilds them from disk. The baseline's run and every run a
    weekly re-import merges are marked `consolidated` (their alerts are in the
    `Npix=<pixel>.parquet` files), so re-ingesting them is refused.
  - `format_change.json`: present only while flagged. Its existence is the flag.
  - `lock`: an atomic lock file so the daily and weekly jobs never overlap.
    If a job dies without removing it, nothing breaks it automatically: the
    next job fails loudly until a person checks and deletes it.

### Input and alert formats

- **The converter lives in this package.** It's our own copy of Neven's
  Avro → parquet script, refactored as needed. It is responsible for the
  "only new alerts" guarantee, for keeping every field, and for writing a
  per-alert `schemaId` column read from the Avro header (bytes 1–4).
- **`schemaId` is mocked for now.** Neven's dump has no format ID and uses
  one uniform column set: no 1101 fields, and every field nullable. So the
  mock infers it from the columns: the newest known format whose columns
  match exactly, or unknown if none do. 1000 and 1100 differ only in
  nullability, so the dump can't tell them apart. It doesn't matter here,
  because both cast to the catalog the same way. The catalog stores the
  inferred value, so alerts from the dump are all labelled `1100`, including
  any that were really `1000`. The real value replaces the
  mock once the converter rewrite lands. The 170xxx raw Avro files are still on
  disk, so the real IDs could be recovered later if needed.
- **Format 1101 is supported.** The new catalog uses the 1101 columns. Rows
  from 1000/1100 alerts get nulls for the four new `diaSource` fields
  (`exposureTime`, `reliabilityVersion`, `trailAlgorithm`, `trail_flag`).
  `prvDiaSources` reuses the `diaSource` definition, so it gets the same four fields.
- **Format 1102 is ingested without its new fields, for now.** 1102 (from
  2026-11-11) adds seven `diaSource`/`prvDiaSources` fields
  (`mixedInstruments`, `pixelFlags_spike`, `templateInstrument`,
  `templateMjdMin`/`Mean`/`Max`, `templateVersion`) and changes nothing else.
  The catalog keeps the 1101 columns (`CATALOG_SCHEMA_ID`), and 1102 alerts
  are ingested with those seven fields dropped. Dropping fields of a known
  newer format isn't a format change; any other dropped field still is.
  Adding the fields means raising `CATALOG_SCHEMA_ID` and re-importing the
  whole catalog. The raw Avro alerts keep the values until then.
- **`ssSource` and `mpc_orbits` are left out for now (may revisit).** All three
  alert formats include them for solar-system alerts (about 21% of alerts),
  but Neven's dump and the frozen catalog drop them. These values exist only
  in the raw Avro alerts; the converter strips them before writing parquet,
  so nothing downstream can recover them. Revisit this when we port the
  converter, where we can choose to keep them. Adding them later changes
  the catalog's columns, which needs a full re-import.
- **Unknown alert formats stop the pipeline.** Users can read the daily catalog
  directly, so best-effort rows would reach them the same day. When a daily run
  finds an alert format it doesn't know, it writes nothing, sets the
  format-change flag and sends an email. While the flag is set, daily runs stop
  and the Saturday re-import skips (and emails). Nothing bad is written, so the
  unknown chunks simply stay off the ingested list. A person then:
  1. adds the format;
  2. if the new format changes the catalog's columns, re-imports the whole
     catalog (or upgrades every file) to the new schema, since every file must
     share one schema;
  3. clears the flag. The next daily run ingests the waiting chunks normally.

  The daily run checks each chunk's format from its parquet footer before
  importing anything: the columns go through the same conversion as the
  alerts, and the format IDs come from the `schemaId` column (or the mock).
  Values that fail to convert can only be found by reading the alerts; that
  stops the import with an error but doesn't set the flag. We expect this at
  most once or twice over the next few months, so it is meant to be an all-hands
  event rather than handled automatically. (Decided 2026-10-29; this replaces
  "keep ingesting best effort".)
- **One schema for every file.** `write_partitions` checks each night's
  partitions against the catalog's `_common_metadata` schema, nested fields
  included, and fails if a column or type differs. If only some partitions
  differ, it deletes the night's files already written, so nothing is left.
  Only nullability and field order are cast to match. This also catches
  schema drift that isn't a new alert format, e.g. from a library upgrade.
  `update_metadata` writes `partition_info.csv` and `hats.properties` before
  combining the footers into `_metadata`, so if that ever fails, the pixels
  and row counts are already right.

### Operations

- **Notification:** email via `mail`, to a configurable list of recipients.
  It starts with olynn@andrew.cmu.edu; others can be added as wanted.
- **Safe re-runs:** after writing, the daily run recomputes the metadata from
  the files on disk rather than adding to the old totals (unlike ppdb-hats):
  the pixel list from the leaf directories, row counts and max rows from the
  parquet footers, `_metadata` and the per-partition column statistics from
  the same footers, and the skymaps from each file's spatial index column. A
  run that crashes and is repeated can't double-count rows, and runs deleted
  by a re-ingest drop out at the next update. The rebuild reads the whole
  catalog every night: about 4 s for the skymaps (16.5M rows of ra/dec) and
  2 s for the parquet metadata (227 files) today.
  How it scales is tracked in an issue ([#22](https://github.com/lincc-frameworks/alert-archive/issues/22)).
- **Orphaned files:** a run that crashes after writing its files but before
  adding itself to `ingested.jsonl` leaves files that no run owns. Its chunks
  get ingested again next time, so the daily run deletes leaf files whose
  names aren't in the log before it ingests. A pixel's consolidated
  `Npix=<pixel>.parquet` is never an orphan. True orphans always come from one
  crashed run, newer than every logged run, so the cleanup refuses to delete
  anything else. A truncated log or a stray file then stops the run instead
  of deleting the catalog.

### Error handling

Failures are loud. A problem with some of the data doesn't stop the rest
from being ingested, except an unknown alert format, which stops everything
(see "Unknown alert formats stop the pipeline"). Each failure is handled at
the smallest level that contains it:

| Level | Example | What happens | How it's recovered |
|---|---|---|---|
| **Format** | A new alert format changes a field's type, or adds or removes fields | The run writes nothing, sets the format-change flag and sends an email. Daily runs and the weekly re-import stop while the flag is set. | Add the format; if the catalog's columns change, re-import the whole catalog; clear the flag. The waiting chunks were never logged, so the next run ingests them. |
| **Chunk** | A chunk whose footer can't be read, or with an unexpected name | That chunk is skipped and its error recorded; every other chunk is ingested. | Automatic: a skipped chunk never enters `ingested.jsonl`, so the next nightly run finds it again. If it needs a code fix, the first run after the fix picks it up. |
| **Run** | Catalog not writable, disk full, lock held, a chunk that breaks only once its alerts are read | The run stops with an error rather than risk a half-written catalog. Files it already wrote are removed by the next run's orphan cleanup. | Fix the cause and re-run. Safe because metadata is recomputed from disk. |

- **One summary email per run**, not one per error. It lists format changes
  (with the fields that differ), skipped chunks with their errors,
  and chunks that have kept failing ("failing since <date>"), so a chunk that
  fails every night doesn't look like news each time.
- **Schema checks happen at development time.** `avro_schema_to_arrow` raises
  on any Avro feature it doesn't support. It only runs on our own copies of the
  known schema files, so that error shows up in tests, never in a nightly run.
- **Where each part lives:** `schema.py` doesn't catch errors or send email.
  It returns the converted table plus a report of what it dropped, filled
  or set to null, and which `schemaId`s it saw. The daily run decides what to
  do per chunk, and `notify.py` sends the email.
- **Not handled yet: individual bad alerts.** An alert without usable `ra`/`dec`
  can't be placed on the sky. The dump marks both as non-null, so we don't
  expect this. If it happens, those rows could go to
  `state/rejected/<run_id>.parquet` with a reason column.

### Accepted trade-offs (for now)

- **Pixel growth is acceptable for now.** The daily import never splits existing
  pixels. It only adds new pixels for alerts outside the current coverage.
  Pixels keep growing until the weekly re-import. While a format-change flag
  is set, the daily runs stop too, so nothing grows while the merge waits.
- **Stale margin and index are acceptable for now.** They are rebuilt only by
  the weekly re-import. Users reading the daily catalog between re-imports
  can miss crossmatches with new alerts near pixel boundaries, and
  `id_search` by `diaSourceId` doesn't find alerts added since the last
  re-import.
- **Users can read the daily catalog directly.** It is updated daily, with no
  snapshot in between, so readers see the run as it happens:
  - While a daily run is writing, new files in existing pixels show up at
    once, but new pixels, row counts and skymaps catch up only when the run
    updates the metadata at its end.
  - A reader that opened the catalog before files were deleted, by a
    re-ingest or the orphan cleanup, can hit `FileNotFoundError`. Reopening
    the catalog fixes it.
  - The metadata files (`partition_info.csv`, `hats.properties`,
    `_metadata`, `_common_metadata`, `per_partition_statistics.parquet` and
    the skymaps) are overwritten in place. A reader that opens the catalog
    while one is being written, a window of a few seconds per night, can
    get a parse error or miss pixels. Reopening fixes it. Writing each file
    to a temporary name and renaming it into place would close this, but we
    think it isn't worth the extra code yet. Followed up in an issue (#24).

## Open questions

- **Source:** what is the new path of the live archive, and are alerts flowing yet?
- **Converter (deferred):** for now the pipeline starts from parquet chunks in
  the landing dir. Notes for when we port Neven's `import_alerts.py`:
  - It imports two helper modules, `probe` and `avro_to_arrow`, that we don't
    have yet. They contain the decoding and `build_canonical_schema`.
  - It builds tables with `pa.Table.from_pylist(records, schema=CANON)`, which
    silently drops keys missing from the fixed schema. That is probably why the dump has
    no 1101 fields. The Avro header's format ID is read during decoding but not kept.
  - It assumes new alerts always arrive in new raw subdirs and existing subdirs
    never change. Subdirs are alertId prefixes, not nights, so this should be checked.
  - It also strips `ssSource` and `mpc_orbits`, not just the cutouts.
- **Email delivery (checked 2026-10-27):** `mail` delivers from both an
  interactive node and a milano compute node, run from a Slurm job submitted
  with cron's minimal environment. Mail to an external (CMU) address arrived
  from both. The compute nodes use Sendmail rather than postfix as
  `/usr/sbin/sendmail`, but both relay through `sdfmail.sdf.slac.stanford.edu`.
  `mail` exiting cleanly only means it accepted the message, so a broken relay
  wouldn't show up as an error; it would show up as missing emails.

## Implementation plan

One small PR per step, each reviewable in one sitting. Step numbers aren't
GitHub PR numbers. Steps 2–4 don't depend on each other or on the cluster.
Nothing touches the shared filesystem until step 6, and nothing runs on a
schedule until step 9.

| Step | PR | Contents | Size |
|---|---|---|---|
| 1 | **Design doc** | This document | no code |
| 2 | **Reader** | `reader.py` (the notebook's `AlertReader`), small test fixtures cut from the dump, tests | small |
| 3 | **Schema** | `schema.py`: 1101 target columns, casting, `schemaId` mock, unknown-format detection | small |
| 4 | **State + notify** | `state.py` (ingested log, format-change flag, lock), `notify.py` (email) | small |
| 5 | **Increment** | `daily/increment.py` from ppdb-hats with recompute-from-disk metadata, one-schema write check, orphan-file cleanup; `config.py`, `pipeline.py` | medium |
| 6 | **Baseline** | `baseline.py`: full import of the Jun 26 chunks into `working/` (skipping the 5-digit duplicates; 200k-row partitions), logged as one run; `scripts/baseline.sbatch` to run it; `AlertReader` always conforms to the catalog's columns; consolidated `Npix=<pixel>.parquet` names exempt from orphan cleanup | small |
| 7 | **Daily run + replay** | `daily/run.py` (incl. footer format check, stop + flag + email on an unknown format, orphan cleanup at start, skips misnamed chunks), `mock/replay.py` (one prefix per run, via `landing/`), `scripts/replay.sbatch`, end-to-end test (baseline → replay) | medium |
| 8 | **Weekly re-import** | `weekly/run.py`, `weekly/reimport.py`, `collection.py`: re-import into a new dated version of `collections/` with margin and `diaSourceId` index, `_mark_consolidated`, atomic swap, keep the previous version; `collection.adopt_working` to move `working/` in once; `scripts/weekly.sbatch` | medium |
| 9 | **Scheduling** | `scripts/submit_daily.sh`: cron entry point that runs `daily.sbatch` from a clone of `main` at 05:07 Pacific, between the converter and the benchmarks; schedule in `scripts/README.md` | small |
| 10 | **Converter** | Port of Neven's `import_alerts.py`: Avro → parquet, keeps all fields (incl. 1101), per-alert `schemaId` from the Avro header, only new alerts; decide on `ssSource`/`mpc_orbits`; replaces the `schemaId` mock | medium |
