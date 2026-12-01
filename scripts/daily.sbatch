#!/bin/bash
# Run the daily pipeline once: ingest every chunk in landing/ that no run has
# ingested yet. See "The daily run" in docs/design/incremental_data_flow.md.
#
# Cron submits this every night through scripts/submit_daily.sh, from a
# dedicated clone of main. alert_archive imports from that clone through
# PYTHONPATH, not an editable install, and the log goes to the shared logs/
# directory in the archive root, not the clone (see "Schedule" in
# scripts/README.md). The one-hour limit keeps a run that starts on time from
# overlapping the 06:17 benchmarks; one that waits in the queue still could in
# theory (but at the time of this writing, each run takes just 5-10 minutes).
#
# To run it by hand instead, submit from the root of a clone with no
# uncommitted changes, whose editable install (pip install -e .) points at
# that clone:
#
#   sbatch --mail-user=<you@example.org> scripts/daily.sbatch
#
# The log, alert-archive-daily-<jobid>.log, then lands in the repo root. The
# run sends its own summary email, even when there's nothing new or it fails.
# If the job is killed mid-run (e.g. preempted), it leaves state/lock behind.
# The next job sees that the lock's Slurm job has ended, takes the lock over
# and says so in its email; files from the interrupted run are cleaned up
# automatically. A lock from a run outside Slurm must be deleted by hand.
# It needs the baseline (scripts/baseline.sbatch) first.
#
# Uses the LSST conda env named by ALERT_ARCHIVE_LSST_ENV (default
# lsst-scipipe-13.0.0), with whatever lsdb/hats/hats-import it sees,
# including packages in ~/.local.
#SBATCH --job-name=alert-archive-daily
#SBATCH --account=rubin:default
#SBATCH --partition=milano
#SBATCH --constraint=OS_VER:9.6
#SBATCH --exclusive
#SBATCH --mem=0
#SBATCH --time=01:00:00
#SBATCH --mail-type=END,FAIL,TIME_LIMIT
#SBATCH --output=%x-%j.log

set -eo pipefail
export SHELL=/bin/bash  # loadLSST.sh rejects the /bin/sh that a cron-launched sbatch passes on
export LSST_CONDA_ENV_NAME="${ALERT_ARCHIVE_LSST_ENV:-lsst-scipipe-13.0.0}"
source /sdf/group/rubin/sw/loadLSST.sh

# Treat unset variables as errors from here on. Not set earlier because the conda
# activation scripts sourced above read variables that may be unset, e.g. when
# sbatch passes on an env that was active in the submitting shell.
set -u

repo="${SLURM_SUBMIT_DIR:?submit this with sbatch from the repo root}"
cd "$repo"

# The run must use this clone's committed code, so the log says exactly what built the catalog.
if ! git diff --quiet HEAD; then
    echo "$repo has uncommitted changes; commit or stash them first." >&2
    git status --short >&2
    exit 1
fi
package=$(python -c "import alert_archive, pathlib; print(pathlib.Path(alert_archive.__file__).resolve().parent)")
if [ "$package" != "$(realpath "$repo/src/alert_archive")" ]; then
    echo "alert_archive imports from $package, not $repo/src." >&2
    echo "From cron: check the PYTHONPATH that submit_daily.sh exports." >&2
    echo "By hand: pip install -e $repo, or submit with PYTHONPATH=$repo/src exported." >&2
    exit 1
fi
echo "Branch: $(git rev-parse --abbrev-ref HEAD)"
echo "Commit: $(git log -1 --oneline)"
echo "LSST env: $LSST_CONDA_ENV_NAME"

umask 0002  # group-writable, so other rubin_users can read and later jobs can write

# Default Dask settings (8 workers x 16 GiB), temp files under $LSCRATCH (node-local).
python -c "from alert_archive.daily.run import main; print(main())"
