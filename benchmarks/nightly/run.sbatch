#!/bin/bash
# Nightly alert archive benchmark job, submitted by submit.sh as:
#
#   sbatch run.sbatch <base dir> <LSST conda env name> <results dir>
#
# Runs on a whole milano node (RHEL 9.6) so timings stay comparable night to
# night. Preemptable: if preempted, the run is cancelled and that night has no
# results (sacct shows PREEMPTED).
#
# Slurm emails the owner of the nightly job (see "Handover" in
# benchmarks/README.md) if a run fails or hits the time limit. Every run of
# this script emails that address, including other people's branch runs.
#SBATCH --job-name=alert-archive-bench
#SBATCH --account=rubin:default
#SBATCH --partition=milano
#SBATCH --qos=preemptable
#SBATCH --constraint=OS_VER:9.6
#SBATCH --exclusive
#SBATCH --mem=0
#SBATCH --time=02:00:00
#SBATCH --mail-user=olynn@andrew.cmu.edu
#SBATCH --mail-type=FAIL,TIME_LIMIT

set -o pipefail

# The job only writes results (into the shared folder), so make them
# group-writable, so anyone in rubin_users can manage them. Don't write .pyc
# files: they'd be created group-writable next to the clone's code, where
# someone else could change what runs under this account.
umask 0002
export PYTHONDONTWRITEBYTECODE=1

# The benchmarks read the daily catalog, which the daily pipeline run
# updates in place, writing new files into it as it goes. Reading it mid-run
# could hit a half-written file, or see the data change between timed rounds.
# The daily run holds this lock file while it runs, so if it's there, skip the
# night. This only checks at the start: a daily run that starts later can
# still overlap, which the schedule (see submit.sh) is meant to prevent.
# Exits non-zero so the skip shows up as FAILED in sacct and in Slurm's email.
pipeline_lock=/sdf/data/rubin/shared/lsdb_commissioning/rubin_alert_archive_v2/state/lock
if [[ -e $pipeline_lock ]]; then
    echo "skipped: the daily pipeline run holds $pipeline_lock:" >&2
    cat "$pipeline_lock" >&2
    exit 75
fi

base=$1
repo=$base/alert-archive
results=$3

# Pin the conda env rather than taking loadLSST.sh's default, which Rubin bumps.
# lsst_distrib isn't set up; the benchmarks only need the venv's packages.
export LSST_CONDA_ENV_NAME=$2
# Cron runs submit.sh with SHELL=/bin/sh, and sbatch passes that on to this
# job. loadLSST.sh picks its conda setup by the name of $SHELL, and for "sh"
# it prints "Unknown shell" and exits, ending the job. This script is bash,
# so say so.
export SHELL=/bin/bash
# The "shellcheck source=/dev/null" lines tell shellcheck (run on PRs by
# .github/workflows/nightly-benchmark-checks.yml) not to look inside the file
# sourced on the next line: these files only exist on S3DF, so the check would
# otherwise fail because it can't find them.
# shellcheck source=/dev/null
source /sdf/group/rubin/sw/loadLSST.sh
# Stop if the venv is missing or broken, rather than running the benchmarks
# with the LSST env's packages instead of the pinned ones.
# shellcheck source=/dev/null
source "$base/venv/bin/activate" || exit 1

# Ignore ~/.local (pip --user installs, e.g. an editable ~/lsdb). A venv made
# with --system-site-packages would otherwise still import from there.
export PYTHONNOUSERSITE=1

# Treat unset variables as errors from here on. Not set earlier because the
# conda activation scripts sourced above read variables that may be unset.
set -u

export LBENCH_ROOT=$results
export ALERT_ARCHIVE_CPROFILE=0

echo "node: $(hostname)  job: $SLURM_JOB_ID  alert-archive: $(git -C "$repo" rev-parse HEAD)"

cd "$repo" || exit 1
marker=$(mktemp)
python -m pytest --lbench benchmarks/test_alert_archive.py -p no:cacheprovider
status=$?

# Record what was benchmarked next to the results. pytest-benchmark already
# stores the node and the alert-archive commit in its JSON; this adds the
# exact package versions. Only look at run dirs created by this job, so a run
# that died before lbench made its dir can't overwrite an earlier night's file.
run_dir=$(find "$results" -mindepth 1 -maxdepth 1 -type d -newer "$marker" | sort | tail -1)
rm -f "$marker"
if [[ -z $run_dir ]]; then
    echo "no lbench run dir was created; pytest exit status $status" >&2
    exit $status
fi
{
    echo "slurm_job_id: $SLURM_JOB_ID"
    echo "node: $(hostname)"
    echo "lsst_conda_env: $LSST_CONDA_ENV_NAME"
    echo "alert_archive_commit: $(git -C "$repo" rev-parse HEAD)"
    echo "pytest_exit_status: $status"
    echo "--- pip freeze ---"
    pip freeze
} > "$run_dir/versions.txt"

exit $status
