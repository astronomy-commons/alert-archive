"""Email notifications for pipeline runs.

Each run sends one summary email, not one per error. :func:`daily_summary`
builds it and :func:`send_email` sends it with the ``mail`` command.
"""

import os
import subprocess
import traceback

from .state import RunRecord

DEFAULT_RECIPIENTS = ("olynn@andrew.cmu.edu",)
"""Who gets pipeline emails unless the caller passes its own list."""

SUBJECT_PREFIX = "[alert-archive]"
"""Prefix on every email subject, for filtering."""

OK_MARK = "\N{WHITE HEAVY CHECK MARK}"
"""Start of the subject when a run had no problems (a green check)."""

PROBLEM_MARK = "\N{CROSS MARK}"
"""Start of the subject when a run had a format change or skipped chunks (a red x)."""

WARNING_MARK = "\N{WARNING SIGN}\N{VARIATION SELECTOR-16}"
"""Start of the subject when a run went fine but took over a stale lock (a warning sign)."""


def send_email(subject: str, body: str, recipients=DEFAULT_RECIPIENTS, mail_command: str = "mail"):
    """Send an email with the ``mail`` command.

    ``mail`` exiting cleanly means the message was handed to the local mail
    system, not that it was delivered.

    ``mail`` runs with a UTF-8 locale, so it can encode non-ASCII text such as
    the emoji in subjects. Cron and Slurm jobs started from cron don't set one.

    Parameters
    ----------
    subject : str
        Subject line. :data:`SUBJECT_PREFIX` is added in front.
    body : str
        Plain-text body.
    recipients : sequence of str
        Email addresses.
    mail_command : str
        Program to run instead of ``mail``. It is called as
        ``<mail_command> -s <subject> <recipients...>`` with the body on stdin.

    Raises
    ------
    ValueError
        If ``recipients`` is empty.
    subprocess.CalledProcessError
        If the mail command fails.
    """
    if not recipients:
        raise ValueError("no email recipients")
    subprocess.run(
        [mail_command, "-s", f"{SUBJECT_PREFIX} {subject}", *recipients],
        input=body,
        text=True,
        check=True,
        capture_output=True,
        env={**os.environ, "LC_ALL": "C.UTF-8"},
    )


def daily_summary(
    record: RunRecord,
    failing: dict[str, tuple[str, str]] | None = None,
    format_change: dict | None = None,
    stale_lock: dict | None = None,
) -> tuple[str, str]:
    """Build the summary email for a daily run.

    Parameters
    ----------
    record : RunRecord
        The run, as written to the ingested log.
    failing : dict[str, tuple[str, str]] or None
        Output of :meth:`PipelineState.failing_chunks` after the run was
        logged. Used to tell chunks failing for the first time from chunks
        that have kept failing.
    format_change : dict or None
        Details of the format change this run found, as passed to
        :meth:`PipelineState.flag_format_change`, or None if there was none.
    stale_lock : dict or None
        Holder of a stale lock the run took over
        (:attr:`PipelineState.stale_lock`), or None if there was none.

    Returns
    -------
    tuple[str, str]
        The subject and body.
    """
    failing = failing or {}
    problems = []
    if format_change:
        problems.append("FORMAT CHANGE")
    if record.skipped:
        problems.append(f"{len(record.skipped)} chunk(s) skipped")
    warnings = ["stale lock taken over"] if stale_lock else []
    status = ", ".join(problems + warnings) or "OK"
    mark = PROBLEM_MARK if problems else WARNING_MARK if warnings else OK_MARK
    subject = f"{mark} daily {record.run_id}: {status}"

    # Format IDs in numeric order, unknown (None) last.
    counts = sorted(record.schema_id_counts.items(), key=lambda kv: (kv[0] is None, kv[0] or 0))
    counts_text = ", ".join(f"{'unknown' if k is None else k}: {v}" for k, v in counts)
    lines = [
        "SUMMARY",
        f"  Run {record.run_id}, started {record.started}",
        f"  Ingested {record.num_rows} alerts from {len(record.chunks)} chunk(s)"
        + (f" into {record.file_name}" if record.file_name else ""),
        f"  Alerts per format: {counts_text or 'none'}",
    ]

    if format_change:
        lines += [
            "",
            "FORMAT CHANGE",
            "  Nothing was ingested. The flag is set; daily runs and Saturday's re-import",
            "  stop until it's cleared. Add the format, then clear the flag.",
            *(f"  {k}: {v}" for k, v in format_change.items()),
        ]

    if stale_lock:
        lines += [
            "",
            "STALE LOCK",
            f"  Slurm job {stale_lock.get('slurm_job_id')} ended without releasing the lock",
            f"  (held since {stale_lock.get('since')} by the {stale_lock.get('job')} job);"
            " this run took it over.",
            "  Check that job's log. Any files it wrote were removed as orphans and its chunks retried.",
        ]

    if record.skipped:
        lines += ["", "SKIPPED CHUNKS", "  Retried next run."]
        for chunk, error in sorted(record.skipped.items()):
            since = failing.get(chunk, (record.started,))[0]
            note = "" if since == record.started else f" (failing since {since})"
            lines.append(f"  {chunk}{note}: {error}")

    return subject, "\n".join(lines) + "\n"


def flag_set_summary(flag: dict) -> tuple[str, str]:
    """Build the email for a daily run that stopped because the format-change flag is set.

    Parameters
    ----------
    flag : dict
        The flag's contents, from :meth:`PipelineState.format_change`.

    Returns
    -------
    tuple[str, str]
        The subject and body.
    """
    subject = f"{PROBLEM_MARK} daily: not run, format-change flag set since {flag['flagged_at']}"
    lines = [
        "The format-change flag is set, so the daily run ingested nothing.",
        "Add the format, then clear the flag; the next run ingests the waiting chunks.",
        "",
        "Runs that found a format change:",
        *(f"  {run['run_id']} ({run['time']}): {run['details']}" for run in flag["runs"]),
    ]
    return subject, "\n".join(lines) + "\n"


def daily_failure_summary(exc: BaseException) -> tuple[str, str]:
    """Build the email for a daily run that raised an error.

    Parameters
    ----------
    exc : BaseException
        The error.

    Returns
    -------
    tuple[str, str]
        The subject and body.
    """
    subject = f"{PROBLEM_MARK} daily: FAILED, {type(exc).__name__}"
    lines = [
        f"The daily run stopped with an error: {type(exc).__name__}: {exc}",
        "Nothing it ingested was logged, so the next run ingests those chunks again",
        "and deletes any files this run left in the catalog.",
    ]
    if job_id := os.environ.get("SLURM_JOB_ID"):
        lines.append(f"Slurm job {job_id}; log: alert-archive-daily-{job_id}.log")
    lines += ["", "TRACEBACK", *traceback.format_exception(exc)]
    return subject, "\n".join(line.rstrip("\n") for line in lines) + "\n"


def weekly_skipped_summary(flag: dict) -> tuple[str, str]:
    """Build the email for a weekly re-import skipped because the format-change flag is set.

    Parameters
    ----------
    flag : dict
        The flag's contents, from :meth:`PipelineState.format_change`.

    Returns
    -------
    tuple[str, str]
        The subject and body.
    """
    subject = f"{PROBLEM_MARK} weekly: skipped, format-change flag set since {flag['flagged_at']}"
    lines = [
        "The format-change flag is set, so the weekly re-import was skipped.",
        "Add the format, clear the flag, then run it again: sbatch scripts/weekly.sbatch",
        "",
        "Runs that found a format change:",
        *(f"  {run['run_id']} ({run['time']}): {run['details']}" for run in flag["runs"]),
    ]
    return subject, "\n".join(lines) + "\n"
