import asyncio
import contextlib
import dataclasses
import datetime
import itertools
import logging
import os
import re
import shlex
import subprocess
import sys
import traceback
import typing
from contextvars import ContextVar
from pathlib import Path, PurePosixPath
from typing import Generic, TypeVar

import rich.box
import rich.table
import rich.text
from rich.live import Live

from cluv.cache import Job, Submission, get_submission_log_dir, save_job
from cluv.cli.submit_utils.chunking import apply_chunking
from cluv.cli.submit_utils.vram import expand_for_vram
from cluv.cli.sync import (
    get_cluster_to_remote,
    sync_common_part,
    sync_per_cluster_part,
)
from cluv.config import ClusterConfig, find_pyproject, get_cluv_config
from cluv.remote import Remote, command_log_files, run
from cluv.sbatch_args import SbatchArgs, sbatch_args_from_list, sbatch_args_to_list
from cluv.utils import console, format_duration, gather_dict, set_context

logger = logging.getLogger(__name__)

__all__ = ["submit"]

display_commands = ContextVar("display_commands", default=True)
raise_on_command_error = ContextVar("raise_on_command_error", default=False)

JobState = str


class ClusterSyncFailed(Exception):
    """Raised when syncing with a cluster fails."""


class JobSubmissionFailed(Exception):
    """Raised when a job submission fails."""


JobSubmission = TypeVar("JobSubmission", Submission, Job)


@dataclasses.dataclass
class SubmissionProgress(Generic[JobSubmission]):
    """Live, mutable tracking of one `Submission`'s progress into becoming a `Job`.

    Tracks a submission from before it's even synced (``state="SYNCING"``, no `job` yet),
    through the estimation of its start time with `sbatch --test-only`, to its submission
    (``job`` known) if it is the one that would start the earliest.

    A single flat list of these -- covering every submission, on every cluster, for one
    `submit()` call -- is all a live display needs to render the whole picture, from a plain
    `rich.Live` table (see `render_job_table` below) up to, eventually, a table shared across
    several concurrent `submit`/`submit_first` calls (`rich.Live` only supports one live region
    per console, so that would fuse several such lists together instead of replacing this one).
    """

    job: JobSubmission
    log_path: Path
    """Where this submission's `sbatch` output will be written."""
    state: JobState = "SYNCING"
    start_time: datetime.datetime | None = None
    """When `sbatch --test-only` estimated this job would start, if it was asked."""
    error: ClusterSyncFailed | JobSubmissionFailed | None = None

    @property
    def cluster(self) -> str:
        return self.job.cluster

    @property
    def job_id(self) -> int | None:
        return self.job.job_id if isinstance(self.job, Job) else None


def has_job(submission_progress: SubmissionProgress) -> typing.TypeGuard[SubmissionProgress[Job]]:
    return isinstance(submission_progress.job, Job)


def _state_style(state: JobState) -> str:
    if state.startswith(("SUBMITTED", "SKIPPED")):
        return "green"
    if state.startswith(("SYNCING", "TESTING", "TESTED", "SUBMITTING")):
        return "yellow"
    return "red"


def _short_command(submission: Submission) -> str:
    """A compact stand-in for `submission.sbatch_command`, e.g.
    ``bash --login -c '(...) --time=01:00:00 -- python main.py --lr=0.1'``.

    The full command repeats a lot of boilerplate (env vars, `--chdir=`, the job script path)
    across every cluster and allocation in one `submit()` call, none of which is usually what
    someone glancing at the table wants to see -- `(...)` stands in for all of that. What's
    shown instead is exactly the two things that vary and actually matter: the sbatch flags
    (resources requested) and the program args (what's actually being run).
    """
    sbatch_flags = shlex.join(sbatch_args_to_list(submission.sbatch_args))
    program_args_str = shlex.join(submission.program_args)
    return f"bash --login -c '(...) {sbatch_flags} -- {program_args_str}'"


def _command_and_log_cell(row: SubmissionProgress) -> rich.text.Text:
    """The command cell: the (short) command, with the log path as a clickable link (in
    terminals that support it) on its own line below."""
    cell = rich.text.Text(_short_command(row.job))
    cell.append("\nlog: ", style="dim")
    cell.append(str(row.log_path), style=f"dim link file://{row.log_path}")
    return cell


def format_start_time(start_time: datetime.datetime | None) -> str:
    """Format an estimated start time in the local timezone, with how long until it."""
    if start_time is None:
        return "-"
    until = start_time - datetime.datetime.now(datetime.UTC)
    when = "now" if until < datetime.timedelta(minutes=1) else f"in {format_duration(until)}"
    return f"{start_time.astimezone():%Y-%m-%d %H:%M}\n({when})"


def render_job_table(
    cluster_to_job_submissions: dict[str, list[SubmissionProgress]],
) -> rich.table.Table:
    """Render the current state of every submission as a single table.

    A plain `rich.Live` for now; the natural place to plug in a registry that fuses several
    concurrent `submit`/`submit_first` calls' rows into one shared live region later on.
    """
    table = rich.table.Table(
        "Cluster",
        "Job ID",
        "Status",
        "Estimated start",
        "Command",
        title="Submitting jobs...",
        box=rich.box.ROUNDED,
        show_lines=True,
        header_style="bold white on #1a1a2e",
        title_style="bold cyan",
        expand=True,
    )
    for cluster_name, cluster_jobs in cluster_to_job_submissions.items():
        for job_row in cluster_jobs:
            assert job_row.cluster == cluster_name
            table.add_row(
                job_row.cluster,
                str(job_row.job_id) if job_row.job_id is not None else "-",
                rich.text.Text(job_row.state, style=_state_style(job_row.state)),
                format_start_time(job_row.start_time),
                _command_and_log_cell(job_row),
            )
    return table


async def submit(
    cluster: str,
    job_script: Path | None,
    sbatch_args: list[str],
    program_args: list[str],
    autocommit: bool = False,
    chunking: int | None = None,
    vram: str | None = None,
    _skip_sync: bool = False,
    sync_datasets: bool = True,
    fetch_results: bool = True,
    parsable: bool = False,
) -> Job | None:
    """Submit a job to the given cluster (or all clusters if `cluster=="first"`),
    and return the Job object if successful.

    When `vram` is set, one job is submitted per GPU type of each cluster that has at least
    that much VRAM (including MIG slices), racing them the same way as multiple allocations.

    If `parsable` is True, print only the job ID (or '<cluster>:<job_id>' when `cluster`
    is 'first') to stdout, for programmatic use, instead of the usual human-readable summary.
    Everything else (logs, the live jobs table, command outputs) is silenced, as with `--quiet`.

    Returns None if the submission failed.
    """
    # `--parsable` promises that stdout carries nothing but the job id. `--quiet` already suppresses
    # everything the submission writes through the shared console (and the raw command outputs in
    # `cluv.remote.run`, which check `console.quiet` too), so it is all this needs to do.
    if parsable:
        console.quiet = True
    submit_command = build_submit_command(
        cluster=cluster, job_script=job_script, sbatch_args=sbatch_args, program_args=program_args
    )
    git_commit = ensure_clean_git_state(autocommit=autocommit, submit_command=submit_command)
    cluster_to_remote = await get_cluster_to_remote(cluster)

    timestamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    log_dir = get_submission_log_dir()

    # Dict from cluster_name to *potential* job submissions.
    # They get actually converted into `Jobs` later when we actually sbatch them.
    _cluster_to_submissions = await gather_dict(
        {
            cluster_name: get_submissions(
                cluster=cluster_name,
                remote=remote,
                job_script=job_script,
                sbatch_args=sbatch_args,
                program_args=program_args,
                chunking=chunking,
                vram=vram,
                git_commit=git_commit,
            )
            for cluster_name, remote in cluster_to_remote.items()
        }
    )

    # Wrap the submissions in a mutable dataclass where we will modify the `state` and maybe set the `job` fields.
    cluster_to_job_submissions = {
        cluster_name: [
            SubmissionProgress(
                job=submission, log_path=log_dir / f"{timestamp}_{cluster_name}_{i}.txt"
            )
            for i, submission in enumerate(cluster_jobs)
        ]
        for cluster_name, cluster_jobs in _cluster_to_submissions.items()
    }
    # Create the log files right away, so the links in the jobs table always point somewhere.
    all_log_paths = tuple(
        row.log_path for rows in cluster_to_job_submissions.values() for row in rows
    )
    for rows in cluster_to_job_submissions.values():
        for row in rows:
            row.log_path.write_text(
                f"cluster: {row.cluster}\ncommand: {row.job.sbatch_command}\n\n--- sync ---\n"
            )

    if not _skip_sync:
        with logging_commands_to(all_log_paths):
            await sync_common_part(cluster_to_remote, sync_datasets=sync_datasets)

    def _render() -> rich.table.Table:
        return render_job_table(cluster_to_job_submissions)

    with Live(get_renderable=_render, console=console, refresh_per_second=1) as live:
        winning_job = await submit_earliest_starting_job(
            cluster_to_job_submissions,
            cluster_to_remote=cluster_to_remote,
            _skip_sync=_skip_sync,
            sync_datasets=sync_datasets,
            fetch_results=fetch_results,
        )
        live.refresh()
    if winning_job is None:
        console.log("All job submissions have failed! Exiting.")
        return None

    job = winning_job.job

    if parsable:
        print(f"{job.cluster}:{job.job_id}" if cluster == "first" else job.job_id)
    else:
        console.print(
            f"Successfully submitted job {job.job_id} on cluster {job.cluster}.\n"
            f"Use `ssh {job.cluster} \"bash --login -c 'sacct -j {job.job_id}'\"` to view its"
            f" status, and `cluv sync {job.cluster}` to fetch results once it is complete.",
            style="green",
        )

    save_job(job)
    return job


async def submit_earliest_starting_job(
    cluster_to_job_submissions: dict[str, list[SubmissionProgress[Submission]]],
    *,
    cluster_to_remote: dict[str, Remote | None],
    _skip_sync: bool,
    sync_datasets: bool,
    fetch_results: bool,
) -> SubmissionProgress[Job] | None:
    """Sync every cluster, ask `sbatch --test-only` when each submission would start, and submit
    only the one that would start the earliest.

    The submitted job gets its estimate as its Slurm comment, even when it is the only submission.
    Submissions whose start time couldn't be read from the `--test-only` output are only picked
    if no other submission has an estimate.

    Returns the submission that was submitted, or None if it failed or every submission was
    rejected.
    """
    # Need one remote for each cluster that has job submissions.
    assert set(cluster_to_remote.keys()) >= set(cluster_to_job_submissions.keys())
    all_submissions = list(itertools.chain.from_iterable(cluster_to_job_submissions.values()))
    await asyncio.gather(
        *(
            sync_and_estimate_start_times(
                cluster_name,
                remote=cluster_to_remote[cluster_name],
                job_submissions=cluster_job_submissions,
                _skip_sync=_skip_sync,
                sync_datasets=sync_datasets,
                fetch_results=fetch_results,
            )
            for cluster_name, cluster_job_submissions in cluster_to_job_submissions.items()
        )
    )

    # Keep only submissions that were accepted by Slurm
    candidates = [row for row in all_submissions if row.error is None]
    if not candidates:
        return None

    never = datetime.datetime.max.replace(tzinfo=datetime.UTC)
    earliest = min(candidates, key=lambda row: row.start_time or never)
    earliest.state = "SUBMITTING"

    for row in candidates:
        if row is not earliest:
            row.state = "SKIPPED"

    try:
        earliest.job = await submit_job(
            add_start_time_comment(earliest.job, earliest.start_time), earliest.log_path
        )
    except JobSubmissionFailed as err:
        earliest.error = err
        earliest.state = "FAILED"
        console.log(err, style="red")
        return None

    earliest.state = "SUBMITTED"
    assert has_job(earliest)
    return earliest


async def sync_and_estimate_start_times(
    cluster: str,
    remote: Remote | None,
    job_submissions: list[SubmissionProgress[Submission]],
    *,
    _skip_sync: bool,
    sync_datasets: bool,
    fetch_results: bool,
) -> None:
    """Sync one cluster, then estimate when each of its submissions would start.

    NOTE: This modifies the job submissions in-place: on failure, their `error` is set.
    """
    if not _skip_sync:
        try:
            with logging_commands_to(tuple(row.log_path for row in job_submissions)):
                await sync_per_cluster_part(
                    remote, sync_datasets=sync_datasets, sync_results=fetch_results
                )
        except Exception as exc:
            # Every submission's log has the traceback: point to the first one.
            console.log(
                f"Failed to sync with cluster {cluster}: {exc} (see {job_submissions[0].log_path})"
            )
            for job_submission in job_submissions:
                job_submission.error = ClusterSyncFailed(f"{exc} (see {job_submission.log_path})")
                job_submission.state = "FAILED (unable to sync)"
            return

    for job_submission in job_submissions:
        job_submission.state = "TESTING"
    await asyncio.gather(*(estimate_start_time(row) for row in job_submissions))


async def estimate_start_time(row: SubmissionProgress[Submission]) -> None:
    """Ask `sbatch --test-only` when `row`'s job would start, without queuing it.

    Sets `row.start_time` (None if the output can't be parsed), or `row.error` if Slurm rejects
    the job or the command can't be run (e.g. the cluster became unreachable). This is done
    quietly: the full command and its output only go to `row.log_path`.
    """
    try:
        result = await run_sbatch_command(
            row.job, get_test_only_command(row.job.sbatch_command), warn=True, quiet=True
        )
    except Exception as exc:
        with row.log_path.open("a") as f:
            f.write(f"\n--- sbatch --test-only ---\n{traceback.format_exc()}")
        row.error = JobSubmissionFailed(
            f"Failed to run `sbatch --test-only` on cluster {row.cluster}: {exc} "
            f"(see {row.log_path})"
        )
        row.state = "FAILED"
        console.log(row.error, style="red")
        return
    with row.log_path.open("a") as f:
        f.write(
            f"\n--- sbatch --test-only ---\nreturncode: {result.returncode}\n"
            f"{result.stdout}{result.stderr}"
        )
    if result.returncode != 0:
        # Only show the actual error: it comes last, after any banner from an `sbatch` wrapper.
        error_lines = (result.stderr or result.stdout).strip().splitlines() or ["(no output)"]
        row.error = JobSubmissionFailed(
            f"Slurm rejected the job on cluster {row.cluster}: {error_lines[-1]} "
            f"(see {row.log_path})"
        )
        row.state = "REJECTED"
        console.log(row.error, style="red")
        return
    row.start_time = parse_test_only_start_time(result.stderr + result.stdout)
    row.state = "TESTED"


def get_test_only_command(sbatch_command: str) -> str:
    """Turn a command from `get_sbatch_command` into one that runs `sbatch --test-only`: Slurm
    then validates the job and estimates when it would start, without queuing it.

    `TZ=UTC` makes `sbatch` print that time in UTC, so that the estimates of clusters in different
    timezones can be compared.

    >>> print(get_test_only_command("bash --login -c 'cd $HOME/p && sbatch --parsable job.sh'"))
    bash --login -c 'cd $HOME/p && TZ=UTC sbatch --test-only job.sh'
    """
    assert "sbatch --parsable " in sbatch_command, sbatch_command
    return sbatch_command.replace("sbatch --parsable ", "TZ=UTC sbatch --test-only ", 1)


def add_start_time_comment(
    submission: Submission, start_time: datetime.datetime | None
) -> Submission:
    """Make the job's Slurm comment the start time that `sbatch --test-only` estimated, so it can
    be read later with e.g. `squeue --format=%k` or `scontrol show job`.

    The comment is ``cluv estimated start: <time>``, where ``<time>`` is in ISO 8601 format and in
    UTC (the trailing ``Z``), e.g. ``cluv estimated start: 2026-09-16T12:10:41Z``: the same instant
    whichever cluster (and timezone) the job ends up on.

    When the user set their own comment, the estimate is appended to it, after a ``; ``.
    """
    cluv_comment = (
        f"cluv estimated start: {start_time:%Y-%m-%dT%H:%M:%SZ}"
        if start_time
        else "cluv estimated start: unknown"
    )

    def in_command(flag: str) -> str:
        # How `get_sbatch_command` writes a flag: double-quoted, inside a `shlex.quote`d command.
        return double_quote(flag).replace("'", "'\"'\"'")

    # If a comment is already set, append the cluv comment to it in the command, else add one.
    if user_comment := submission.sbatch_args.get("comment"):
        user_flag = in_command(f"--comment={user_comment}")
        assert user_flag in submission.sbatch_command, (user_flag, submission.sbatch_command)
        sbatch_command = submission.sbatch_command.replace(
            user_flag, in_command(f"--comment={user_comment}; {cluv_comment}"), 1
        )
    else:
        comment = in_command(f"--comment={cluv_comment}")
        sbatch_command = submission.sbatch_command.replace(
            "sbatch --parsable ", f"sbatch --parsable {comment} ", 1
        )
    return dataclasses.replace(submission, sbatch_command=sbatch_command)


def parse_test_only_start_time(output: str) -> datetime.datetime | None:
    """Read the (UTC) start time that `sbatch --test-only` estimated, or None if there's none."""
    if match := re.search(r"to start at (\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)", output):
        return datetime.datetime.fromisoformat(match.group(1)).replace(tzinfo=datetime.UTC)
    return None


async def get_submissions(
    cluster: str,
    remote: Remote | None,
    *,
    job_script: Path | None,
    sbatch_args: list[str],
    program_args: list[str],
    chunking: int | None,
    git_commit: str,
    vram: str | None = None,
) -> list[Submission]:
    """Expand the possible job configurations for a cluster. Returns a list of `Submission` objects.

    One `Submission` is produced per allocation configured for `cluster` (see
    `[tool.cluv.clusters.<name>].sbatch_args`), times one per compatible GPU type when `vram`
    is set (see `expand_for_vram`).

    Does *not* do the actual job submission with `sbatch`.
    """
    submissions: list[Submission] = []
    config = get_cluv_config()
    cluster_config = config.get_cluster_config(cluster)
    job_resources_options = cluster_config.sbatch_args

    # Get job vars
    job_env_vars = get_job_env_vars(
        cluster=cluster, git_commit=git_commit, cluster_config=cluster_config
    )

    # Get local job script
    local_job_script_path = get_local_job_script(
        job_script, cluster=cluster, cluster_config=cluster_config
    )

    # Get the job script path on the remote cluster
    cluster_job_script_path = get_cluster_job_script_path(
        local_job_script_path=local_job_script_path, cluster=cluster, cluster_config=cluster_config
    )

    for job_resources in job_resources_options:
        job_resources = merge_sbatch_args(from_config=job_resources, from_cli=sbatch_args)
        env_vars = job_env_vars | get_export_flag_env_vars(job_resources)
        n_chunks, job_resources = apply_chunking(
            job_resources,
            job_script=local_job_script_path,
            chunking=chunking,
            env_vars=env_vars,
        )

        for expanded_resources in await expand_for_vram(
            cluster,
            remote,
            job_resources,
            job_script=local_job_script_path,
            vram=vram,
            env_vars=env_vars,
        ):
            expanded_resources = add_cluv_sbatch_args(
                expanded_resources,
                job_script=local_job_script_path,
                cluster=cluster,
                cluster_config=cluster_config,
            )
            sbatch_command = get_sbatch_command(
                env_vars=env_vars,
                job_script=cluster_job_script_path,
                sbatch_args=expanded_resources,
                program_args=program_args,
                project_dir_on_cluster=cluster_config.project_dir,
            )
            submissions.append(
                Submission(
                    cluster=cluster,
                    remote=remote,
                    job_script=local_job_script_path,
                    sbatch_args=expanded_resources,
                    program_args=program_args,
                    sbatch_command=sbatch_command,
                    n_chunks=n_chunks,
                    git_commit=git_commit,
                )
            )
    return submissions


def get_local_job_script(
    job_script: Path | None, cluster: str, cluster_config: ClusterConfig
) -> Path:
    if job_script is None:
        if cluster_config.job_script_path is None:
            raise ValueError(
                f"No job script specified for cluster {cluster!r}, and no default job script "
                f"path set in the config."
            )

        job_script = Path(os.path.expandvars(str(cluster_config.job_script_path)))

    if not job_script.exists():
        raise ValueError(
            f"The job script ({job_script}) does not exist on this machine. Even though it "
            f"can be customized per cluster, it needs to exist locally, since cluv needs to "
            f"read its header to infer sbatch defaults."
        )

    return job_script


def get_cluster_job_script_path(
    local_job_script_path: Path, cluster: str, cluster_config: ClusterConfig
) -> PurePosixPath:
    # Only when the script itself comes from the config (no script was passed to `cluv submit`)
    # is the configured path used as-is on the cluster. One passed on the command line is
    # resolved relative to the project dir below, like any other local script would be.
    if cluster_config.job_script_path and local_job_script_path == Path(
        os.path.expandvars(str(cluster_config.job_script_path))
    ):
        return cluster_config.job_script_path

    local_project_dir = find_pyproject().parent
    cluster_project_dir = cluster_config.project_dir
    if cluster_project_dir is None:
        if not local_project_dir.is_relative_to(Path.home()):
            raise RuntimeError(
                f"Project path is not set for cluster {cluster!r} in the Cluv config, and the "
                f"project root ({local_project_dir}) is not under $HOME. "
                f"Please set `project_dir` in the Cluv config section of pyproject.toml for that cluster."
            )
        cluster_project_dir = PurePosixPath("$HOME") / local_project_dir.relative_to(Path.home())

    if not local_job_script_path.is_absolute():
        local_job_script_path = local_job_script_path.resolve()

    if not local_job_script_path.is_relative_to(local_project_dir):
        raise RuntimeError("The job script should be relative to the local project root.")

    local_job_script_relative_path = local_job_script_path.relative_to(local_project_dir)
    return cluster_project_dir / local_job_script_relative_path


def merge_sbatch_args(from_config: SbatchArgs, from_cli: list[str]) -> SbatchArgs:
    """Merge the sbatch args from the config and from the CLI, with CLI args taking precedence.

    `-t` is normalized to `time` (its long-flag alias) as it's merged in, so `--time=1:00:00
    -t=2:00:00` -- config or CLI, either order -- resolves to a single `time` value (the last
    one written) instead of leaving two separate keys for what's really the same sbatch option.
    """
    sbatch_args_from_config = sbatch_args_to_list(from_config)
    return sbatch_args_from_list(sbatch_args_from_config + from_cli)


# Characters the cluster's login shell would act on in a value that reaches it unquoted. `$` is
# deliberately *not* in here: `$SCRATCH/logs/x` has to reach that shell intact, so that it is the
# one to expand it.
_UNSAFE_PATH_CHARS = re.compile(r"""[\s'"`;&|<>()\\]""")


def check_path_is_safe_to_interpolate(path: PurePosixPath | str, setting: str) -> None:
    """Raise a `ValueError` if `path` can't be interpolated into the sbatch command as-is.

    Values that may contain environment variables are written into the command *unquoted*, so that
    the cluster's login shell is the one that expands them (see `get_sbatch_command`). Escaping them
    with `shlex.quote` first would stop exactly that, so anything else that shell treats specially
    has to be rejected up front instead: a space would split the value into two `sbatch` arguments,
    and a `;` would end the command and start another one.

    >>> check_path_is_safe_to_interpolate("$SCRATCH/logs/imagenet", "results_path")
    >>> check_path_is_safe_to_interpolate("/home/me/my logs", "results_path")
    ... # doctest: +ELLIPSIS
    Traceback (most recent call last):
        ...
    ValueError: The results_path '/home/me/my logs' contains a ' ', ...
    """
    if match := _UNSAFE_PATH_CHARS.search(str(path)):
        raise ValueError(
            f"The {setting} {str(path)!r} contains a {match.group()!r}, which cluv can't use "
            f"safely: it goes unquoted into shell commands run on the cluster, so that the "
            f"cluster's login shell expands variables like $SCRATCH in it. Please use a value "
            f"without whitespace or shell metacharacters."
        )


def double_quote(value: str) -> str:
    r"""Quote `value` for the cluster's login shell, while still letting it expand env vars in it.

    Inside double quotes, `|`, `&`, `;`, whitespace and glob characters lose their special meaning,
    but `$SCRATCH` is still expanded, unlike inside `shlex.quote`'s single quotes. Of the
    characters that stay special there, `"`, `\` and `` ` `` are escaped, and `$` is left alone.

    >>> print(double_quote("--constraint=ampere|hopper"))
    "--constraint=ampere|hopper"
    >>> print(double_quote('--comment=say "hi"'))
    "--comment=say \"hi\""
    """
    return '"' + re.sub(r'(["\\`])', r"\\\1", value) + '"'


def get_job_env_vars(
    cluster: str, git_commit: str, cluster_config: ClusterConfig
) -> dict[str, str]:
    env_vars = cluster_config.env.copy()
    env_vars["GIT_COMMIT"] = git_commit
    # Tell the job which cluster config it is running under, so that `cluv.job` / `cluv.config`
    # resolve the same `[tool.cluv.clusters.<name>]` section that we used to submit it. The cluster
    # can't always be identified from inside the job: a job submitted to `trillium-gpu` reports
    # `CC_CLUSTER=trillium`, and Killarney/Vulcan only set `CC_CLUSTER` in a login shell.
    env_vars["CLUV_CLUSTER"] = cluster
    return env_vars


def get_export_flag_env_vars(sbatch_args: SbatchArgs) -> dict[str, str]:
    """Return the `NAME=value` variables of the user's `--export`.

    cluv always passes `--export=ALL` to `sbatch` (see `add_cluv_sbatch_args`). To get these
    variables to the job, cluv exports each `NAME=value` itself, just before running `sbatch`.

    A bare `NAME` (without `=value`) is skipped: `--export=ALL` already passes on every variable.
    A list of variables without `ALL`, such as `NCCL_DEBUG=INFO`, is handled like
    `ALL,NCCL_DEBUG=INFO`, with a warning. `NONE` and `NIL` are refused: both keywords ask for a
    job without the environment of the shell that runs `sbatch`, where cluv sets `GIT_COMMIT`
    and `CLUV_CLUSTER`.

    >>> get_export_flag_env_vars({"export": "ALL,NCCL_DEBUG=INFO,WANDB_MODE"})
    {'NCCL_DEBUG': 'INFO'}
    >>> get_export_flag_env_vars({"export": "NCCL_DEBUG=INFO"})
    {'NCCL_DEBUG': 'INFO'}
    >>> get_export_flag_env_vars({"time": "1:00:00"})
    {}
    >>> get_export_flag_env_vars({"export": "NONE"})
    ... # doctest: +ELLIPSIS
    Traceback (most recent call last):
        ...
    ValueError: cluv can't submit with `--export=NONE`: ...
    """
    export = sbatch_args.get("export")
    if export is None:
        return {}
    items = str(export).split(",")
    upper_items = {item.upper() for item in items}
    if upper_items & {"NONE", "NIL"}:
        raise ValueError(
            f"cluv can't submit with `--export={export}`: the job needs the environment of the "
            f"shell that runs `sbatch` (`--export=ALL`), which is where cluv sets GIT_COMMIT, "
            f"CLUV_CLUSTER and the variables from `[tool.cluv.env]`. Use "
            f"`--export=ALL,NAME=value,...` to pass more variables to the job."
        )
    if "ALL" not in upper_items:
        logger.warning(
            f"[yellow]Submitting with `--export=ALL,{export}` instead of `--export={export}`: the "
            f"job needs the environment of the shell that runs `sbatch`, which is where cluv sets "
            f"GIT_COMMIT, CLUV_CLUSTER and the variables from `[tool.cluv.env]`.[/yellow]"
        )
    pairs = (item.partition("=") for item in items)
    return {name: value for name, sep, value in pairs if sep}


def add_cluv_sbatch_args(
    sbatch_args: SbatchArgs,
    job_script: Path,
    cluster: str,
    cluster_config: ClusterConfig,
) -> SbatchArgs:
    """
    - Add the --output flag (So that outputs are created in the `results_path` for the run prescribed by Cluv)
    - Add the --job-name flag (So that we can identify the cluv jobs later)
    - Add the --export=ALL flag (since trillium and trillium-gpu apparently have `--export=None` as default).
    - Add the --chdir flag to move to the project folder when running the command.

    Returns a new dict; the one passed in is left alone.
    """
    sbatch_args = sbatch_args.copy()

    base_name = sbatch_args.get("job-name") or Path(job_script).stem
    sbatch_args["job-name"] = f"cluv-{base_name}"

    # The job script's `#SBATCH` lines: `sbatch` ignores those that set a flag also given on the
    # command line, like the `--output` and `--export` set below.
    directives = [
        line.strip()
        for line in job_script.read_text().splitlines()
        if line.strip().startswith("#SBATCH")
    ]

    if "output" not in sbatch_args and (
        _header_output := next((line for line in directives if "--output" in line), None)
    ):
        logger.warning(
            f"[yellow]The job script {job_script} sets {_header_output!r}, which "
            f"will be overridden by cluv's --output so that results can be synced "
            f"back. Consider using cluv in your Python script to decide where to store "
            f"results instead.[/yellow]"
        )

    # Chunked (job array) jobs need `%A`/`%a` (array job id / task id) instead of `%j`.
    if "array" in sbatch_args:
        sbatch_args["output"] = str(cluster_config.results_path / f"{cluster}_%A/slurm-%A_%a.out")
    else:
        sbatch_args["output"] = str(cluster_config.results_path / f"{cluster}_%j/slurm-%j.out")

    # NOTE: `cluster_config.project_dir` already falls back to the global `project_dir`, so the
    # `$HOME/<project>` default below is only used when neither is set.
    local_project_dir = find_pyproject().parent
    remote_project_dir = cluster_config.project_dir or (
        PurePosixPath("$HOME") / local_project_dir.relative_to(Path.home())
    )
    sbatch_args["chdir"] = str(remote_project_dir)

    _header_export = next(
        (match[1] for line in directives if (match := re.search(r"--export[=\s]+(\S+)", line))),
        None,
    )
    # `#SBATCH --export=ALL` does the same as cluv's own `--export=ALL`, so it isn't reported.
    if "export" not in sbatch_args and _header_export and _header_export.upper() != "ALL":
        logger.warning(
            f"[yellow]The job script {job_script} sets `--export={_header_export}`, which "
            f"`sbatch` ignores, since cluv passes `--export=ALL` on the command line. To pass "
            f"variables to the job, use `--export=ALL,NAME=value` on the command line or in "
            f"`sbatch_args`.[/yellow]"
        )

    # Some clusters (trillium, trillium-gpu) have a wrapper around `sbatch` that sets `--export=NONE` by default,
    # which would discard the environment variables. The user's own `--export`, if any, is
    # replaced here: `get_export_flag_env_vars` has already moved the `NAME=value` variables of
    # the user's `--export` to the job's env vars.
    sbatch_args["export"] = "ALL"
    return sbatch_args


def get_sbatch_command(
    job_script: PurePosixPath,
    sbatch_args: SbatchArgs,
    program_args: list[str],
    env_vars: dict[str, str],
    project_dir_on_cluster: PurePosixPath | None = None,
) -> str:
    """Generate the command to submit the job via `sbatch` on the cluster."""
    if job_script.is_absolute():
        raise RuntimeError(
            f"The job script path {str(job_script)!r} is an absolute path on this machine, but it "
            f"has to be the path of the script *on the cluster* (relative to the project there, or "
            f"starting with a variable like $HOME that the cluster's shell expands). This is what "
            f"`get_cluster_job_script_path` returns."
        )

    sbatch_flags = sbatch_args_to_list(sbatch_args)
    env_vars_prefix = " ".join(f"{k}={v}" for k, v in env_vars.items())

    # These are interpolated unquoted, so the cluster's login shell expands any env vars in them
    # (`$SCRATCH`, `$HOME`); they can't be `shlex`-escaped first, since quoting would both stop
    # that expansion and close the surrounding single-quoted string. The exception is `chdir` and
    # `output`, double-quoted with the other flags below: they stay checked because the same paths
    # also go unquoted into the `cd` below and other remote commands.
    check_path_is_safe_to_interpolate(job_script, "job_script")
    if isinstance(chdir := sbatch_args.get("chdir"), str):
        check_path_is_safe_to_interpolate(chdir, "chdir")
    if isinstance(output := sbatch_args.get("output"), str):
        check_path_is_safe_to_interpolate(output, "output")
    for name, value in env_vars.items():
        # Same deal: `UV_CACHE_DIR=$SCRATCH/.cache/uv` has to stay unquoted to be expanded on the
        # cluster, so a value with a space in it would make the login shell read the second word
        # as the command to run, and `sbatch` would never be reached.
        check_path_is_safe_to_interpolate(value, f"{name} environment variable")

    # `program_args` is the one part that is *not* meant to be expanded here: it is whatever the
    # user wrote after `--`, so it gets escaped, and a `$SLURM_TMPDIR` in it survives for the job
    # itself to expand. That only holds together because the whole inner command is quoted in one
    # go below - `shlex.join`'s quotes would otherwise close a hand-written `'...'` around it, and
    # an argument containing a space would break apart (POSIX single quotes don't nest).
    # `export` is required: with a bare `K=V K2=V2; sbatch ...` the assignments are plain shell
    # variables that the `sbatch` child process never sees, so `--export=ALL` (which only forwards
    # the exported environment) would carry none of them, `GIT_COMMIT` included.
    if env_vars_prefix:
        env_vars_prefix = f"export {env_vars_prefix}; "
    cd_command = ""
    if project_dir_on_cluster:
        cd_command = f"cd {project_dir_on_cluster} && "
    # Double-quote the flags: `$VAR` still gets expanded, but a `|`, `&` or space stays literal.
    inner_command = (
        f"{env_vars_prefix}{cd_command}sbatch --parsable "
        f"{' '.join(map(double_quote, sbatch_flags))} {job_script} {shlex.join(program_args)}"
    )
    return f"bash --login -c {shlex.quote(inner_command)}"


async def submit_job(submission: Submission, log_path: Path) -> Job:
    """Does the actual sbatch call, and writes its outcome to `log_path`.

    Raise a `JobSubmissionFailed` if the job submission fails for some reason.
    """
    result = await run_sbatch_command(
        submission, submission.sbatch_command, warn=not raise_on_command_error.get()
    )
    job_id = int(result.stdout.strip()) if result.returncode == 0 else None
    error = None
    if result.returncode != 0:
        error = (
            f"Failed to submit job on cluster {submission.cluster}: "
            f"{result.stderr or result.stdout}"
        )
    write_submission_log(log_path, job_id=job_id, error=error, result=result)

    if error is not None:
        raise JobSubmissionFailed(error)
    assert job_id is not None

    return Job(
        cluster=submission.cluster,
        remote=submission.remote,
        job_script=submission.job_script,
        sbatch_args=submission.sbatch_args,
        program_args=submission.program_args,
        sbatch_command=submission.sbatch_command,
        n_chunks=submission.n_chunks,
        git_commit=submission.git_commit,
        job_id=job_id,
        submitted_at=datetime.datetime.now(),
    )


async def run_sbatch_command(
    submission: Submission, command: str, warn: bool, quiet: bool = False
) -> subprocess.CompletedProcess[str]:
    """Run an `sbatch` command for `submission`, over SSH or on this cluster.

    With `quiet`, neither the command nor its output (nor a warning if it fails) is printed.
    """
    display = display_commands.get() and not quiet
    if submission.remote is not None:
        return await submission.remote.run(command, display=display, warn=warn, hide=not display)
    return await run(tuple(shlex.split(command)), _display=display, warn=warn, hide=not display)


@contextlib.contextmanager
def logging_commands_to(log_paths: tuple[Path, ...]):
    """Append the commands run in this context (and their outputs) to `log_paths`, as well as
    the traceback of any exception raised."""
    try:
        with set_context(command_log_files, log_paths):
            yield
    except Exception:
        for log_path in log_paths:
            with log_path.open("a") as f:
                f.write(traceback.format_exc())
        raise


def write_submission_log(
    log_path: Path,
    *,
    job_id: int | None,
    error: str | None,
    result: subprocess.CompletedProcess[str],
) -> None:
    """Append the outcome of one `sbatch` call to `log_path`, so it can be found on its own even
    when many submissions' console output is interleaved.
    """
    lines = [
        "",
        "--- submission ---",
        f"status: {'FAILED' if error is not None else 'SUBMITTED'}",
        f"job_id: {job_id if job_id is not None else '-'}",
        f"returncode: {result.returncode}",
        "",
        "--- stdout ---",
        result.stdout,
        "--- stderr ---",
        result.stderr,
    ]
    with log_path.open("a") as f:
        f.write("\n".join(lines))


def build_submit_command(
    cluster: str,
    job_script: str | Path | PurePosixPath | None,
    sbatch_args: list[str],
    program_args: list[str],
) -> str:
    """Build the local `cluv submit` command line used to launch the job."""
    command_parts = ["cluv", "submit", cluster]
    if job_script is not None:
        command_parts.append(str(job_script))
    command_parts.extend(sbatch_args)
    if program_args:
        command_parts.extend(["--", *program_args])
    return shlex.join(command_parts)


def create_submit_commit(submit_command: str) -> None:
    """Create a commit with tracked changes and include the launched job command in the body."""
    try:
        subprocess.run(["git", "add", "-u"], check=True, capture_output=True, text=True)
        subprocess.run(
            [
                "git",
                "commit",
                "-m",
                "cluv submit: auto-commit tracked changes",
                "-m",
                f"Launched job command:\n\n{submit_command}",
            ],
            check=True,
            capture_output=True,
            text=True,
        )
    except subprocess.CalledProcessError as err:
        error_text = (err.stderr or err.stdout or str(err)).strip()
        console.print(
            "[red]Failed to create automatic submit commit before job submission:[/red] "
            f"{error_text}"
        )
        raise


def ensure_clean_git_state(autocommit: bool = False, submit_command: str | None = None) -> str:
    """
    Check git is clean locally and return the current commit hash.

    Untracked files (that git doesn't ignore) don't block the submission, but a warning lists
    them, because untracked files don't reach the clusters.
    """
    git_status = subprocess.run(["git", "status", "--porcelain"], capture_output=True, text=True)
    lines = git_status.stdout.splitlines()
    untracked = [line.removeprefix("?? ") for line in lines if line.startswith("??")]
    if untracked:
        console.print(
            "Warning: these untracked files are not sent to the cluster:\n"
            + "".join(f"  {path}\n" for path in untracked)
            + "Commit the ones that the job needs, and add the others to `.gitignore` to hide "
            "this warning.",
            style="yellow",
            markup=False,  # File names can contain brackets, which rich would read as markup.
        )
    dirty_lines = [line for line in lines if not line.startswith("??")]
    if dirty_lines:
        if autocommit:
            if submit_command is None:
                raise ValueError("submit_command is required when autocommit=True")
            create_submit_commit(submit_command)
        elif not (os.environ.get("SKIP_CLEAN_GIT_CHECK", "0") == "1"):
            message = (
                "Working directory is dirty. Jobs run the committed code, without these changes:\n"
                + "".join(f"  {line}\n" for line in dirty_lines)
                + "Please commit these changes before submitting, or use `--autocommit` "
                "(`hydra.launcher.autocommit=True` when using Hydra)."
            )
            if console.quiet:
                # `--quiet` and `--parsable` silence the console, but `sys.exit` still prints
                # this message, on stderr.
                sys.exit(message)
            console.print(message, style="red", markup=False)  # File names can contain brackets.
            sys.exit(1)

    # In GitHub Actions PR jobs we can be on a detached merge commit that doesn't exist on
    # the synced remote checkout. Prefer the branch tip commit in that case.
    current_branch = subprocess.check_output(
        ["git", "rev-parse", "--abbrev-ref", "HEAD"], text=True
    ).strip()
    if current_branch == "HEAD" and os.environ.get("GITHUB_ACTIONS"):
        github_head_ref = os.environ.get("GITHUB_HEAD_REF", "").strip()
        if github_head_ref:
            remote_head_ref = f"origin/{github_head_ref}"
            remote_head_result = subprocess.run(
                ["git", "rev-parse", "--verify", remote_head_ref],
                capture_output=True,
                text=True,
            )
            if remote_head_result.returncode == 0:
                return remote_head_result.stdout.strip()
            console.log(
                f"Could not resolve {remote_head_ref}. Falling back to local HEAD commit.",
                style="yellow",
            )

    # Capture current commit hash.
    return subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
