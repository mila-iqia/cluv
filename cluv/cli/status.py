from __future__ import annotations

import asyncio
import logging
import shlex
import subprocess
from collections.abc import Collection
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Literal

from rich import box
from rich.console import Group, RenderableType
from rich.live import Live
from rich.panel import Panel
from rich.spinner import Spinner
from rich.table import Table
from rich.text import Text

from cluv.cache import Job, get_disabled_clusters, load_jobs
from cluv.cli.disable import DisabledCluster, format_remaining
from cluv.cli.login import get_remote_without_2fa_prompt
from cluv.config import get_cluv_config
from cluv.remote import get_multiplexing_options_to_use, run
from cluv.slurm import (
    FAILED_JOB_STATES,
    StorageStats,
    clean_job_state,
    parse_disk_quota,
    parse_diskusage_report,
    parse_savail,
    parse_sinfo_nodes,
    parse_slurm_time,
    parse_squeue_states,
    parse_timestamp,
    run_sacct,
)
from cluv.utils import console, current_cluster

logger = logging.getLogger(__name__)
__all__ = ["status"]


DEFAULT_SHOW_JOBS = 10


@dataclass
class ArrayTaskInfo:
    task_idx: str
    state: str
    elapsed: timedelta | None
    waited: timedelta | None


@dataclass
class LiveJobInfo:
    cluster: str
    state: str | None = None
    elapsed: timedelta | None = None
    waited: timedelta | None = None
    array_tasks: list[ArrayTaskInfo] | None = None

    def array_elapse_time(self) -> timedelta | None:
        """Total elapse time for all the tasks in the array"""
        if not self.array_tasks:
            return None

        sum_tasks = timedelta()
        for task in self.array_tasks:
            if task.elapsed is None:
                continue
            sum_tasks += task.elapsed

        return sum_tasks


@dataclass
class ClusterStatus:
    name: str
    online: bool
    gpu_stats: dict[str, tuple[int, int]]  # model -> (idle, total)
    storage: StorageStats
    job_states: dict[str, int]  # state -> number of the user's jobs (all jobs, not only cluv's)
    timed_out: bool = False  # the cluster did not answer within CLUSTER_TIMEOUT_SECONDS


def get_default_cluster_status(cluster: str, timed_out: bool = False) -> ClusterStatus:
    return ClusterStatus(
        name=cluster,
        online=False,
        gpu_stats={},
        storage=StorageStats(home_used=0, home_quota=0, scratch_used=0, scratch_quota=0),
        job_states={},
        timed_out=timed_out,
    )


# All commands are separated by a sentinel so we can split a single SSH output.
_SEP = "---CLUV-SEP---"

SINFO_LIST_GPUS = 'sinfo --noheader -N -o "%N %t %G" 2>/dev/null | sort -u | grep gpu'
# One state per line for each of the user's jobs, with array tasks listed individually.
SQUEUE_LIST_STATES = "squeue -u $USER -h -r -o %T 2>/dev/null"

# Script for DRAC clusters (diskusage_report, no savail/disk-quota)
_REMOTE_SCRIPT_DRAC = f"""
{SINFO_LIST_GPUS}; echo {_SEP}
timeout 1 diskusage_report 2>/dev/null; echo {_SEP}
echo {_SEP}
echo {_SEP}
{SQUEUE_LIST_STATES}; echo {_SEP}
"""

# Script for the Mila cluster (savail + disk-quota, no partition-stats/diskusage_report)
_REMOTE_SCRIPT_MILA = f"""
{SINFO_LIST_GPUS}; echo {_SEP}
echo {_SEP}
savail 2>/dev/null; echo {_SEP}
disk-quota 2>/dev/null; echo {_SEP}
{SQUEUE_LIST_STATES}; echo {_SEP}
"""

_MILA_CLUSTERS = {"mila"}

# How long `cluv status` waits for one cluster before giving up on it. A cluster in
# maintenance can accept the SSH connection and then never answer, and without a limit
# that one cluster holds back the tables for all the others (#297).
CLUSTER_TIMEOUT_SECONDS = 60.0


async def fetch_live_job_info(
    cluster: str,
    job_ids: list[int],
    disabled_clusters: dict[str, DisabledCluster],
) -> dict[int, LiveJobInfo]:
    """Batch-fetch Slurm state, elapsed, and wait-time for a list of job IDs.

    Gives up after `CLUSTER_TIMEOUT_SECONDS` and returns no jobs for that cluster, so one
    cluster that never answers does not hold back the jobs of the others.
    """
    try:
        return await asyncio.wait_for(
            _fetch_live_job_info(cluster, job_ids, disabled_clusters),
            timeout=CLUSTER_TIMEOUT_SECONDS,
        )
    except asyncio.TimeoutError:
        _warn_timeout(cluster)
        return {}


def _warn_timeout(cluster: str) -> None:
    logger.warning(f"[red]No answer from {cluster} after {CLUSTER_TIMEOUT_SECONDS:g} s[/red]")


async def _fetch_live_job_info(
    cluster: str,
    job_ids: list[int],
    disabled_clusters: dict[str, DisabledCluster],
) -> dict[int, LiveJobInfo]:
    start_time = datetime.now()

    if cluster in disabled_clusters:
        logger.info(f"[bold]{cluster}[/bold] is disabled; skipping jobs")
        return {}

    remote = await get_remote_without_2fa_prompt(cluster)
    if remote is None and cluster != current_cluster():
        logger.info(f"No connection to [bold]{cluster}[/bold]; skipping jobs")
        return {}

    ids_str = ",".join(str(id) for id in job_ids)

    try:
        raw = await run_sacct(
            remote, ids_str, format="JobID,State,Start,Submit,Elapsed", additional_args="--array"
        )
    except Exception as exc:
        logger.warning(f"[red]Could not get jobs {ids_str} for {cluster}: {exc}[/red]")
        return {}

    jobs: dict[int, LiveJobInfo] = {}
    array_tasks: dict[int, list[ArrayTaskInfo]] = {}
    now = datetime.now(timezone.utc)

    for line in raw.splitlines():
        # Should have 5 columns
        parts = line.strip().split("|")
        if len(parts) != 5:
            continue
        job_id_str, state, start_str, submit_str, elapsed_str = parts

        waited = None
        try:
            submit_dt = parse_timestamp(submit_str).replace(tzinfo=timezone.utc)
            start = start_str.strip()  # If the job haven't started yet
            if start in ("Unknown", "None"):
                waited = now - submit_dt
            else:
                start_dt = parse_timestamp(start).replace(tzinfo=timezone.utc)
                waited = start_dt - submit_dt
        except (ValueError, OverflowError):
            pass

        job_id_str = job_id_str.strip()
        state = clean_job_state(state.strip())
        elapsed = parse_slurm_time(elapsed_str)

        # Handle array tasks separately so we can aggregate them under their parent job.
        if "_" in job_id_str:
            parent_id_str, task_idx = job_id_str.split("_", 1)
            parent_id = int(parent_id_str)
            task = ArrayTaskInfo(task_idx, state=state, elapsed=elapsed, waited=waited)

            if parent_id in array_tasks:
                array_tasks[parent_id].append(task)
            else:
                jobs[parent_id] = LiveJobInfo(cluster=cluster)
                array_tasks[parent_id] = [task]
        else:
            job_id = int(job_id_str.strip())
            jobs[job_id] = LiveJobInfo(
                cluster=cluster, state=state, elapsed=elapsed, waited=waited
            )

    # Merge jobs and array_tasks
    for job_id, array in array_tasks.items():
        jobs[job_id].array_tasks = array

    logger.info(
        f"Fetched {len(jobs)} [bold]{cluster}[/bold] jobs in "
        f"{(datetime.now() - start_time).total_seconds()} seconds"
    )

    return jobs


async def get_cluster_status(
    cluster: str,
    disabled_clusters: dict[str, DisabledCluster],
) -> ClusterStatus:
    """Fetch live Slurm data from a remote cluster and return a ClusterStatus.

    Uses a single SSH round-trip. Falls back gracefully when commands are
    unavailable (e.g. partition-stats is DRAC-only).

    Gives up after `CLUSTER_TIMEOUT_SECONDS` and returns the same empty status as a
    cluster that could not be reached, with `timed_out` set. The limit covers the
    connection check too, not only the remote command, because either can hang.
    """
    try:
        return await asyncio.wait_for(
            _get_cluster_status(cluster, disabled_clusters),
            timeout=CLUSTER_TIMEOUT_SECONDS,
        )
    except asyncio.TimeoutError:
        _warn_timeout(cluster)
        return get_default_cluster_status(cluster, timed_out=True)


async def _get_cluster_status(
    cluster: str,
    disabled_clusters: dict[str, DisabledCluster],
) -> ClusterStatus:
    start_time = datetime.now()

    if cluster in disabled_clusters:
        logger.info(f"[bold]{cluster}[/bold] is disabled; returning empty status")
        return get_default_cluster_status(cluster)

    # Use get_remote_without_2fa_prompt directly so we never filter out the
    # "current" cluster the way login() does. A working socket for mila is
    # perfectly usable even when /home/mila is mounted locally.
    remote = await get_remote_without_2fa_prompt(cluster)
    if remote is None and cluster != current_cluster():
        logger.info(f"No connection to [bold]{cluster}[/bold]; returning empty status")
        return get_default_cluster_status(cluster)

    script = _REMOTE_SCRIPT_MILA if cluster in _MILA_CLUSTERS else _REMOTE_SCRIPT_DRAC
    command = f"bash -l -c '{script}'"

    try:
        if remote:
            raw = await remote.get_output(command, hide=True, warn=True, display=False)
        else:
            raw = (await run(tuple(shlex.split(command)), hide=True)).stdout.strip()
    except Exception as exc:
        logger.warning(f"[red]Could not reach {cluster}: {exc}[/red]")
        return get_default_cluster_status(cluster)

    parts = raw.split(_SEP)
    sinfo_out, diskusage_out, savail_out, disk_quota_out, squeue_out = parts[:5]

    # --- GPU info: prefer savail (Mila) over sinfo (DRAC) ---
    gpu_stats = parse_savail(savail_out) or parse_sinfo_nodes(sinfo_out)

    # --- Storage: prefer diskusage_report (DRAC, per-user quotas);
    #     fall back to disk-quota (Mila: lfs for $HOME, beegfs for $SCRATCH) ---
    storage = parse_diskusage_report(diskusage_out)
    if storage.home_quota == 0:
        storage = parse_disk_quota(disk_quota_out)

    logger.info(
        f"Fetched [bold]{cluster}[/bold] status in "
        f"{(datetime.now() - start_time).total_seconds()} seconds"
    )

    return ClusterStatus(
        name=cluster,
        online=True,
        gpu_stats=gpu_stats,
        storage=storage,
        job_states=parse_squeue_states(squeue_out),
    )


# ---------------------------------------------------------------------------
# UI helpers
# ---------------------------------------------------------------------------
def _format_duration(duration: timedelta | None) -> str:
    if duration is None:
        return ""

    d, rem = divmod(int(duration.total_seconds()), 86400)
    h, rem = divmod(rem, 3600)
    m, s = divmod(rem, 60)

    if d:
        return f"{d}d{h:02d}h"
    elif h:
        return f"{h}h{m:02d}m"
    elif m:
        return f"{m}m{s:02d}s"
    return f"{s}s"


def _state_text(state: str) -> Text:
    state = state.strip().upper()
    if state == "RUNNING":
        return Text(state, style="green")
    elif state == "PENDING":
        return Text(state, style="yellow")
    elif state in ("COMPLETED", "COMPLETING"):
        return Text(state, style="blue")
    elif state in FAILED_JOB_STATES:
        return Text(state, style="red")
    return Text(state)


def _bar(used: float, total: float, width: int = 10) -> Text:
    """Return a coloured block-character progress bar."""
    ratio = used / total if total else 0
    filled = int(ratio * width)
    bar_str = "▰" * filled + "▱" * (width - filled)
    pct = ratio * 100
    if pct < 60:
        colour = "green"
    elif pct < 85:
        colour = "yellow"
    else:
        colour = "red"
    return Text(f"{bar_str} {pct:4.0f}%", style=colour)


def _gpu_bar(idle: int, total: int, width: int = 10) -> Text:
    """Return a bar that represents *free* GPUs (more free = greener)."""
    ratio = idle / total if total else 0
    filled = int(ratio * width)
    bar_str = "▰" * filled + "▱" * (width - filled)
    pct = ratio * 100
    if pct >= 20:
        colour = "green"
    elif pct >= 8:
        colour = "yellow"
    else:
        colour = "red"
    return Text(f"{bar_str} {idle:>4}/{total}", style=colour)


def _gpu_bars(gpu_stats: dict[str, tuple[int, int]]) -> Text:
    """Return one free-GPU bar per model, stacked vertically and labelled."""
    if not gpu_stats:
        return Text("N/A", style="dim")

    # The names are padded to the longest name of this cluster only, so that the bars of a
    # cluster don't move when a cluster with longer GPU names answers later.
    name_width = max(len(model) for model in gpu_stats)

    bars = Text()
    for i, (model, (idle, total)) in enumerate(gpu_stats.items()):
        if i:
            bars += Text("\n")
        if total == 0:
            bars += Text("N/A", style="dim")
        else:
            bars += Text(f"{model:<{name_width}} ", style="blue") + _gpu_bar(idle, total)
    return bars


# ---------------------------------------------------------------------------
# Main display
# ---------------------------------------------------------------------------
def _build_cluster_table(
    data: dict[str, ClusterStatus | None],
    disabled_clusters: dict[str, DisabledCluster],
) -> Table:
    """Build the cluster overview table with live status info and the user's job counts.

    A cluster mapped to `None` has not answered yet: its row shows a spinner next to its name.
    """
    table = Table(
        title="Cluster Overview",
        box=box.ROUNDED,
        show_lines=True,
        header_style="bold white on #1a1a2e",
        title_style="bold cyan",
        expand=True,
    )

    # Each column gets a fixed share of the width, whatever is in it, so that the columns
    # don't move while the clusters answer one after the other.
    table.add_column("Cluster", style="bold", ratio=2)
    table.add_column("Available GPUs (by type)", justify="left", ratio=5)
    table.add_column("My jobs", justify="left", ratio=2)
    table.add_column("Storage used", justify="left", ratio=4)

    for name, c in data.items():
        if c is None:
            table.add_row(Spinner("dots", text=Text(name)), "", "", "")
            continue

        status = Text("● ", style="bold green") if c.online else Text("⚠ ", style="bold red")
        cluster_name = Text(c.name, style="bold magenta" if c.online else "bold bright_black")
        cluster_status = status + cluster_name + "\n"

        if disabled_clusters_info := disabled_clusters.get(c.name):
            if disabled_clusters_info.disabled_until:
                cluster_status += Text(
                    f"Disabled\n({format_remaining(disabled_clusters_info.disabled_until)})"
                )
            else:
                cluster_status += Text("Disabled")
        elif c.timed_out:
            cluster_status += Text("No answer")

        my_jobs = Text("\n").join(
            Text(state, style="cyan") + Text(f" : {c.job_states.get(state, 0)}")
            for state in ("PENDING", "RUNNING")
        )

        home_bar = Text("$HOME     ", style="bold") + _bar(
            c.storage.home_used, c.storage.home_quota
        )
        scratch_bar = Text("$SCRATCH  ", style="bold") + _bar(
            c.storage.scratch_used, c.storage.scratch_quota
        )

        table.add_row(
            cluster_status,
            _gpu_bars(c.gpu_stats) if c.online else "-",
            my_jobs if c.online else "-",
            home_bar + "\n" + scratch_bar if c.online else "-",
        )

    return table


def _clusters_tip(clusters_status: dict[str, ClusterStatus | None]) -> Text | None:
    """What to try when some clusters did not answer, or when no cluster is connected."""
    # `cluv login` does not help with a cluster that timed out: while the local SSH
    # master process runs, it does not reconnect, even when the connection is dead (#266).
    if timed_out := [c.name for c in clusters_status.values() if c and c.timed_out]:
        return _no_answer_tip(timed_out)
    if clusters_status and all(c and not c.online for c in clusters_status.values()):
        return Text.from_markup(
            "No active connections to any clusters found. Run [bold]cluv login[/bold] first.",
            style="yellow",
        )
    return None


def _no_answer_tip(clusters: list[str]) -> Text:
    """What to try when some clusters did not answer within `CLUSTER_TIMEOUT_SECONDS`."""
    lines = [
        f"No answer from {', '.join(clusters)} after {CLUSTER_TIMEOUT_SECONDS:g} s. "
        "Possible causes: maintenance (status of the Alliance clusters: "
        "https://status.alliancecan.ca/), or a change of network on your side "
        "(sleep, Wi-Fi, VPN).",
        "To skip a cluster for now:",
        *(f"  cluv disable {cluster} 1d" for cluster in clusters),
        "To reset a connection:",
    ]
    for cluster in clusters:
        # Same multiplexing options as cluv's own ssh calls, so this targets cluv's socket.
        exit_command = shlex.join(
            ["ssh", *get_multiplexing_options_to_use(cluster), "-O", "exit", cluster]
        )
        lines.append(f"  {exit_command}, then cluv login {cluster}")
    return Text("\n".join(lines), style="yellow")


def _resolve_branch_names(cached_jobs: list[Job]) -> dict[str, str]:
    """Best-effort local lookup of a branch-relative name for each job's commit.

    Returns a mapping from commit hash to a name like `idea-x` or `idea-x~3`, for commits
    still reachable from a local branch (deleted or rebased branches can make some jobs
    unresolvable). All commits are named in a single `git name-rev` call.
    """
    commits = list({job.git_commit for job in cached_jobs})
    try:
        result = subprocess.run(
            ["git", "name-rev", "--name-only", "--refs=refs/heads/*", "--annotate-stdin"],
            input="\n".join(commits),
            capture_output=True,
            text=True,
            check=True,
        )
    except (subprocess.CalledProcessError, FileNotFoundError):
        return {}
    return {
        commit: name
        for commit, name in zip(commits, result.stdout.splitlines())
        if name != commit  # name-rev leaves commits with no reachable branch unchanged
    }


def _build_cluv_jobs_table(
    jobs: list[Job],
    branch_names: dict[str, str],
    live_info: dict[int, LiveJobInfo],
    waiting_clusters: Collection[str] = (),
) -> Table:
    """Build the jobs overview table with one row per job, enriched with live status info.

    `branch_names` comes from `_resolve_branch_names(jobs)`. The jobs on `waiting_clusters`,
    whose live info has not arrived yet, show a spinner.
    """
    table = Table(
        title="Cluv Jobs Overview",
        box=box.SIMPLE_HEAVY,
        header_style="bold white on #1a1a2e",
        title_style="bold cyan",
        expand=True,
    )

    # Each column gets a fixed share of the width, whatever is in it, so that the columns
    # don't move while the clusters answer one after the other.
    table.add_column("Cluster", style="bold magenta", ratio=3)
    table.add_column("Job ID", style="bold magenta", ratio=3)
    table.add_column("Branch (commit)", ratio=6)
    table.add_column("Submitted at", ratio=3)
    table.add_column("Job status", ratio=4)
    table.add_column("Waiting time", ratio=2)
    table.add_column("Elapsed time", ratio=2)

    for job in jobs:
        info = live_info.get(job.job_id)

        submitted_str = job.submitted_at.astimezone().strftime("%b %d %H:%M")

        if branch := branch_names.get(job.git_commit):
            commit_str = f"{branch} ({job.git_commit[:7]})"
        else:
            commit_str = job.git_commit[:7]

        job_id = Text(str(job.job_id))
        state, wait_time, elapsed_time = "-", "-", "-"

        if job.cluster in waiting_clusters:
            state, wait_time, elapsed_time = Spinner("dots"), "", ""
        elif info:
            if info.array_tasks:
                job_id += Text(f" [{len(info.array_tasks)}]", style="dim")
                state = _count_states(info.array_tasks)
                wait_time = "/"
                elapsed_time = _format_duration(info.array_elapse_time())
            else:
                state = _state_text(info.state or "-")
                wait_time = _format_duration(info.waited)
                elapsed_time = _format_duration(info.elapsed)

        table.add_row(
            job.cluster,
            job_id,
            commit_str,
            submitted_str,
            state,
            wait_time,
            elapsed_time,
        )

    return table


def _count_states(tasks: list[ArrayTaskInfo]) -> Text:
    counter: dict[str, int] = {}

    for task in tasks:
        if task.state not in counter:
            counter[task.state] = 1
        else:
            counter[task.state] += 1

    total = Text()
    for state, n in counter.items():
        total += _state_text(state) + Text(f" [{n}] ", style="dim")

    return total


def _build_cluster_table_legend() -> Panel:
    legend = (
        "[green]●[/green] connected  "
        "[red]⚠[/red] disconnected  "
        "[green]▰[/green] idle GPU  "
        "[red]▱[/red] busy GPU   "
        "[green]▰[/green]/[yellow]▰[/yellow]/[red]▰[/red] disk usage (low/med/high)"
    )
    return Panel(legend, title="Legend", border_style="dim", padding=(0, 1))


def _build_job_table_legend(max_jobs: int | None, total_jobs: int) -> Panel:
    if max_jobs is None or max_jobs >= total_jobs:
        return Panel(f"Showing {total_jobs} / {total_jobs} cluv jobs.", border_style="dim")

    return Panel(
        f"Showing {max_jobs} / {total_jobs} cluv jobs. Use --all-jobs to show all jobs.",
        border_style="dim",
    )


async def status(table: Literal["clusters", "jobs", "all"], all_jobs: bool) -> None:
    """Show status of clusters and jobs.

    Parameters:
        table: Which table(s) to show: "clusters", "jobs", or "all".

    Returns:
        None

    The "clusters" table shows live info about each cluster's GPU availability and storage usage,
    along with counts of all the user's pending/running jobs on that cluster (from `squeue`).

    The "jobs" table shows one row per job from the cache, with live status info (state,
    elapsed time, wait time).

    The tables fill in as the clusters answer: each cluster is asked for its status, then for
    its jobs, without waiting for the other clusters.
    """
    console.print()
    console.rule("[bold cyan]cluv status[/bold cyan]")
    console.print()

    clusters = get_cluv_config().clusters_names
    disabled_clusters = get_disabled_clusters()
    show_clusters = table in ("clusters", "all")
    show_jobs = table in ("jobs", "all")

    cached_jobs = load_jobs() if show_jobs else []
    max_jobs = None if all_jobs else DEFAULT_SHOW_JOBS
    # The most recent jobs first.
    shown_jobs = list(reversed(cached_jobs))[:max_jobs]
    branch_names = _resolve_branch_names(shown_jobs) if shown_jobs else {}
    cluster_to_job_ids: dict[str, list[int]] = {}
    for job in shown_jobs:
        if job.cluster in clusters:
            cluster_to_job_ids.setdefault(job.cluster, []).append(job.job_id)

    # Filled in as the clusters answer. The status of a cluster is `None` until it answers.
    clusters_status: dict[str, ClusterStatus | None] = dict.fromkeys(clusters)
    jobs_status: dict[int, LiveJobInfo] = {}
    clusters_waited_for_jobs = set(cluster_to_job_ids)

    async def fetch(cluster: str) -> None:
        try:
            if show_clusters:
                cluster_status = await get_cluster_status(cluster, disabled_clusters)
                clusters_status[cluster] = cluster_status
                # A cluster that did not answer the status query is not asked for its jobs
                # too, so `cluv status` waits for it only once.
                if cluster_status.timed_out:
                    return
            if cluster in cluster_to_job_ids:
                jobs_status.update(
                    await fetch_live_job_info(
                        cluster, cluster_to_job_ids[cluster], disabled_clusters
                    )
                )
        finally:
            clusters_waited_for_jobs.discard(cluster)

    def render() -> Group:
        renderables: list[RenderableType] = []
        if show_clusters:
            renderables += [
                _build_cluster_table(clusters_status, disabled_clusters),
                _build_cluster_table_legend(),
            ]
            if tip := _clusters_tip(clusters_status):
                renderables.append(tip)
            renderables.append("")
        if show_jobs:
            renderables += [
                _build_cluv_jobs_table(
                    shown_jobs, branch_names, jobs_status, clusters_waited_for_jobs
                ),
                _build_job_table_legend(max_jobs, len(cached_jobs)),
                "",
            ]
        return Group(*renderables)

    with Live(get_renderable=render, console=console, refresh_per_second=4):
        await asyncio.gather(*(fetch(cluster) for cluster in clusters))
