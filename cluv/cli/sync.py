from __future__ import annotations

import asyncio
import datetime
import logging
import os
import re
import shlex
import shutil
import subprocess
from pathlib import Path, PurePosixPath
from typing import Literal

import milatools.cli
import milatools.utils.parallel_progress

from cluv.cache import ProjectStateOnCluster, get_disabled_clusters, read_cache, update_cache
from cluv.cli.disable import print_disabled_clusters
from cluv.cli.login import get_remote_without_2fa_prompt, login
from cluv.config import CluvConfig, find_pyproject, get_cluv_config, load_cluv_config
from cluv.job import get_datasets_path
from cluv.remote import Remote, list_remote_run_dirs, run
from cluv.utils import console, console_lock, current_cluster, set_context

milatools.cli.console = console
milatools.utils.parallel_progress.console = console
logger = logging.getLogger(__name__)

__all__ = ["sync", "install_uv", "clone_project", "fetch_results"]


# Groups of cluster hostnames that are actually distinct login nodes of the same physical
# cluster, sharing a single filesystem (confirmed live via SSH: `trillium` and `trillium-gpu`
# mount the identical NFS export at $HOME). Syncing with more than one cluster in the same group
# at a time is pointless (it's the same on-disk checkout) and unsafe (concurrent `git`/`uv sync`
# commands from two hosts race on that shared checkout).
CLUSTERS_SHARING_A_FILESYSTEM: list[frozenset[str]] = [
    frozenset({"trillium", "trillium-gpu"}),
]

# TODO: Control the 'hide' and 'display' / etc using the --verbose flag value, in addition to the loglevel.
# TODO: Pipe the commands and their outputs / stderr to separate files for each cluster, so people can easily inspect
# what might have gone wrong. Also include a message at the end like "Check <logs_dir>/{cluster}.log for details."


async def sync(
    clusters: list[str] | None = None,
    sync_datasets: bool = True,
    extras: list[str] | None = None,
    all_extras: bool = False,
    no_extras: list[str] | None = None,
    fetch_results: bool = True,
) -> list[Remote]:
    """Synchronizes the current project across clusters.

    - Synchronizes code across all clusters.
    - Gathers results on the "main" cluster (mila)
    - Does `uv sync` that cluster as well
        - (Important so that jobs can be run in OFFLINE mode)

    Parameters:
        clusters: List of SSH hostnames of the target clusters. If empty, will attempt to sync
            with all clusters in the config that we have an active SSH connection to.
        sync_datasets: Whether to pull/push datasets from/to `data_source` as part of the sync.
        extras: Extras to install in addition to the `extras` of each cluster in the config.
        all_extras: Install all the extras.
        no_extras: Extras not to install, even if they are in the config or with `all_extras`.
        fetch_results: Whether to fetch results from each cluster as part of the sync.

    Returns:
        A list of Remote objects corresponding to the clusters that were synced with.
    """
    disabled = get_disabled_clusters()
    print_disabled_clusters(disabled)

    # The current cluster stays in `cluster_to_remote` (mapped to None) when it is a target: there
    # is nothing to sync with it, but it may need a copy of the dataset.
    if clusters:
        # Filter out explicitly-requested clusters that are disabled.
        enabled_clusters = [c for c in clusters if c not in disabled]
        cluster_to_remote = (
            await get_cluster_to_remote(enabled_clusters) if enabled_clusters else {}
        )
    else:
        # No cluster passed: sync with every cluster we have an active SSH connection to.
        cluster_to_remote = await get_cluster_to_remote(None)
        cluster_to_remote = {c: r for c, r in cluster_to_remote.items() if c not in disabled}

    remotes = [remote for remote in cluster_to_remote.values() if remote]
    if not remotes:
        raise RuntimeError(
            "Not currently connected to any Slurm cluster. "
            "Use `cluv login` to login and create reusable connections."
        )

    await sync_common_part(cluster_to_remote, sync_datasets=sync_datasets)

    remotes_to_sync = _remotes_to_actually_sync(remotes)
    skipped = [r.hostname for r in remotes if r not in remotes_to_sync]
    if skipped:
        console.log(
            f"[yellow]Not syncing separately with {skipped}: shares a filesystem with a "
            "cluster already being synced.[/yellow]"
        )

    console.log(
        f"[green]Synchronizing with the following clusters:[/green] "
        f"{[remote.hostname for remote in remotes]}"
    )
    await asyncio.gather(
        *(
            sync_per_cluster_part(
                remote,
                sync_datasets=sync_datasets,
                sync_results=fetch_results,
                extras=extras,
                all_extras=all_extras,
                no_extras=no_extras,
            )
            for remote in remotes_to_sync
        )
    )
    return remotes


async def pull_datasets_if_needed(
    here: str | None, config: CluvConfig, cluster_to_remote: dict[str, Remote | None]
):
    """Copies the data from the `data_source` cluster to this machine, if a target needs it.

    `cluster_to_remote` maps each target cluster to its `Remote`, and the current cluster to None
    when it is a target.
    """
    with set_context(console_lock, asyncio.Lock()):
        if (
            (source_cluster := config.data_source_cluster)
            and (source_path := config.data_source_path)
            and source_cluster != here
            # Jobs on the source cluster read the data at `data_source` directly, so only pull
            # when another target cluster needs a copy of it.
            and any(cluster != source_cluster for cluster in cluster_to_remote)
        ):
            # Fetch the data from the source cluster and copy it to the local datasets_path.
            source_remote = cluster_to_remote.get(source_cluster) or (
                await get_remote_without_2fa_prompt(source_cluster)
            )
            if not source_remote:
                connected = [r.hostname for r in cluster_to_remote.values() if r]
                raise RuntimeError(
                    f"[red]Unable to sync datasets, need a connection to the source cluster "
                    f"({source_cluster})[/red]. Current connections: {connected}\n"
                    f"Use `cluv login {source_cluster}` to create a reusable connection to the "
                    f"source cluster."
                )
            local_datasets_path = get_datasets_path()
            if not local_datasets_path:
                raise RuntimeError(
                    "`cluv.datasets_path` must be set in the Cluv config section of pyproject.toml to "
                    "sync datasets between clusters."
                )

            await _pull_datasets(source_remote, source_path, local_datasets_path)
        # else: data_source is a local path; data is already available locally, no pull needed


async def run_git_push_if_needed():
    if "GITHUB_ACTIONS" not in os.environ and not await _head_is_up_to_date():
        # NOTE: Skip this step in the GitHub CI, since the commit is already pushed (and we have errors).
        await run(("git", "push"), hide=False)


def _remotes_to_actually_sync(remotes: list[Remote]) -> list[Remote]:
    """Drops remotes that are just another login node for one already in the list.

    See `CLUSTERS_SHARING_A_FILESYSTEM`. Keeps the first remote seen from each group and
    preserves the order of `remotes` otherwise.
    """
    seen_groups: set[frozenset[str]] = set()
    to_sync: list[Remote] = []
    for remote in remotes:
        group = next((g for g in CLUSTERS_SHARING_A_FILESYSTEM if remote.hostname in g), None)
        if group is not None:
            if group in seen_groups:
                continue
            seen_groups.add(group)
        to_sync.append(remote)
    return to_sync


async def get_cluster_to_remote(
    cluster: Literal["first"] | str | list[str] | None,
) -> dict[str, Remote | None]:
    """Resolves cluster name(s) to `Remote`s, logging in to any that aren't already connected.

    Always includes the current cluster (mapped to `None`, meaning "run locally") if we're on
    one. When `cluster` is `"first"` or `None`, returns every cluster we have (or can get) an
    active connection to, plus the current cluster.
    """
    cluster_to_remote: dict[str, Remote | None] = {
        remote.hostname: remote for remote in (await get_active_remotes())
    }
    if here := current_cluster():
        cluster_to_remote[here] = None
    if cluster == "first" or cluster is None:
        return cluster_to_remote

    clusters = [cluster] if isinstance(cluster, str) else cluster
    missing_clusters = [c for c in clusters if c not in cluster_to_remote]
    if missing_clusters:
        remotes = await login(missing_clusters)
        assert remotes
        for remote in remotes:
            cluster_to_remote[remote.hostname] = remote

    return {cluster: cluster_to_remote[cluster] for cluster in clusters}


async def get_active_remotes() -> list[Remote]:
    """Returns the Remotes for each cluster which has an active SSH connection.

    Disabled clusters (see `cluv disable`) are excluded. Note that this can include more than one
    cluster from the same `CLUSTERS_SHARING_A_FILESYSTEM` group (e.g. both `trillium` and
    `trillium-gpu`): they're genuinely different Slurm clusters to submit jobs to, even though
    `sync()` only syncs the underlying (shared) checkout once.
    """
    clusters = get_cluv_config().clusters_names
    if (this_cluster := current_cluster()) and this_cluster in clusters:
        clusters.remove(this_cluster)
    disabled = get_disabled_clusters()
    clusters = [c for c in clusters if c not in disabled]
    connections = await asyncio.gather(
        *(get_remote_without_2fa_prompt(cluster) for cluster in clusters)
    )
    remotes = [conn for conn in connections if conn]  # keep the active connections.
    return remotes


async def sync_common_part(
    cluster_to_remote: dict[str, Remote | None], sync_datasets: bool = True
) -> None:
    """Sync steps that only need to happen once, regardless of how many clusters we're syncing
    or submitting to: push the local commit, and pull the dataset from its source cluster if
    needed.

    `cluster_to_remote` maps each target cluster to its `Remote`, and the current cluster to None
    when it is a target.
    """
    config = get_cluv_config()
    await run_git_push_if_needed()
    if sync_datasets:
        await pull_datasets_if_needed(current_cluster(), config, cluster_to_remote)


async def sync_per_cluster_part(
    cluster_remote: Remote | None,
    sync_datasets: bool = True,
    sync_results: bool = True,
    extras: list[str] | None = None,
    all_extras: bool = False,
    no_extras: list[str] | None = None,
) -> list[Path]:
    """Sync steps specific to one cluster: install uv, clone/update the project, `uv sync`
    (see `uv_sync_extras_args` for its extras), create the results
    dir and its `<project>/<results_symlink>` link, fetch back new results (unless
    `sync_results` is False), and push datasets to the cluster if needed.

    Does nothing (and returns an empty list) when `cluster_remote` is None (the current
    cluster), since there's nothing to sync to it.
    """
    if cluster_remote is None:
        return []

    remote = cluster_remote
    cluster = remote.hostname
    config = get_cluv_config()
    cluster_config = config.get_cluster_config(cluster)

    project_path = cluster_config.project_dir
    if project_path is None:
        local_project_dir = find_pyproject().parent
        if not local_project_dir.is_relative_to(Path.home()):
            raise RuntimeError(
                f"Project path is not set for cluster {cluster!r} in the Cluv config, and the "
                f"project root ({local_project_dir}) is not under $HOME. "
                f"Please set `cluv.project_dir` in the Cluv config section of pyproject.toml."
            )
        project_path = PurePosixPath("$HOME") / local_project_dir.relative_to(Path.home())
    project_path = await expandvars(remote, project_path)

    project_state = read_cache().project_states.get(cluster) or ProjectStateOnCluster()

    def _save():
        # Re-read the cache right before writing, instead of reusing the snapshot read at the
        # top of this function: multiple clusters' sync_per_cluster_part calls run concurrently
        # in the same event loop, each starting from its own initial read, so writing back a
        # stale full snapshot would clobber other clusters' updates. `update_cache` does that
        # re-read. Between its read and its write, there is no `await` (so the other cluster
        # tasks can't run) and it holds the cache lock (so other cluv processes can't write).
        with update_cache() as cache:
            cache.project_states[cluster] = project_state

    await install_uv(remote, project_state)
    _save()

    await clone_project(remote, project_path=project_path, project_state=project_state)
    _save()

    await run_uv_sync(
        remote,
        project_path,
        project_state,
        uv_cache_dir=cluster_config.env.get("UV_CACHE_DIR"),
        uv_sync_args=uv_sync_extras_args(cluster_config.extras, extras, all_extras, no_extras),
    )
    _save()

    results_path = await expandvars(remote, cluster_config.results_path)

    # Optional, but useful if it isn't already set up: Create a symlink at project_root/<symlink_name>
    # that points to the results_path (usually in $SCRATCH). This works with the example job script
    # templates, which have `--output=logs/%j/slurm-%j.out` (relative to the project root).
    await create_results_dir_with_symlink_to_scratch(
        remote,
        project_dir=project_path,
        results_symlink=config.results_symlink,
        results_path=results_path,
    )

    new_runs: list[Path] = []
    if sync_results:
        new_runs = await fetch_results(remote, config, project_state, results_path)
        _save()
    if new_runs:
        console.print(f"[green]Newly synced runs from [bold]{cluster}[/bold]:[/green]")
        for run_path in new_runs:
            console.print(f"  {run_path}")

    # Jobs on the source cluster read the data at `data_source` directly (see
    # `current_cluster_config`), so there is nothing to push to it.
    if sync_datasets and config.data_source and config.data_source_cluster != cluster:
        if config.data_source_cluster is None:
            # data_source is a local path; use it directly as the source.
            # Note: this tool targets POSIX (Linux/macOS) systems only; Windows drive-letter
            # paths (e.g. C:\...) are not supported.
            local_dataset_path = Path(os.path.expandvars(config.data_source))
        else:
            # Where `pull_datasets_if_needed` put the data, or the `data_source` path itself when
            # running on the source cluster.
            local_dataset_path = get_datasets_path()
            if not local_dataset_path:
                raise RuntimeError("data_source is set, so datasets_path should also be set!")
        await _push_datasets_to_remote(local_dataset_path, remote, config, project_state)
        _save()

    return new_runs


async def expandvars(remote: Remote, path: str | PurePosixPath) -> PurePosixPath:
    """Same idea as `os.path.expandvars`, but for a path on a remote machine. Just uses `echo`."""
    if "$" not in str(path):
        return PurePosixPath(path)
    return PurePosixPath(
        (
            await remote.get_output(
                f"bash --login -c 'echo {path}'", hide=True, warn=True, display=False
            )
        ).strip()
    )


async def run_uv_sync(
    remote: Remote,
    project_path: PurePosixPath,
    project_state: ProjectStateOnCluster,
    uv_cache_dir: str | None = None,
    uv_sync_args: list[str] | None = None,
):
    current_git_commit = subprocess.getoutput("git rev-parse HEAD").strip()
    extras_flags = "".join(f" {arg}" for arg in uv_sync_args or [])

    # `uv sync` is exact: it also *removes* extras that aren't requested. So a sync with different
    # extras than last time must run again even if the commit didn't change.
    if (
        project_state.last_uv_sync_git_commit == current_git_commit
        and (project_state.last_uv_sync_extras_flags or "") == extras_flags
    ):
        logger.info(
            f"uv sync was already run for the current commit ({current_git_commit}) on "
            f"{remote.hostname}. Skipping uv sync."
        )
        return
    # A cluster whose job environment sets UV_CACHE_DIR (see `get_sbatch_command`) most likely does
    # so because uv's default cache location ($HOME/.cache/uv) isn't reachable from its compute
    # nodes - which usually also means those compute nodes have no internet access either (that's
    # the case on trillium-gpu). If so, this `uv sync` - run here on the login node, which does have
    # internet - is the only chance to actually populate that cache before a job needs it.
    #
    # Deliberately not shlex-quoted, unlike the job-time env vars in `get_sbatch_command`: this runs
    # as a single `bash --login -c '...'` command sent directly over SSH, with no intermediate shell
    # hop, so a value containing e.g. `$SCRATCH` is expanded correctly by this same login shell -
    # quoting it would instead pass the literal, unexpanded string through.
    max_jobs = 1 if remote.hostname in {"mila", "tamia"} else 6
    env_prefix = f"MAX_JOBS={max_jobs} "
    if uv_cache_dir:
        env_prefix += f"UV_CACHE_DIR={uv_cache_dir} "
    # --reinstall: without a custom UV_CACHE_DIR, this `uv sync` also builds the venv the login node
    # itself would use, so a plain `uv sync` is enough - it downloads (and thereby caches) whatever
    # the venv doesn't already have. With a custom UV_CACHE_DIR, though, the *job* builds its own
    # separate, ephemeral venv (typically under $SLURM_TMPDIR) that starts out empty every run; if
    # this login-node venv already satisfies the lockfile (the common case after the first sync),
    # a plain `uv sync` here has nothing left to download and silently leaves that alternate cache
    # empty. --reinstall forces every package through cache/download regardless, so the directory
    # the job will actually read from gets populated either way.
    reinstall_flag = " --reinstall" if uv_cache_dir else ""
    await remote.run(
        f"bash --login -c '{env_prefix}uv --directory={project_path} sync --quiet"
        f"{reinstall_flag}{extras_flags}'"
    )
    project_state.last_uv_sync_git_commit = current_git_commit
    project_state.last_uv_sync_extras_flags = extras_flags
    _forget_uv_sync_of_clusters_sharing_a_filesystem_with(remote.hostname)


def _forget_uv_sync_of_clusters_sharing_a_filesystem_with(cluster: str) -> None:
    """Make the next sync of the clusters that share the filesystem of `cluster` run `uv sync`.

    They share its `.venv`, which the `uv sync` just run on `cluster` changed. Without this, their
    next sync would compare the commit and extras with their own last `uv sync`, and could skip
    the `uv sync` that their extras need.
    """
    group = next((g for g in CLUSTERS_SHARING_A_FILESYSTEM if cluster in g), None)
    if group is None:
        return
    with update_cache() as cache:
        for other_cluster in group - {cluster}:
            other_state = cache.project_states.get(other_cluster)
            if other_state is not None:
                other_state.last_uv_sync_git_commit = None


def uv_sync_extras_args(
    config_extras: list[str],
    extras: list[str] | None = None,
    all_extras: bool = False,
    no_extras: list[str] | None = None,
) -> list[str]:
    """The `--extra`, `--all-extras` and `--no-extra` arguments of `uv sync` on a cluster.

    `config_extras` are the `extras` of the cluster in the config, which the flags of the command
    line adjust: `extras` adds to them, `no_extras` removes from them, and `all_extras` installs
    every extra but `no_extras`. The `--no-extra` arguments are always passed: `uv sync` then
    checks their names.
    """
    no_extras = no_extras or []
    args = []
    if all_extras:
        args.append("--all-extras")
    else:
        to_install = []
        for extra in [*config_extras, *(extras or [])]:
            if extra not in to_install and extra not in no_extras:
                to_install.append(extra)
        for extra in to_install:
            args += ["--extra", extra]
    for extra in no_extras:
        args += ["--no-extra", extra]
    return args


async def install_uv(remote: Remote, project_state: ProjectStateOnCluster):
    # todo: These parts are common. No need to do them for each cluster. Not a big deal though.
    if not shutil.which("uv"):
        logger.error(
            "`uv` is not installed on this machine. Please install `uv` to ensure it's installed on the remote clusters as well."
        )
        # TODO: Do we want to just install it for them instead? (we already do it on the clusters, why not?)
        raise RuntimeError("`uv` is not installed on this machine.")

    # Get the version of `uv` used here, and install the same version everywhere.
    uv_version_here = (
        # uv --version outputs e.g. 'uv 0.11.0 (aarch64-unknown-linux-gnu)'.
        subprocess.getoutput("uv --version").strip().split()[1]
    )
    logger.debug(
        f"[green]Using uv version {uv_version_here} everywhere, since this is the version on this machine.[/green]"
    )
    if project_state.uv_version == uv_version_here:
        logger.info(
            f"uv version {uv_version_here} is already installed on {remote.hostname}, skipping."
        )
        return

    uv_path = await remote.get_output("bash -l -c 'which uv'", warn=True, hide=True, display=False)
    uv_path = uv_path.strip()
    cluster_doesnt_have_uv = not uv_path
    if cluster_doesnt_have_uv:
        logger.info(f"Installing uv on {remote.hostname}.")
        await remote.run("curl -LsSf https://astral.sh/uv/install.sh | sh")

    uv_version = await remote.get_output("bash -l -c 'uv --version'", hide=True, display=False)
    uv_version = uv_version.strip().split()[1]

    uv_version_is_different = uv_version.strip() != uv_version_here
    if uv_version_is_different:
        logger.info(f"Updating uv to version {uv_version_here} on the {remote.hostname} cluster.")
        await remote.run(f"bash -l -c 'uv self update {uv_version_here}'", hide=True)

    project_state.uv_version = uv_version_here


async def _head_is_up_to_date() -> bool:
    """Returns True if `git push` wouldn't push anything (local HEAD matches upstream).

    Fetches from the remote first, so the comparison reflects the actual state of the
    remote rather than a possibly-stale local tracking ref.
    """
    upstream = subprocess.run(
        ["git", "rev-parse", "--abbrev-ref", "--symbolic-full-name", "@{u}"],
        capture_output=True,
        text=True,
    )
    if upstream.returncode != 0:
        # No upstream configured for the current branch; can't tell, so don't skip.
        return False
    fetch_result = await run(("git", "fetch"), hide=True, warn=True)
    if fetch_result.returncode != 0:
        # Couldn't reach the remote; don't skip the push attempt.
        return False
    local_commit = subprocess.getoutput("git rev-parse HEAD").strip()
    upstream_commit = subprocess.getoutput(f"git rev-parse {upstream.stdout.strip()}").strip()
    return local_commit == upstream_commit


def _is_github_pr_ref(github_ref: str) -> bool:
    """Checks if this value (from the GITHUB_REF environment variable) is a GitHub PR ref."""
    return re.fullmatch(r"refs/pull/[0-9]+/(merge|head)", github_ref) is not None


async def clone_project(
    remote: Remote, project_path: PurePosixPath, project_state: ProjectStateOnCluster
) -> None:
    """Setup the project repo on all the remote clusters."""
    current_git_commit = subprocess.getoutput("git rev-parse HEAD").strip()

    # In the case of a subproject (like the examples in the cluv repo), these are different!
    local_project_root = find_pyproject().parent
    local_repo_dir = Path(subprocess.getoutput("git rev-parse --show-toplevel").strip())

    if local_project_root == local_repo_dir:
        cluster_repo_dir = project_path
    elif project_dir_is_configured(remote.hostname):
        # A subproject with an explicit `project_dir` for this cluster. The repo has to be cloned
        # somewhere that contains it, so strip the subproject's relative offset back off the
        # (already resolved) project path. Needed on clusters that refuse to run jobs out of $HOME.
        cluster_repo_dir = repo_dir_from_project_dir(
            project_path, local_project_root.relative_to(local_repo_dir)
        )
    elif not local_repo_dir.is_relative_to(Path.home()):
        # Try to find the directory where the project should be cloned on the cluster
        # by reading the pyproject.toml at the repo root. Hopefully it has a cluv config with project_dir set.
        cluster_repo_dir = None
        if (local_repo_dir / "pyproject.toml").exists():
            cluster_repo_dir = (
                load_cluv_config(local_repo_dir / "pyproject.toml")
                .get_cluster_config(remote.hostname)
                .project_dir
            )
        if not cluster_repo_dir:
            raise RuntimeError(
                f"Can't tell where to clone the current git repository on {remote.hostname}, "
                f"because the project isn't under $HOME, and there is no `project_dir` in the "
                f"subproject or in the root pyproject.toml."
            )
    else:
        cluster_repo_dir = PurePosixPath("$HOME" / local_repo_dir.relative_to(Path.home()))
        cluster_repo_dir = await expandvars(remote, cluster_repo_dir)

    if project_state.checked_out_git_commit == current_git_commit:
        logger.info(
            f"Project is already at commit {current_git_commit} on {remote.hostname}. Skipping."
        )
        return

    # TODO: This git info is shared, but currently repeatedly executed for each cluster.
    # Could be done only once.
    current_git_branch = subprocess.getoutput("git rev-parse --abbrev-ref HEAD").strip()
    detached_head = current_git_branch == "HEAD"

    git_remote_name = "origin"
    if not detached_head:
        git_remote_name = subprocess.check_output(
            ["git", "config", "--get", f"branch.{current_git_branch}.remote"],
            text=True,
        ).strip()
        git_remote_name = shlex.quote(git_remote_name)

    github_repo_url = subprocess.getoutput(
        f"git config --get remote.{git_remote_name}.url"
    ).strip()
    if not github_repo_url:
        raise RuntimeError(
            f"Could not determine Git remote URL from remote '{git_remote_name}'. "
            "Make sure your git remote is configured."
        )

    # We want to use git with ssh -o StrictHostKeyChecking=accept-new to facilitate first
    # communication with GitHub (notably on clusters that default to StrictHostKeyChecking=yes
    # rather than ask), which can be configured with the GIT_SSH_COMMAND environment variable.
    # GIT_TERMINAL_PROMPT=0 prevents git from hanging on a credential prompt when SSH keys are
    # not set up on the cluster; git will fail immediately with a clear error instead.
    gitenv = {
        "GIT_SSH_COMMAND": "ssh -o StrictHostKeyChecking=accept-new",
        "GIT_TERMINAL_PROMPT": "0",
    }

    # If the project isn't cloned yet, clone it.
    if not await remote_test("-d", cluster_repo_dir, remote):
        logger.info(f"Project isn't cloned yet on {remote.hostname}.")
        await remote.run(f"git clone {github_repo_url} {cluster_repo_dir}", hide=True, env=gitenv)

    # It actually matters where we do the fetch/pull commands from: We need to do them in the git
    # repo root, since the project subdir might not exist on the main/master branch!
    await remote.run(f"git -C {cluster_repo_dir} fetch --all --prune", hide=True, env=gitenv)

    # From the GitHub docs:
    # https://docs.github.com/en/actions/reference/workflows-and-actions/variables
    #     GITHUB_HEAD_REF: "The head ref or source branch of the pull request in a workflow run.
    #      This property is only set when the event that triggers a workflow run is either
    #      pull_request or pull_request_target. For example, feature-branch-1."
    github_head_ref = os.environ.get("GITHUB_HEAD_REF", "").strip()

    if not detached_head:
        # Simplest case. We're on a branch, life is good.
        await remote.run(
            f"git -C {cluster_repo_dir} checkout {current_git_branch}", hide=False, env=gitenv
        )
        await remote.run(f"git -C {cluster_repo_dir} pull", hide=False, env=gitenv)
    elif not github_head_ref:
        # Detached head with no PR branch: either a CI push on master (for example right after
        # merging a PR), or someone checked out a commit locally. Just detach at that exact commit.
        await remote.run(
            f"git -C {cluster_repo_dir} checkout --detach {current_git_commit}",
            hide=False,
            env=gitenv,
        )
    else:
        # Detached head with GITHUB_HEAD_REF set: a GitHub CI run on a pull request.
        await _checkout_github_ci_head(
            remote, cluster_repo_dir, gitenv, git_remote_name, github_head_ref
        )

    # Set the checked out commit for that project on that cluster. This will be written to the
    # cache to avoid unnecessary syncs later.
    await _update_submodules(remote, cluster_repo_dir, gitenv)
    project_state.checked_out_git_commit = current_git_commit


async def _checkout_github_ci_head(
    remote: Remote,
    cluster_repo_dir: PurePosixPath,
    gitenv: dict[str, str],
    git_remote_name: str,
    github_head_ref: str,
) -> None:
    """Checks out the branch GITHUB_HEAD_REF points to, for a detached-head GitHub CI run."""
    if (
        not re.fullmatch(r"[A-Za-z0-9._-]+(/[A-Za-z0-9._-]+)*", github_head_ref)
        or ".." in github_head_ref
    ):
        raise RuntimeError(f"Invalid GITHUB_HEAD_REF value: {github_head_ref!r}")
    # Quote in case there are spaces or other weird characters perhaps embedded in the branch name,
    # to avoid command injection vulnerabilities. We also check for some weird characters in the
    # branch name above, but this is just in case.
    github_head_ref = shlex.quote(github_head_ref)

    # The PR ref on the base repo (e.g. 'refs/pull/72/merge') when run by GitHub Actions for a PR.
    # Unlike the PR head branch, this ref exists on the base repo even when the PR comes
    # from a fork, so the project clones on the clusters can fetch it from their remote.
    # GitHub docs: "The fully-formed ref of the branch or tag that triggered the workflow run."
    github_ref = os.environ.get("GITHUB_REF", "").strip()
    github_ref = shlex.quote(github_ref)

    if _is_github_pr_ref(github_ref):
        # The head branch of a PR from a fork doesn't exist on the base repo, so
        # fetch the PR ref instead and create the branch from FETCH_HEAD.
        await remote.run(
            f"git -C {cluster_repo_dir} fetch {git_remote_name} {github_ref}",
            hide=False,
            env=gitenv,
        )
        await remote.run(
            f"git -C {cluster_repo_dir} checkout -B {github_head_ref} FETCH_HEAD",
            hide=False,
            env=gitenv,
        )
        return

    # GITHUB_REF was not a PR ref, so it could be a release or a tag? Or a branch that exists on the
    # base repo?
    # TODO: Use code coverage to check if/when we hit this case.

    safe_tracking_ref = shlex.quote(f"{git_remote_name}/{github_head_ref}")
    await remote.run(
        f"git -C {cluster_repo_dir} checkout -B {github_head_ref} {safe_tracking_ref}",
        hide=False,
        env=gitenv,
    )
    await remote.run(
        f"git -C {cluster_repo_dir} pull {git_remote_name} {github_head_ref}",
        hide=False,
        env=gitenv,
    )


async def _update_submodules(remote: Remote, repo_dir: PurePosixPath, gitenv: dict[str, str]):
    """Checks out the submodules (recursively) at the commits recorded in the checked-out commit.

    Without this, `uv sync` fails on projects with path dependencies inside submodules. This is a
    no-op in repos without submodules.
    """
    await remote.run(
        f"git -C {repo_dir} submodule update --init --recursive", hide=False, env=gitenv
    )


async def _pull_datasets(source_remote: Remote, source_path: str, local_datasets_path: Path):
    """Pull from source to the locally-resolved datasets_path."""
    # Resolve the env vars on the remote.
    source_host = source_remote.hostname
    if "$" in source_path:
        source_path = await source_remote.get_output(f"echo {source_path}")
    if "$" in str(local_datasets_path):
        # Important to stop here if there is $SCRATCH in the datasets_path and it is not set on
        # this machine.
        raise RuntimeError(
            f"Cannot resolve datasets_path '{local_datasets_path}' on this machine: "
            f"there are unknown environment variables in the path.\n"
            f"To avoid copying the datasets from {source_remote.hostname} to this machine, run "
            f"`cluv sync` from {source_remote.hostname}, or use the "
            f"`--no-sync-datasets` flag when running `uv sync` from this machine."
        )

    local_datasets_path.mkdir(parents=True, exist_ok=True)
    console.log(
        f"[green]Pulling datasets:[/green] {source_host}:{source_path} -> {local_datasets_path}"
    )
    if "$" in source_path:
        source_path = await source_remote.get_output(f"echo {source_path}")
    await run(
        (
            "rsync",
            "--archive",
            "--verbose",
            "--compress",
            "--copy-links",
            "--chmod=u+w",
            "--exclude=.git",
            "--exclude=.datalad",
            # Mila's /network/datasets folders are datalad datasets whose git-annex object
            # store lives in `.git.bak`. For ImageNet that is a second, 145GB copy of the
            # very archives we are already copying.
            "--exclude=.git.bak",
            f"{source_host}:{source_path}/",
            f"{local_datasets_path}/",
        ),
        _display=True,
    )


async def _push_datasets_to_remote(
    local_source: Path, remote: Remote, config: CluvConfig, project_state: ProjectStateOnCluster
):
    """Push dataset from a local path to the remote cluster's datasets_path."""
    datasets_path = config.get_cluster_config(remote.hostname).datasets_path
    if not datasets_path:
        raise RuntimeError(
            f"`cluv.datasets_path` must be set in the Cluv config section of pyproject.toml to "
            f"push datasets to {remote.hostname}."
        )
    last_datasets_dir_edit_time = datetime.datetime.fromtimestamp(local_source.stat().st_mtime)

    # Skip if we pushed after the last edit to the local source path.
    if (
        last_push_datasets_time := project_state.last_pushed_datasets
    ) and last_push_datasets_time > last_datasets_dir_edit_time:
        logger.info(
            f"Datasets at {local_source} were already pushed to {remote.hostname} and have not "
            f"changed since. Skipping."
        )
        return
    datasets_path_template = str(datasets_path)
    resolved_path = (
        await remote.get_output(
            f"bash --login -c 'echo {datasets_path_template}'", hide=True, display=False
        )
        if "$" in datasets_path_template
        else datasets_path_template
    ).strip()
    await remote.run(f"mkdir -p {resolved_path}", hide=True)
    await run(
        (
            "rsync",
            "--archive",
            "--verbose",
            "--compress",
            "--copy-links",
            "--chmod=u+w",
            "--exclude=.git",
            "--exclude=.datalad",
            # Mila's /network/datasets folders are datalad datasets whose git-annex object
            # store lives in `.git.bak`. For ImageNet that is a second, 145GB copy of the
            # very archives we are already copying.
            "--exclude=.git.bak",
            f"{local_source}/",
            f"{remote.hostname}:{resolved_path}/",
        ),
        _display=True,
    )
    last_push_datetime = datetime.datetime.now()
    project_state.last_pushed_datasets = last_push_datetime


async def fetch_results(
    remote: Remote,
    config: CluvConfig,
    project_state: ProjectStateOnCluster,
    results_path_on_cluster: PurePosixPath,
) -> list[Path]:
    """Fetches results from a remote cluster to local using rsync.

    `results_path_on_cluster` must have its env vars already resolved (see `expandvars`), since
    rsync would otherwise look for a literal `$SCRATCH/...` folder on the cluster.

    Returns the list of newly-synced run directories (those that did not exist locally before
    the rsync ran). Also updates `project_state.last_fetch_watermark` (see `cluv clean`).
    """
    results_path_here = Path(os.path.expandvars(config.results_path))
    results_path_here.mkdir(parents=True, exist_ok=True)

    # Snapshot the runs already present locally before syncing.
    existing_runs: set[Path] = (
        {p for p in results_path_here.iterdir() if p.is_dir()}
        if results_path_here.exists()
        else set()
    )

    await run(
        (
            "rsync",
            "--archive",
            "--verbose",
            "--compress",
            "--copy-links",
            "--chmod=u+w",
            f"{remote.hostname}:{results_path_on_cluster}/",
            f"{results_path_here}/",
        ),
        warn=True,
        hide=False,
    )

    remote_runs = await list_remote_run_dirs(remote, results_path_on_cluster)
    if remote_runs:
        project_state.last_fetch_watermark = max(mtime for _, mtime in remote_runs)

    if not results_path_here.exists():
        return []
    return sorted({p for p in results_path_here.iterdir() if p.is_dir()} - existing_runs)


async def create_results_dir_with_symlink_to_scratch(
    remote: Remote, project_dir: PurePosixPath, results_symlink: str, results_path: PurePosixPath
):
    """On the remote, create results_path and symlink project/<results_symlink> -> results_path.

    results_path may contain env vars (e.g. $SCRATCH); they are resolved via the remote login shell.
    """
    # Env vars should have been resolved by now.
    assert "$" not in str(results_path)
    assert "$" not in str(project_dir)
    symlink_path = project_dir / results_symlink

    # Create the target directory if it doesn't already exist.
    if not await remote_test("-d", results_path, remote):
        result = await remote.run(f"mkdir -p {results_path}", warn=True, hide=True)
        if result.returncode != 0:
            logger.warning(
                f"Failed to create {results_path} on {remote.hostname}. "
                f"Results will be stored in {symlink_path}, which may fill up $HOME."
            )
            await remote.run(f"mkdir -p {symlink_path}", warn=True, hide=True)
            return

    # If a symlink already exists at the path (valid or broken), nothing to do.
    if await remote_test("-L", symlink_path, remote):
        return

    # If a real file/directory exists there, warn, the user may be filling up $HOME.
    if await remote_test("-e", symlink_path, remote):
        logger.warning(
            f"{symlink_path} on {remote.hostname} is a real directory, not a symlink. "
            f"You may end up filling up $HOME. Consider replacing it with a symlink to {results_path}."
        )
        return

    # Nothing at the path yet, create the symlink.
    result = await remote.run(
        f"ln -s -T {results_path} {symlink_path}",
        warn=True,
        hide=True,
    )
    if result.returncode != 0:
        logger.warning(
            f"Failed to create symlink {symlink_path} -> {results_path} on {remote.hostname}: {result.stderr}\n"
        )


async def remote_test(
    flag: Literal["-d", "-e", "-L"], path: str | PurePosixPath, remote: Remote
) -> bool:
    """Returns True if `test {flag} {path}` succeeds on the remote."""
    result = await remote.run(f"test {flag} {path}", warn=True, hide=True)
    return result.returncode == 0


def project_dir_is_configured(cluster: str) -> bool:
    """Whether a `project_dir` is set for this cluster (globally or per-cluster)."""
    return get_cluv_config().get_cluster_config(cluster).project_dir is not None


def repo_dir_from_project_dir(
    project_dir: PurePosixPath | str, project_dir_relative_to_repo: PurePosixPath | Path
) -> PurePosixPath:
    """Where to clone the git repo, given where its subproject should live on a cluster.

    `project_dir` points at the subproject (e.g. `examples/imagenet`), but the repository has to be
    cloned at a path that contains it, so the subproject's relative offset is stripped back off.

    >>> repo_dir_from_project_dir("/scratch/me/repos/cluv/examples/imagenet", "examples/imagenet")
    PurePosixPath('/scratch/me/repos/cluv')
    >>> repo_dir_from_project_dir("/scratch/me/cluv/sub", "sub")
    PurePosixPath('/scratch/me/cluv')
    """
    depth = len(PurePosixPath(project_dir_relative_to_repo).parts)
    return PurePosixPath(project_dir).parents[depth - 1]
