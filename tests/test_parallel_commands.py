"""Tests of cluv commands that run at the same time on the same project (#283).

Each test starts processes that act like separate cluv commands (`cluv submit`, `cluv disable`,
`cluv status`) and share the same cache folder. The test then checks that no command crashed and
that no change to the cache got lost.
"""

import asyncio
import importlib
import multiprocessing
import time
from collections.abc import Callable
from datetime import datetime
from pathlib import Path

import pytest

import cluv.cache
from cluv.cache import Job, disable_cluster, get_disabled_clusters, load_jobs, read_cache, save_job
from cluv.config import CluvConfig, PartialClusterConfig
from cluv.remote import Remote

# Not `import cluv.cli.sync`: that gives the `sync` function that `cluv.cli` exports.
sync_module = importlib.import_module("cluv.cli.sync")


@pytest.fixture
def fake_cache_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    cache_dir = tmp_path / "cache"
    cache_dir.mkdir()
    monkeypatch.setattr(cluv.cache, cluv.cache._get_cache_dir.__name__, lambda: cache_dir)
    return cache_dir


def start_cluv_process(
    cache_dir: Path, function: Callable[..., None], *args
) -> multiprocessing.Process:
    """Start a new Python process, like a new cluv command, that runs `function(*args)`.

    The new process uses `cache_dir` as cluv's cache folder: the `fake_cache_dir` fixture only
    changes the cache folder of the test's own process.
    """
    # "spawn" starts a fresh Python process, the same way on Linux and macOS.
    process = multiprocessing.get_context("spawn").Process(
        target=_run_with_cache_dir, args=(cache_dir, function, *args)
    )
    process.start()
    return process


def _run_with_cache_dir(cache_dir: Path, function: Callable[..., None], *args) -> None:
    cluv.cache._get_cache_dir = lambda: cache_dir
    function(*args)


def disable_clusters(clusters: list[str]) -> None:
    """Like `cluv disable <cluster>` for each cluster, one after the other."""
    for cluster in clusters:
        disable_cluster(cluster)


def test_read_cache_while_another_command_writes_it(fake_cache_dir: Path):
    """Reading the cache while another cluv command writes it always gives a complete cache.

    `write_cache` used to empty the cache file before writing the new content into it: a
    `read_cache` at that moment failed with the `ValidationError` of #283.
    """
    writer = start_cluv_process(fake_cache_dir, disable_clusters, ["mila"] * 300)
    while writer.is_alive():
        read_cache()
    assert writer.exitcode == 0


def test_commands_that_disable_clusters_at_the_same_time(fake_cache_dir: Path):
    """4 cluv commands disable 25 clusters each at the same time: all 100 end up disabled.

    `disable_cluster` reads the cache, adds the cluster, then writes the whole cache back. Without
    the cache lock, two commands could read the same cache: the second write then erased the
    cluster added by the first write.
    """
    processes = [
        start_cluv_process(
            fake_cache_dir, disable_clusters, [f"cluster-{i}" for i in range(start, start + 25)]
        )
        for start in (0, 25, 50, 75)
    ]
    for process in processes:
        process.join()
    assert [process.exitcode for process in processes] == [0, 0, 0, 0]
    assert len(get_disabled_clusters()) == 100


def save_jobs(job_ids: range) -> None:
    """Like `cluv submit` saving the jobs it submitted, one after the other."""
    for job_id in job_ids:
        save_job(
            Job(
                cluster="mila",
                remote=None,
                job_script=Path("scripts/job.sh"),
                sbatch_args={},
                program_args=[],
                sbatch_command="",
                n_chunks=None,
                git_commit="deadbeef",
                job_id=job_id,
                submitted_at=datetime.now(),
            )
        )
        time.sleep(0.001)  # Spreads the saves over time, so that they overlap the rewrites.


def test_jobs_saved_while_cluv_status_rewrites_the_job_history(fake_cache_dir: Path):
    """While `cluv status` rewrites the job history, the jobs that `cluv submit` saves stay in it.

    Here, 3 `cluv submit` save 100 jobs each. `load_jobs` (used by `cluv status`) rewrites the job
    history when the history has an unreadable line. Without the cache lock, a job saved between
    the read and the rewrite of `load_jobs` disappeared from the history.
    """
    processes = [
        start_cluv_process(fake_cache_dir, save_jobs, range(start, start + 100))
        for start in (0, 100, 200)
    ]
    jobs_path = cluv.cache._get_cached_jobs_path()
    while any(process.is_alive() for process in processes):
        with jobs_path.open("a") as f:
            f.write("unreadable line\n")  # Makes the next `load_jobs` rewrite the job history.
        load_jobs()
    assert [process.exitcode for process in processes] == [0, 0, 0]
    assert sorted(job.job_id for job in load_jobs()) == list(range(300))


CLUSTERS = ["mila", "nibi", "fir", "rorqual", "vulcan"]  # The clusters of #283.


async def _do_nothing(*args, **kwargs) -> list:
    return []


def sync_like_cluv_submit(n_times: int) -> None:
    """Sync all the clusters at once, as `cluv submit first` does, `n_times` in a row.

    This runs cluv's own sync code, which reads and writes the cache. Only the steps that run
    commands on the clusters (install uv, clone the project, `uv sync`...) do nothing.
    """
    # Paths without `$` variables: cluv has nothing to expand on the clusters.
    config = CluvConfig(
        results_path="/results",
        clusters={cluster: PartialClusterConfig(project_dir="/project") for cluster in CLUSTERS},
    )
    setattr(sync_module, sync_module.get_cluv_config.__name__, lambda: config)
    for step in (
        sync_module.install_uv,
        sync_module.clone_project,
        sync_module.run_uv_sync,
        sync_module.create_results_dir_with_symlink_to_scratch,
        sync_module.fetch_results,
    ):
        setattr(sync_module, step.__name__, _do_nothing)

    async def sync_all_clusters():
        await asyncio.gather(
            *(sync_module.sync_per_cluster_part(Remote(hostname=cluster)) for cluster in CLUSTERS)
        )

    for _ in range(n_times):
        asyncio.run(sync_all_clusters())


def test_cluv_submit_commands_run_at_the_same_time(fake_cache_dir: Path):
    """8 `cluv submit first` run at the same time, as in #283: none of them crashes."""
    processes = [start_cluv_process(fake_cache_dir, sync_like_cluv_submit, 3) for _ in range(8)]
    for process in processes:
        process.join()
    assert [process.exitcode for process in processes] == [0] * 8
