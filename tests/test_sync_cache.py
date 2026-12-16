"""Regression test for a cache-clobbering race in `sync_per_cluster_part`.

Each cluster's `sync_per_cluster_part` call used to read the whole on-disk cache once at the
start, then repeatedly write that same stale snapshot back after each step. Since `sync()`
runs every cluster's task concurrently, whichever cluster's task saved last would overwrite
every other cluster's just-written state -- including `last_fetch_watermark`, which is
exactly what `cluv clean` depends on to avoid over-deleting.
"""

from __future__ import annotations

import importlib
from datetime import datetime, timezone
from pathlib import PurePosixPath
from unittest import mock

import pytest

from cluv.cache import ProjectStateOnCluster, read_cache, write_cache
from cluv.config import CluvConfig, PartialClusterConfig
from cluv.remote import Remote

sync_module = importlib.import_module("cluv.cli.sync")


@pytest.fixture
def fake_cache_dir(tmp_path, monkeypatch: pytest.MonkeyPatch):
    cache_dir = tmp_path / "cache"
    cache_dir.mkdir()
    import cluv.cache

    monkeypatch.setattr(cluv.cache, cluv.cache._get_cache_dir.__name__, lambda: cache_dir)
    return cache_dir


async def test_save_does_not_clobber_a_concurrently_written_cluster(
    tmp_path, fake_cache_dir, monkeypatch: pytest.MonkeyPatch
):
    config = CluvConfig(
        results_path=str(tmp_path / "results"),
        clusters={"foo": PartialClusterConfig(project_dir="/home/user/proj")},
    )
    monkeypatch.setattr(sync_module, sync_module.get_cluv_config.__name__, lambda: config)
    monkeypatch.setattr(sync_module, sync_module.install_uv.__name__, mock.AsyncMock())
    monkeypatch.setattr(sync_module, sync_module.clone_project.__name__, mock.AsyncMock())
    monkeypatch.setattr(sync_module, sync_module.run_uv_sync.__name__, mock.AsyncMock())
    monkeypatch.setattr(
        sync_module,
        sync_module.create_results_dir_with_symlink_to_scratch.__name__,
        mock.AsyncMock(),
    )

    bar_watermark = datetime(2026, 6, 1, tzinfo=timezone.utc)

    async def fake_fetch_results(remote, config, project_state, results_path_on_cluster):
        # Simulate a sibling cluster's sync_per_cluster_part completing and writing its own
        # state to disk while our own task is still in progress.
        cache = read_cache()
        cache.project_states["bar"] = ProjectStateOnCluster(last_fetch_watermark=bar_watermark)
        write_cache(cache)

        project_state.last_fetch_watermark = datetime(2026, 7, 1, tzinfo=timezone.utc)
        return []

    monkeypatch.setattr(sync_module, "fetch_results", fake_fetch_results)

    await sync_module.sync_per_cluster_part(Remote(hostname="foo"))

    cache = read_cache()
    assert cache.project_states["bar"].last_fetch_watermark == bar_watermark
    assert cache.project_states["foo"].last_fetch_watermark == datetime(
        2026, 7, 1, tzinfo=timezone.utc
    )


@pytest.mark.parametrize(
    ("flags", "uv_sync_args"),
    [
        ({}, ["--extra", "hydra"]),
        ({"extras": ["viz"], "no_extras": ["hydra"]}, ["--extra", "viz", "--no-extra", "hydra"]),
    ],
)
async def test_sync_installs_the_extras_of_the_config(
    tmp_path,
    fake_cache_dir,
    monkeypatch: pytest.MonkeyPatch,
    flags: dict,
    uv_sync_args: list[str],
):
    """Without flags, as in `cluv run` and the Hydra launcher, `uv sync` installs the `extras` of
    the config. The flags adjust them."""
    config = CluvConfig(
        results_path=str(tmp_path / "results"),
        extras=["hydra"],
        clusters={"foo": PartialClusterConfig(project_dir="/home/user/proj")},
    )
    monkeypatch.setattr(sync_module, sync_module.get_cluv_config.__name__, lambda: config)
    monkeypatch.setattr(sync_module, sync_module.install_uv.__name__, mock.AsyncMock())
    monkeypatch.setattr(sync_module, sync_module.clone_project.__name__, mock.AsyncMock())
    run_uv_sync = mock.AsyncMock()
    monkeypatch.setattr(sync_module, sync_module.run_uv_sync.__name__, run_uv_sync)
    monkeypatch.setattr(
        sync_module,
        sync_module.create_results_dir_with_symlink_to_scratch.__name__,
        mock.AsyncMock(),
    )

    await sync_module.sync_per_cluster_part(Remote(hostname="foo"), sync_results=False, **flags)

    assert run_uv_sync.await_args.kwargs["uv_sync_args"] == uv_sync_args


async def test_uv_sync_extras_flags_and_rerun_when_they_change(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(sync_module.subprocess, "getoutput", lambda cmd: "abc123")
    remote = mock.Mock(hostname="foo", run=mock.AsyncMock())
    state = ProjectStateOnCluster()
    path = PurePosixPath("/home/me/proj")

    await sync_module.run_uv_sync(
        remote, path, state, uv_sync_args=["--extra", "a", "--no-extra", "sim"]
    )
    assert remote.run.await_count == 1
    assert remote.run.await_args.args[0].endswith("sync --quiet --extra a --no-extra sim'")

    # Same commit, same flags: skipped. Different flags: runs again.
    await sync_module.run_uv_sync(
        remote, path, state, uv_sync_args=["--extra", "a", "--no-extra", "sim"]
    )
    assert remote.run.await_count == 1
    await sync_module.run_uv_sync(
        remote, path, state, uv_sync_args=["--all-extras", "--no-extra", "sim"]
    )
    assert remote.run.await_count == 2
    assert remote.run.await_args.args[0].endswith("sync --quiet --all-extras --no-extra sim'")


async def _run_uv_sync_and_save(cluster: str, uv_sync_args: list[str]) -> bool:
    """Run `run_uv_sync` for `cluster` and save its state, as `sync_per_cluster_part` does.

    Returns whether `uv sync` ran.
    """
    remote = mock.Mock(hostname=cluster, run=mock.AsyncMock())
    state = read_cache().project_states.get(cluster) or ProjectStateOnCluster()
    await sync_module.run_uv_sync(
        remote, PurePosixPath("/home/me/proj"), state, uv_sync_args=uv_sync_args
    )
    cache = read_cache()
    cache.project_states[cluster] = state
    write_cache(cache)
    return remote.run.await_count == 1


async def test_uv_sync_reruns_after_a_uv_sync_through_a_cluster_sharing_the_filesystem(
    fake_cache_dir, monkeypatch: pytest.MonkeyPatch
):
    """trillium and trillium-gpu share one `.venv`. A `uv sync` through one of them changes it for
    the other, whose next sync must run `uv sync` again, even with the same commit and extras."""
    monkeypatch.setattr(sync_module.subprocess, "getoutput", lambda cmd: "abc123")

    assert await _run_uv_sync_and_save("trillium", ["--extra", "embed"])
    # Nothing stored for trillium-gpu yet: `uv sync` runs, and removes `embed` from the `.venv`.
    assert await _run_uv_sync_and_save("trillium-gpu", [])
    # Same commit and extras as the last `uv sync` of trillium, but `embed` is gone: runs again.
    assert await _run_uv_sync_and_save("trillium", ["--extra", "embed"])
    assert not await _run_uv_sync_and_save("trillium", ["--extra", "embed"])
