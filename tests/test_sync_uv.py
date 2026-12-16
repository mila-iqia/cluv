"""Unit tests for the remote `uv sync` command."""

import importlib
from pathlib import PurePosixPath
from unittest import mock

import pytest

from cluv.cache import ProjectStateOnCluster
from cluv.remote import Remote

sync_module = importlib.import_module("cluv.cli.sync")


@pytest.mark.parametrize(
    ("hostname", "max_jobs"),
    [("mila", 1), ("tamia", 1), ("narval", 6), ("custom", 6)],
)
@pytest.mark.parametrize("uv_cache_dir", [None, "$SCRATCH/uv-cache"])
async def test_run_uv_sync_limits_build_jobs(
    monkeypatch: pytest.MonkeyPatch, hostname: str, max_jobs: int, uv_cache_dir: str | None
):
    monkeypatch.setattr(sync_module.subprocess, "getoutput", lambda command: "commit")
    run = mock.AsyncMock()
    monkeypatch.setattr(Remote, "run", run)
    state = ProjectStateOnCluster()

    await sync_module.run_uv_sync(Remote(hostname), PurePosixPath("/project"), state, uv_cache_dir)

    cache_env = f"UV_CACHE_DIR={uv_cache_dir} " if uv_cache_dir else ""
    reinstall = " --reinstall" if uv_cache_dir else ""
    run.assert_awaited_once_with(
        f"bash --login -c 'MAX_JOBS={max_jobs} {cache_env}"
        f"uv --directory=/project sync --quiet{reinstall}'"
    )
    assert state.last_uv_sync_git_commit == "commit"


async def test_run_uv_sync_skips_current_commit(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(sync_module.subprocess, "getoutput", lambda command: "commit")
    run = mock.AsyncMock()
    monkeypatch.setattr(Remote, "run", run)
    state = ProjectStateOnCluster(last_uv_sync_git_commit="commit")

    await sync_module.run_uv_sync(Remote("mila"), PurePosixPath("/project"), state)

    run.assert_not_awaited()
    assert state.last_uv_sync_git_commit == "commit"


@pytest.mark.parametrize(
    ("config_extras", "flags", "uv_sync_args"),
    [
        ([], {}, []),
        (["hydra"], {}, ["--extra", "hydra"]),
        (["hydra"], {"extras": ["viz", "hydra"]}, ["--extra", "hydra", "--extra", "viz"]),
        (["hydra", "viz"], {"no_extras": ["hydra"]}, ["--extra", "viz", "--no-extra", "hydra"]),
        (
            ["hydra"],
            {"all_extras": True, "no_extras": ["sim"]},
            ["--all-extras", "--no-extra", "sim"],
        ),
    ],
    ids=["none", "config", "--extra adds", "--no-extra removes", "--all-extras"],
)
def test_uv_sync_extras_args(config_extras: list[str], flags: dict, uv_sync_args: list[str]):
    assert sync_module.uv_sync_extras_args(config_extras, **flags) == uv_sync_args
