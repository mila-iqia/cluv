"""Tests for the `cluv run` command."""

import importlib
from pathlib import Path
from unittest import mock

import pytest

import cluv.__main__ as cluv_main

run_module = importlib.import_module("cluv.cli.run")


def test_run_cli_forwards_the_sync_options(monkeypatch: pytest.MonkeyPatch):
    """The options go before `<cluster>`: everything after it is the command."""
    monkeypatch.setattr(cluv_main, "run", mock_run := mock.AsyncMock())

    cluv_main.main(
        [
            "run",
            "--no-sync-datasets",
            "--no-fetch-results",
            "--extra",
            "viz",
            "mila",
            "--",
            "ls",
            "-la",
        ]
    )

    mock_run.assert_awaited_once_with(
        cluster="mila",
        command=["ls", "-la"],
        sync_datasets=False,
        fetch_results=False,
        extras=["viz"],
        all_extras=False,
        no_extras=None,
    )


async def test_run_passes_the_sync_options_to_sync(monkeypatch: pytest.MonkeyPatch):
    remote = mock.Mock(run=mock.AsyncMock())
    monkeypatch.setattr(run_module, "sync", mock_sync := mock.AsyncMock(return_value=[remote]))
    monkeypatch.setattr(
        run_module, "find_pyproject", lambda: Path.home() / "proj" / "pyproject.toml"
    )

    await run_module.run(["ls"], "mila", fetch_results=False, extras=["viz"])

    mock_sync.assert_awaited_once_with(
        clusters=["mila"],
        sync_datasets=True,
        extras=["viz"],
        all_extras=False,
        no_extras=None,
        fetch_results=False,
    )
    remote.run.assert_awaited_once_with("bash -l -c 'uv run --directory=proj ls'")
