import asyncio
import dataclasses
import importlib
import re
from datetime import datetime, timedelta
from pathlib import Path
from typing import Literal
from unittest import mock

import pytest

from cluv.cache import Job
from cluv.cli import status
from cluv.cli.status import ClusterStatus, _bar
from cluv.cli.sync import get_active_remotes
from cluv.utils import console

from .test_integration import REQUIRED_CLUSTERS

# `cluv.cli` re-exports the `status` function, so `cluv.cli.status` as an attribute
# would hit the function, not the module. Go through `importlib` instead.
status_module = importlib.import_module("cluv.cli.status")


@pytest.mark.slow
@pytest.mark.timeout(60)
@pytest.mark.parametrize("table", ["clusters", "jobs", "all"])
@pytest.mark.parametrize("all_jobs", [True, False])
async def test_cluv_status(table: Literal["clusters", "jobs", "all"], all_jobs: bool):

    remotes = await get_active_remotes()
    clusters = [remote.hostname for remote in remotes]
    if not all(required_cluster in clusters for required_cluster in REQUIRED_CLUSTERS):
        pytest.fail("Don't have an active connection to all the required clusters!")

    with console.capture() as cap:
        await status(table=table, all_jobs=all_jobs)
    output = cap.get()
    print(output)
    if table in ("all", "clusters"):
        for cluster in clusters:
            assert f"● {cluster}" in output
    if table in ("all", "jobs"):
        last_line = output.strip().splitlines()[-2]  # [-1] is ╰────────────────╯
        if not all_jobs:
            # Showing 10 / 98 cluv jobs.
            assert re.search(r"Showing \d+ / \d+ cluv jobs", last_line)
            assert "Use --all-jobs to show all jobs." in last_line
        if all_jobs:
            # TODO: do we still want to print "Showing 98/98 jobs"? Why? If we don't, then fix this.
            assert re.search(r"Showing \d+ / \d+ cluv jobs", last_line)
            assert "Use --all-jobs to show all jobs." not in last_line

        # TODO: add a better check for the "jobs" portion of the output (varies based on whether the current
        # user ran jobs, and whether the output fits within the console width. It's a bit hard to check.
        # columns = [
        #     "Cluster",
        #     "Job ID",
        #     "Git commit",
        #     "Submitted at",
        #     "Job status",
        #     "Waiting time",
        #     "Elapsed time",
        # ]
        # # Trying to check if there is a single line that has all the column names, but it actually
        # # overflows to two lines sometimes.
        # assert re.search(r"\b" + r"\b.*\b".join(columns) + r"\b", output)

        # There should be "Cluster", some whitespace, and then "Job ID" in one of the lines.
        # This is somewhat reliable, those columns don't seem to wrap around.
        assert re.search(r"Cluster\s+Job ID", output)


def test_bar_shows_used_and_total_size():
    """Storage bars show the used/total size, not just a percentage."""
    text = _bar(148, 500).plain
    # The percentage comes first, then the used/total size.
    assert text == "▰▰▱▱▱▱▱▱▱▱   30% 148/500 GiB"


def test_bar_without_quota_shows_no_size():
    """When the quota is unknown (0), don't print a misleading 0/0 GiB."""
    text = _bar(0, 0).plain
    assert "GiB" not in text


async def _never_returns(*args, **kwargs):
    """Stand-in for a command on a cluster that is in maintenance: it never answers."""
    await asyncio.Event().wait()


@pytest.mark.timeout(30)
async def test_get_cluster_status_times_out_on_unresponsive_cluster(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A cluster that never answers is reported offline with a warning, not awaited forever (#297)."""
    remote = mock.Mock()
    remote.get_output = _never_returns
    monkeypatch.setattr(
        status_module, "get_remote_without_2fa_prompt", mock.AsyncMock(return_value=remote)
    )
    monkeypatch.setattr(status_module, "CLUSTER_TIMEOUT_SECONDS", 0.1)

    # Set the level on the `cluv` logger itself: a test that ran `main()` with `--quiet` in
    # the same worker leaves it at CRITICAL, which would drop the warning before caplog sees it.
    with caplog.at_level("WARNING", logger="cluv"):
        # The outer `wait_for` only keeps this test from hanging when the timeout is missing.
        result = await asyncio.wait_for(
            status_module.get_cluster_status("rorqual", disabled_clusters={}), timeout=5
        )

    assert result == status_module.get_default_cluster_status("rorqual", timed_out=True)
    assert any("No answer from rorqual after" in message for message in caplog.messages)


@pytest.mark.timeout(30)
async def test_fetch_live_job_info_times_out_on_unresponsive_cluster(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Jobs on a cluster that never answers are skipped with a warning (#297)."""
    monkeypatch.setattr(
        status_module, "get_remote_without_2fa_prompt", mock.AsyncMock(return_value=mock.Mock())
    )
    monkeypatch.setattr(status_module, "run_sacct", _never_returns)
    monkeypatch.setattr(status_module, "CLUSTER_TIMEOUT_SECONDS", 0.1)

    # Set the level on the `cluv` logger itself: a test that ran `main()` with `--quiet` in
    # the same worker leaves it at CRITICAL, which would drop the warning before caplog sees it.
    with caplog.at_level("WARNING", logger="cluv"):
        result = await asyncio.wait_for(
            status_module.fetch_live_job_info("rorqual", [123], disabled_clusters={}), timeout=5
        )

    assert result == {}
    assert any("No answer from rorqual after" in message for message in caplog.messages)


@pytest.mark.timeout(30)
async def test_one_unresponsive_cluster_does_not_hold_back_the_others(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The clusters that do answer are still reported when another one hangs (#297)."""
    hanging = mock.Mock()
    hanging.get_output = _never_returns
    answering = mock.Mock()
    answering.get_output = mock.AsyncMock(return_value=status_module._SEP.join([""] * 5))
    remotes = {"rorqual": hanging, "narval": answering}

    async def fake_get_remote(cluster: str):
        return remotes[cluster]

    monkeypatch.setattr(status_module, "get_remote_without_2fa_prompt", fake_get_remote)
    monkeypatch.setattr(status_module, "CLUSTER_TIMEOUT_SECONDS", 0.1)

    rorqual, narval = await asyncio.wait_for(
        asyncio.gather(
            status_module.get_cluster_status("rorqual", disabled_clusters={}),
            status_module.get_cluster_status("narval", disabled_clusters={}),
        ),
        timeout=5,
    )

    assert not rorqual.online
    assert narval.online


def _fake_cluster_statuses(monkeypatch: pytest.MonkeyPatch, timed_out: set[str]) -> None:
    """Make `status()` see rorqual and narval, where the clusters in `timed_out` never answered."""
    monkeypatch.setattr(
        status_module, "get_cluv_config", lambda: mock.Mock(clusters_names=["rorqual", "narval"])
    )
    monkeypatch.setattr(status_module, "get_disabled_clusters", lambda: {})

    async def fake_get_cluster_status(cluster: str, disabled_clusters: dict) -> ClusterStatus:
        if cluster in timed_out:
            return status_module.get_default_cluster_status(cluster, timed_out=True)
        return dataclasses.replace(status_module.get_default_cluster_status(cluster), online=True)

    monkeypatch.setattr(status_module, "get_cluster_status", fake_get_cluster_status)


def _job(cluster: str, job_id: int) -> Job:
    return Job(
        cluster=cluster,
        remote=None,
        job_script=Path("scripts/job.sh"),
        sbatch_args={},
        program_args=["python", "main.py"],
        sbatch_command="bash --login -c '...'",
        n_chunks=None,
        git_commit="deadbeef",
        job_id=job_id,
        submitted_at=datetime(2026, 7, 1, 12, 0, 0),
    )


async def test_status_waits_only_once_for_a_cluster_that_timed_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The jobs of a cluster whose status query timed out are not queried again (#297)."""
    _fake_cluster_statuses(monkeypatch, timed_out={"rorqual"})
    monkeypatch.setattr(
        status_module, "load_jobs", lambda: [_job("rorqual", 1), _job("narval", 2)]
    )
    fetch_live_job_info = mock.AsyncMock(return_value={})
    monkeypatch.setattr(status_module, "fetch_live_job_info", fetch_live_job_info)

    with console.capture():
        await status(table="all", all_jobs=False)

    fetch_live_job_info.assert_awaited_once_with("narval", [2], {})


@pytest.mark.timeout(30)
async def test_status_shows_a_cluster_as_soon_as_it_answers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The tables show a cluster that answered, and its jobs, while another cluster is still
    waited for (#297)."""
    _fake_cluster_statuses(monkeypatch, timed_out=set())
    monkeypatch.setattr(
        status_module, "load_jobs", lambda: [_job("rorqual", 1), _job("narval", 2)]
    )
    rorqual_answers = asyncio.Event()

    async def get_cluster_status(cluster: str, disabled_clusters: dict) -> ClusterStatus:
        if cluster == "rorqual":
            await rorqual_answers.wait()
        return dataclasses.replace(status_module.get_default_cluster_status(cluster), online=True)

    async def fetch_live_job_info(cluster: str, job_ids: list[int], disabled_clusters: dict):
        return {job_id: status_module.LiveJobInfo(cluster, state="RUNNING") for job_id in job_ids}

    monkeypatch.setattr(status_module, "get_cluster_status", get_cluster_status)
    monkeypatch.setattr(status_module, "fetch_live_job_info", fetch_live_job_info)
    # Keep the function that the live display calls to draw the tables.
    live = mock.MagicMock()
    monkeypatch.setattr(status_module, "Live", live)

    def draw_tables() -> str:
        with console.capture() as cap:
            console.print(live.call_args.kwargs["get_renderable"]())
        return cap.get()

    # The jobs table starts each row with the cluster and the job id.
    narval_job, rorqual_job = (
        re.compile(r"narval\s+2\s.*RUNNING"),
        re.compile(r"rorqual\s+1\s.*RUNNING"),
    )
    task = asyncio.create_task(status(table="all", all_jobs=False))
    while not (live.called and narval_job.search(draw_tables())):
        await asyncio.sleep(0.01)
    tables = draw_tables()

    assert "● narval" in tables
    # rorqual and its job are still waited for.
    assert "● rorqual" not in tables and "⚠ rorqual" not in tables
    assert not rorqual_job.search(tables)

    rorqual_answers.set()
    await asyncio.wait_for(task, timeout=5)
    tables = draw_tables()
    assert "● rorqual" in tables and rorqual_job.search(tables)


async def test_status_shows_no_answer_and_how_to_reset_the_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A cluster that timed out is shown as `No answer`, not as disconnected, and the tip
    says how to skip it or reset its connection instead of `cluv login` (#297, #266)."""
    _fake_cluster_statuses(monkeypatch, timed_out={"rorqual"})
    monkeypatch.setattr(
        status_module,
        "get_multiplexing_options_to_use",
        lambda cluster: ("-oControlPath=~/.cache/ssh/%r@%h:%p",),
    )

    with console.capture() as cap:
        await status(table="clusters", all_jobs=False)
    raw = cap.get()
    # The console wraps long lines, so compare the tip with the whitespace collapsed.
    output = " ".join(raw.split())

    # In the table, `No answer` sits under the cluster name, like `Disabled`.
    assert re.search(r"│ ⚠ rorqual\s*│.*\n│ No answer\s*│", raw)
    assert "No answer from rorqual after 60 s." in output
    assert "https://status.alliancecan.ca/" in output
    assert "cluv disable rorqual 1d" in output
    assert "ssh '-oControlPath=~/.cache/ssh/%r@%h:%p' -O exit rorqual" in output
    assert "then cluv login rorqual" in output
    assert "No active connections to any clusters found" not in output


async def test_status_still_suggests_cluv_login_when_every_cluster_is_disconnected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With no timeout, a fully disconnected setup keeps the `cluv login` tip."""
    monkeypatch.setattr(
        status_module, "get_cluv_config", lambda: mock.Mock(clusters_names=["rorqual"])
    )
    monkeypatch.setattr(status_module, "get_disabled_clusters", lambda: {})
    monkeypatch.setattr(
        status_module,
        "get_cluster_status",
        mock.AsyncMock(return_value=status_module.get_default_cluster_status("rorqual")),
    )

    with console.capture() as cap:
        await status(table="clusters", all_jobs=False)
    output = " ".join(cap.get().split())

    assert "No active connections to any clusters found" in output
    assert "No answer" not in output


def test_rows_do_not_move_when_another_cluster_answers(monkeypatch: pytest.MonkeyPatch) -> None:
    """The rows of a cluster that answered keep their layout when a cluster with longer
    content (GPU names, job status) answers after it (#297)."""
    # At 80 columns, the jobs table is too narrow for its columns to move, even without
    # ratios: a fixed width keeps the test meaningful whatever the terminal.
    monkeypatch.setattr(console, "width", 120)
    mila, narval = (
        dataclasses.replace(
            status_module.get_default_cluster_status(name), online=True, gpu_stats={gpu: (1, 8)}
        )
        for name, gpu in [("mila", "A100"), ("narval", "a100_3g.20gb")]
    )
    jobs = [_job("mila", 1), _job("narval", 2)]
    mila_info = {1: status_module.LiveJobInfo("mila", "RUNNING")}
    narval_info = {2: status_module.LiveJobInfo("narval", "OUT_OF_MEMORY", timedelta(hours=26))}

    def mila_lines(narval_answered: bool) -> list[str]:
        with console.capture() as cap:
            console.print(
                status_module._build_cluster_table(
                    {"mila": mila, "narval": narval if narval_answered else None}, {}
                ),
                status_module._build_cluv_jobs_table(
                    jobs,
                    {},
                    mila_info | narval_info if narval_answered else mila_info,
                    waiting_clusters=() if narval_answered else ["narval"],
                ),
            )
        return [line for line in cap.get().splitlines() if "mila" in line]

    assert mila_lines(narval_answered=False) == mila_lines(narval_answered=True)


def test_gpu_bars_line_up_across_clusters(monkeypatch: pytest.MonkeyPatch) -> None:
    """The free-GPU bars of all clusters start at the same column, and a GPU name too long for
    its column continues on the next line instead of being cut."""
    monkeypatch.setattr(console, "width", 120)
    mila = dataclasses.replace(
        status_module.get_default_cluster_status("mila"), online=True, gpu_stats={"A100": (1, 8)}
    )
    rorqual = dataclasses.replace(
        status_module.get_default_cluster_status("rorqual"),
        online=True,
        gpu_stats={"h100": (1, 8), "nvidia_h100_80gb_hbm3_1g.10gb": (1, 8)},
    )
    with console.capture() as cap:
        console.print(status_module._build_cluster_table({"mila": mila, "rorqual": rorqual}, {}))
    output = cap.get()

    # The "Available GPUs" cell of each line of the table, between its 2nd and 3rd borders.
    gpu_cells = [line.split("│")[2].strip() for line in output.splitlines() if "│" in line]
    assert [cell for cell in gpu_cells if cell] == [
        "Available GPUs (by type)",
        "A100                   ▰▱▱▱▱▱▱▱▱▱    1/8",
        "h100                   ▰▱▱▱▱▱▱▱▱▱    1/8",
        "nvidia_h100_80gb_hbm3_ ▰▱▱▱▱▱▱▱▱▱    1/8",
        "1g.10gb",
    ]
