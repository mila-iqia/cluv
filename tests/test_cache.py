"""Tests for the local project-state cache."""

import errno
import fcntl
import json
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

import cluv.cache
from cluv.cache import (
    CacheContent,
    Job,
    ProjectStateOnCluster,
    load_jobs,
    read_cache,
    save_job,
    update_cache,
    write_cache,
)


@pytest.fixture
def fake_cache_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    cache_dir = tmp_path / "cache"
    cache_dir.mkdir(parents=True)
    monkeypatch.setattr(cluv.cache, cluv.cache._get_cache_dir.__name__, lambda: cache_dir)
    return cache_dir


def test_last_fetch_watermark_roundtrip(fake_cache_dir: Path):
    watermark = datetime(2026, 7, 1, 12, 0, 0, tzinfo=timezone.utc)
    cache = CacheContent(
        project_states={"mila": ProjectStateOnCluster(last_fetch_watermark=watermark)}
    )
    write_cache(cache)

    reloaded = read_cache()

    assert reloaded.project_states["mila"].last_fetch_watermark == watermark


def test_last_fetch_watermark_defaults_to_none():
    assert ProjectStateOnCluster().last_fetch_watermark is None


WRITE_CACHE_REPEATEDLY = """
import sys
from pathlib import Path

import cluv.cache

cache_dir, n_writes = Path(sys.argv[1]), int(sys.argv[2])
cluv.cache._get_cache_dir = lambda: cache_dir
cache = cluv.cache.CacheContent(
    project_states={
        f"cluster-{i}": cluv.cache.ProjectStateOnCluster(uv_version="0.9.0") for i in range(20)
    }
)
for _ in range(n_writes):
    cluv.cache.write_cache(cache)
"""


def test_read_cache_while_another_process_writes_it(fake_cache_dir: Path):
    """Reading the cache while another cluv process writes it always gets a complete cache.

    `write_cache` used to empty the cache file before writing the new content into it, so a
    `read_cache` at that moment failed with a `ValidationError` (#283).
    """
    write_cache(CacheContent())
    writer = subprocess.Popen(
        [sys.executable, "-c", WRITE_CACHE_REPEATEDLY, str(fake_cache_dir), "500"]
    )
    try:
        while writer.poll() is None:
            read_cache()
    finally:
        writer.kill()
        writer.wait()
    assert writer.returncode == 0


UPDATE_CACHE_REPEATEDLY = """
import sys
from pathlib import Path

import cluv.cache

cache_dir, name, n_updates = Path(sys.argv[1]), sys.argv[2], int(sys.argv[3])
cluv.cache._get_cache_dir = lambda: cache_dir
for i in range(1, n_updates + 1):
    with cluv.cache.update_cache() as cache:
        cache.project_states[name] = cluv.cache.ProjectStateOnCluster(uv_version=str(i))
"""


def test_processes_that_update_the_cache_at_the_same_time_keep_all_changes(
    fake_cache_dir: Path,
):
    """cluv processes that change the cache at the same time don't erase each other's changes.

    Each process reads the cache, changes it, then writes it. Without the cache lock, when
    process B wrote between the read and the write of process A, the write of process A erased
    the change of process B (#283).
    """
    names = [f"process-{i}" for i in range(4)]
    processes = [
        subprocess.Popen(
            [sys.executable, "-c", UPDATE_CACHE_REPEATEDLY, str(fake_cache_dir), name, "100"]
        )
        for name in names
    ]
    assert [process.wait() for process in processes] == [0] * len(names)
    assert read_cache().project_states == {
        name: ProjectStateOnCluster(uv_version="100") for name in names
    }


def test_update_cache_without_flock(fake_cache_dir: Path, monkeypatch: pytest.MonkeyPatch):
    """Some network filesystems refuse `flock`: cluv then changes the cache without the lock."""

    def refuse_flock(file, operation):
        raise OSError(errno.ENOSYS, "Function not implemented")

    monkeypatch.setattr(fcntl, fcntl.flock.__name__, refuse_flock)

    with update_cache() as cache:
        cache.project_states["mila"] = ProjectStateOnCluster(uv_version="0.9.0")

    assert read_cache().project_states == {"mila": ProjectStateOnCluster(uv_version="0.9.0")}


def _make_job(job_id: int) -> Job:
    return Job(
        cluster="mila",
        remote=None,
        job_script=Path("scripts/job.sh"),
        sbatch_args={"time": "1:00:00"},
        program_args=["python", "main.py"],
        sbatch_command="bash --login -c '...'",
        n_chunks=None,
        git_commit="deadbeef",
        job_id=job_id,
        submitted_at=datetime(2026, 7, 1, 12, 0, 0),
    )


def test_save_job_and_load_jobs_roundtrip(fake_cache_dir: Path):
    job = _make_job(123)
    save_job(job)

    assert load_jobs() == [job]


def test_load_jobs_drops_and_warns_on_unparseable_records(
    fake_cache_dir: Path, caplog: pytest.LogCaptureFixture
):
    """A record that doesn't match the current Job schema and isn't a recognizable pre-refactor
    record either (e.g. missing fields entirely) is dropped rather than raising -- but that's
    now surfaced via a warning, instead of `cluv status jobs` silently showing nothing with no
    indication why."""
    good_job = _make_job(456)
    cache_path = cluv.cache._get_cached_jobs_path()
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    with cache_path.open("a") as f:
        f.write('{"job_id": 111, "cluster": "mila"}\n')  # missing required fields
        f.write("not even json\n")

    save_job(good_job)

    with caplog.at_level("WARNING"):
        jobs = load_jobs()

    assert jobs == [good_job]
    assert any("Dropped 2 unreadable job record" in message for message in caplog.messages)

    # The two bad lines are gone from disk -- this only needs to happen once.
    assert cache_path.read_text().splitlines() == [
        line for line in cache_path.read_text().splitlines() if "not even json" not in line
    ]
    assert len(cache_path.read_text().splitlines()) == 1


def _write_legacy_record(cache_path: Path, **overrides) -> None:
    record = {
        "job_id": 789,
        "cluster": "mila",
        "job_script": "scripts/job.sh",
        "git_commit": "cafebabe",
        "submitted_at": "2026-07-01T12:00:00",
        "sbatch_args": ["--time=1:00:00", "-N", "2", "--requeue"],
        "program_args": ["python", "main.py"],
        "n_chunks": None,
        **overrides,
    }
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    with cache_path.open("a") as f:
        f.write(json.dumps(record) + "\n")


def test_load_jobs_migrates_pre_refactor_records(
    fake_cache_dir: Path, caplog: pytest.LogCaptureFixture
):
    """A record from before Job.sbatch_args became a dict (and sbatch_command was added) is
    converted to the current schema instead of being dropped -- cluster/job_id/submitted_at/
    git_commit/program_args are all still perfectly good information."""
    cache_path = cluv.cache._get_cached_jobs_path()
    _write_legacy_record(cache_path)

    with caplog.at_level("INFO"):
        (job,) = load_jobs()

    assert job.job_id == 789
    assert job.cluster == "mila"
    assert job.job_script == Path("scripts/job.sh")
    assert job.git_commit == "cafebabe"
    assert job.submitted_at == datetime(2026, 7, 1, 12, 0, 0)
    assert job.program_args == ["python", "main.py"]
    assert job.sbatch_args == {"time": "1:00:00", "N": "2", "requeue": True}
    assert job.sbatch_command == ""  # no equivalent existed in the old schema
    assert any("Migrated 1 job record" in message for message in caplog.messages)


def test_load_jobs_rewrites_the_cache_file_after_migrating(fake_cache_dir: Path):
    """Migration only needs to happen once: after the first load_jobs(), the file on disk
    should already be in the current schema."""
    cache_path = cluv.cache._get_cached_jobs_path()
    _write_legacy_record(cache_path)

    first = load_jobs()
    on_disk = json.loads(cache_path.read_text().splitlines()[0])
    assert isinstance(on_disk["sbatch_args"], dict)
    assert "sbatch_command" in on_disk

    second = load_jobs()
    assert second == first


SAVE_JOBS = """
import sys
import time
from datetime import datetime
from pathlib import Path

import cluv.cache

cache_dir, first_job_id, n_jobs = Path(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3])
cluv.cache._get_cache_dir = lambda: cache_dir
for job_id in range(first_job_id, first_job_id + n_jobs):
    cluv.cache.save_job(
        cluv.cache.Job(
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
    time.sleep(0.001)
"""


def test_jobs_saved_while_load_jobs_rewrites_the_file_are_kept(fake_cache_dir: Path):
    """A job that a cluv process saves while `load_jobs` rewrites the job file stays in the file.

    Without the cache lock, a job added between the read and the rewrite of `load_jobs` was
    missing from the rewritten file.
    """
    jobs_path = cluv.cache._get_cached_jobs_path()
    processes = [
        subprocess.Popen(
            [sys.executable, "-c", SAVE_JOBS, str(fake_cache_dir), str(first_job_id), "100"]
        )
        for first_job_id in (0, 100, 200)
    ]
    while any(process.poll() is None for process in processes):
        # An unreadable record makes `load_jobs` rewrite the file.
        with jobs_path.open("a") as f:
            f.write("not even json\n")
        load_jobs()
    assert [process.returncode for process in processes] == [0, 0, 0]
    assert sorted(job.job_id for job in load_jobs()) == list(range(300))
