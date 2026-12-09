import asyncio
import datetime
import importlib
import shlex
import shutil
import subprocess
import textwrap
import unittest
import unittest.mock
from pathlib import Path, PurePosixPath
from unittest import mock

import pytest

import cluv.__main__ as cluv_main
import cluv.cache
import cluv.cli.init
import cluv.cli.submit
import cluv.cli.submit_utils
import cluv.cli.submit_utils.vram
import cluv.remote
import cluv.slurm
import cluv.utils
from cluv.cli.init_utils import cluster_checks
from cluv.cli.submit import (
    SubmissionProgress,
    add_cluv_sbatch_args,
    build_submit_command,
    ensure_clean_git_state,
    get_cluster_job_script_path,
    get_job_env_vars,
    get_local_job_script,
    get_sbatch_command,
    get_submissions,
    logging_commands_to,
    merge_sbatch_args,
    submit,
    sync_and_submit_jobs_to_cluster,
    wait_for_first_running_job,
    wait_for_jobs_to_cancel,
)
from cluv.cli.submit_utils.chunking import CHUNK_SIZE, apply_chunking
from cluv.config import (
    CluvConfig,
    PartialClusterConfig,
    get_cluv_config,
    load_cluv_config,
)
from cluv.remote import Remote
from cluv.sbatch_args import SbatchArgs
from cluv.utils import console, current_cluster

# `cluv/cli/__init__.py` does `from .sync import sync`, which overwrites the `sync` attribute of
# the `cluv.cli` package with that function -- so plain attribute access (`cluv.cli.sync.foo`)
# would hit the function, not the module. Go through `importlib` instead, like
# `tests/test_sync_shared_filesystem.py` does.
sync_module = importlib.import_module("cluv.cli.sync")


def build_sbatch_command(
    cluster: str,
    job_script: Path,
    sbatch_args: SbatchArgs,
    program_args: list[str],
    git_commit: str = "abecdef",
) -> str:
    """Build the sbatch command for `cluster` the same way `get_submissions` does.

    `get_sbatch_command` only assembles the final string now; the cluv-specific parts of it (the
    `--output`/`--job-name`/`--export` flags, the job's env vars, the job script's path *on the
    cluster*) are each computed by their own function beforehand. Tests that care about the whole
    command go through this instead of repeating those four calls.
    """
    cluster_config = get_cluv_config().get_cluster_config(cluster)
    return get_sbatch_command(
        job_script=get_cluster_job_script_path(job_script, cluster, cluster_config),
        sbatch_args=add_cluv_sbatch_args(
            sbatch_args, job_script=job_script, cluster=cluster, cluster_config=cluster_config
        ),
        program_args=program_args,
        env_vars=get_job_env_vars(cluster, git_commit, cluster_config),
    )


@pytest.fixture(autouse=True)
def clear_get_cluv_config_cache():
    # To avoid that a test reads the cached config of an other, we need to clear the cache between each test.
    get_cluv_config.cache_clear()


@pytest.fixture
def fake_home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    fake_home = tmp_path / "fake_home"
    fake_home.mkdir()
    monkeypatch.setattr(Path, "home", lambda: fake_home)
    return fake_home


@pytest.fixture
def project_dir(fake_home: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    project_dir = fake_home / "my_project"
    project_dir.mkdir()
    monkeypatch.chdir(project_dir)  # Set current working dir
    return project_dir


@pytest.fixture
def cluv_project_dir(project_dir: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.chdir(project_dir)  # Set current working dir
    # Pretend that no cluster is connected, so that `cluv init` doesn't run checks on the clusters.
    monkeypatch.setattr(
        cluster_checks, "control_socket_is_running", mock.AsyncMock(return_value=False)
    )

    cluv.cli.init()
    return project_dir


class TestMergeSbatchArgs:
    def test_cli_overrides_config_on_same_key(self) -> None:
        merged = merge_sbatch_args(
            {"time": "1:00:00", "mem": "16G"}, ["--time=2:00:00", "--exclusive", "-N", "2"]
        )
        assert merged == {"time": "2:00:00", "mem": "16G", "exclusive": True, "nodes": "2"}

    def test_no_cli_args_is_a_passthrough(self) -> None:
        assert merge_sbatch_args({"time": "1:00:00"}, []) == {"time": "1:00:00"}

    def test_short_time_alias_normalized_to_long_form(self) -> None:
        """`-t` is `--time`'s short-flag spelling; both must resolve to one `time` key,
        picking whichever was written last, instead of leaving two separate keys behind."""
        assert merge_sbatch_args({}, ["--time=01:00:00", "-t", "10:00:00"]) == {"time": "10:00:00"}
        assert merge_sbatch_args({}, ["-t", "10:00:00", "--time=01:00:00"]) == {"time": "01:00:00"}
        assert merge_sbatch_args({"t": "1:00:00"}, []) == {"time": "1:00:00"}


def test_bug_with_t_flag_and_time_in_config():
    """Passing -t=00:00:30 while there is a `time: "3:00:00` in the config produces a sbatch command that looks like
    sbatch --time=3:00:00 --t=00:00:30, and this --t is incorrect!.
    """
    assert merge_sbatch_args({"time": "3:00:00"}, ["-t=00:00:30"]) == {"time": "00:00:30"}


@pytest.mark.parametrize("chunking", [None, 5])
async def test_order_of_flags_in_sbatch_args_from_cli_is_preserved(
    chunking: int | None, monkeypatch: pytest.MonkeyPatch
):
    """Test that if we pass some unknown args as sbatch args, their order is preserved in the final sbatch command.

    This shields us from having to support every single sbatch flag in the code.
    """
    time_hours = 12
    sbatch_args_in_config: SbatchArgs = {
        "time": "3:00:00",
        "cpus-per-task": 4,
        "f": "config",
    }
    sbatch_args_from_cli = [
        f"-t={time_hours:02d}:00:00",
        "--exclusive",
        "-N",
        "2",
        "--foo=first-in-cli",
        "-f",
        "second-in-cli",
    ]
    expected_sbatch_args_in_command = [
        *([f'"--time={time_hours:02d}:00:00"'] if not chunking else []),
        '"--cpus-per-task=4"',
        # "-f=config", # removed, since it is in the sbatch args from the CLI.
        # "-t=00:00:30",
        '"--nodes=2"',
        '"--exclusive"',
        '"--foo=first-in-cli"',  # secretly --foo and -f are the same argument to sbatch (dest=`foo`)
        '"-f" "second-in-cli"',  # the ordering is preserved.
        *(
            [f'"--time={chunking:02d}:00:00"', f'"--array=0-{time_hours // chunking}%1"']
            if chunking
            else []
        ),
    ]
    cluster = "bar"
    monkeypatch.setattr(
        cluv.cli.submit,
        get_cluv_config.__name__,
        unittest.mock.Mock(
            get_cluv_config,
            return_value=CluvConfig(
                results_path="foo",
                clusters={cluster: PartialClusterConfig(sbatch_args=sbatch_args_in_config)},
            ),
        ),
    )
    submissions = await get_submissions(
        cluster=cluster,
        remote=unittest.mock.AsyncMock(Remote, hostname=cluster),
        chunking=chunking,
        sbatch_args=sbatch_args_from_cli,
        job_script=Path("scripts/job.sh"),
        program_args=["python", "main.py", "--help"],
        git_commit="foo",
    )
    for submission in submissions:
        # Assert that the order of the flags is preserved in the final sbatch command.
        # joined_cli_flags = " ".join(expected_sbatch_args_in_command)
        # assert joined_cli_flags in submission.sbatch_command
        print(f"Submission command: {submission.sbatch_command}")
        for i, expected_part in enumerate(expected_sbatch_args_in_command[:-1]):
            next_expected_part = expected_sbatch_args_in_command[i + 1]
            print(expected_part, next_expected_part)
            assert submission.sbatch_command.index(
                expected_part
            ) < submission.sbatch_command.index(next_expected_part), (
                expected_part,
                next_expected_part,
            )


class TestGetSbatchCommand:
    def test_generate_command_for_selected_cluster_with_correct_args_and_vars(
        self, project_dir: Path, fake_home: Path
    ) -> None:
        p = project_dir / "pyproject.toml"
        results_path = "results"
        p.write_text(
            textwrap.dedent(
                f"""\
            [tool.cluv]
            results_path = "{results_path}"
            [tool.cluv.env]
            MY_VAR="1"
            [tool.cluv.clusters.mila.env]
            SPECIAL_MILA_VAR="xyz"
            [tool.cluv.clusters.vulcan.env]
            SPECIAL_VULCAN_VAR="kij"
            """
            )
        )
        sbatch_script = project_dir / "my_script.sh"
        sbatch_script.touch(0o755)
        cluster = "mila"
        sbatch_args: SbatchArgs = {"account": "my_account", "mem": "8G"}
        sbatch_command = build_sbatch_command(
            cluster=cluster,
            job_script=sbatch_script,
            sbatch_args=sbatch_args,
            program_args=["program_arg_1", "program_arg_2"],
        )
        job_script_relative_path = sbatch_script.relative_to(fake_home)

        assert sbatch_command == (
            "bash --login -c 'export MY_VAR=1 SPECIAL_MILA_VAR=xyz "
            # Ugly, quite hard-coded.
            f"GIT_COMMIT=abecdef CLUV_CLUSTER={cluster}; "
            'sbatch --parsable "--account=my_account" "--mem=8G" "--job-name=cluv-my_script" '
            f'"--output={results_path}/{cluster}_%j/slurm-%j.out" "--chdir=$HOME/my_project" '
            '"--export=ALL" '
            f"$HOME/{job_script_relative_path} program_arg_1 program_arg_2'"
        )

    def test_env_vars_in_results_path_are_left_for_the_login_shell_to_expand(
        self, project_dir: Path
    ) -> None:
        """A `results_path` holding env vars reaches the cluster's login shell unexpanded.

        `--output` is interpolated into the `bash --login -c '...'` command in double quotes only,
        so it is that login shell which expands `$SCRATCH` - the only shell that has it on
        Killarney and Vulcan. Were the value `shlex.quote`d, the quotes would close the surrounding
        single-quoted string and the *non-login* ssh shell would expand it instead, to nothing,
        leaving the job writing to an unwritable `/logs/...`.
        """
        (project_dir / "pyproject.toml").write_text(
            textwrap.dedent(
                """\
            [project]
            name = "my_project"
            version = "0.1.0"
            [tool.cluv]
            results_path = "$SCRATCH/logs/my_project"
            [tool.cluv.clusters.killarney]
            """
            )
        )
        sbatch_script = project_dir / "my_script.sh"
        sbatch_script.touch(0o755)

        sbatch_command = build_sbatch_command(
            cluster="killarney",
            job_script=sbatch_script,
            sbatch_args={},
            program_args=[],
        )
        assert "--output=$SCRATCH/logs/my_project/killarney_%j/slurm-%j.out" in sbatch_command
        # The whole point: no single quotes around the value, so the single-quoted `bash --login -c`
        # string it sits in stays intact and that login shell is the one to expand `$SCRATCH`.
        assert "--output='" not in sbatch_command
        assert sbatch_command.count("'") == 2

    @pytest.mark.parametrize(
        "bad_results_path",
        ["$SCRATCH/my logs", "$SCRATCH/it's-logs", "$SCRATCH/logs;rm -rf /"],
        ids=["space", "quote", "metacharacters"],
    )
    def test_results_path_that_would_break_the_command_is_rejected(
        self, project_dir: Path, bad_results_path: str
    ) -> None:
        """Unsafe `results_path` values are refused, even though `--output` is double-quoted.

        The results path also goes *unquoted* into commands that `cluv sync` runs on the cluster
        (like the `echo` that expands `$SCRATCH` in it, then `mkdir -p` and `ln -s`), where a space
        would word-split it, and a quote or a `;` would break the command apart. Better a clear
        error up front.
        """
        (project_dir / "pyproject.toml").write_text(
            textwrap.dedent(
                f"""\
            [tool.cluv]
            results_path = "{bad_results_path}"
            [tool.cluv.clusters.mila]
            """
            )
        )
        job_script = project_dir / "job.sh"
        job_script.touch(0o755)

        # The error names the flag the bad value ends up in, rather than `results_path` itself.
        with pytest.raises(ValueError, match="output"):
            build_sbatch_command(
                cluster="mila",
                job_script=job_script,
                sbatch_args={},
                program_args=[],
            )

    def test_only_override_slurm_vars_with_selected_cluster_vars(self, project_dir: Path) -> None:
        p = project_dir / "pyproject.toml"
        results_path = "results"
        p.write_text(
            textwrap.dedent(
                f"""\
            [tool.cluv]
            results_path = "{results_path}"
            [tool.cluv.env]
            MY_VAR="1"
            [tool.cluv.clusters.mila.env]
            MY_VAR="2"
            [tool.cluv.clusters.vulcan.env]
            MY_VAR="3"
            """
            )
        )
        job_script = project_dir / "scripts" / "my_script.sh"
        job_script.parent.mkdir()
        job_script.touch(0o755)

        sbatch_command = build_sbatch_command(
            cluster="mila",
            job_script=job_script,
            sbatch_args={},
            program_args=[],
        )

        assert sbatch_command == (
            "bash --login -c 'export MY_VAR=2 GIT_COMMIT=abecdef CLUV_CLUSTER=mila; "
            'sbatch --parsable "--job-name=cluv-my_script" '
            f'"--output={results_path}/mila_%j/slurm-%j.out" "--chdir=$HOME/my_project" '
            '"--export=ALL" '
            "$HOME/my_project/scripts/my_script.sh '"
        )

    def test_config_sbatch_args_merged_with_cli_args_cli_wins(self, project_dir: Path) -> None:
        """Config-derived sbatch flags are the base; CLI flags override same-key values."""
        p = project_dir / "pyproject.toml"
        results_path = "results"
        p.write_text(
            textwrap.dedent(
                f"""\
            [tool.cluv]
            results_path = "{results_path}"
            [tool.cluv.sbatch_args]
            time = "3:00:00"
            requeue = true

            [tool.cluv.clusters.mila]
            [tool.cluv.clusters.mila.sbatch_args]
            gpus = "a100:2"
            """
            )
        )
        job_script = project_dir / "job.sh"
        job_script.touch(0o755)
        config_sbatch_args = load_cluv_config(p).get_cluster_config("mila").sbatch_args[0]

        merged = merge_sbatch_args(from_config=config_sbatch_args, from_cli=["--time=1:00:00"])
        assert merged == {"time": "1:00:00", "requeue": True, "gpus": "a100:2"}

        sbatch_command = build_sbatch_command(
            cluster="mila",
            job_script=job_script,
            sbatch_args=merged,
            program_args=[],
        )
        assert "--time=1:00:00" in sbatch_command
        assert "--requeue" in sbatch_command
        assert "--gpus=a100:2" in sbatch_command
        assert "--time=3:00:00" not in sbatch_command

    def test_cluster_sbatch_args_override_global(self, project_dir: Path) -> None:
        """Cluster-level sbatch_args override global ones; empty string removes a flag."""
        p = project_dir / "pyproject.toml"
        results_path = "results"
        p.write_text(
            textwrap.dedent(
                f"""\
            [tool.cluv]
            results_path = "{results_path}"
            [tool.cluv.sbatch_args]
            gpus = "1"
            time = "2:00:00"
            [tool.cluv.clusters.cpu_cluster]
            [tool.cluv.clusters.cpu_cluster.sbatch_args]
            gpus = ""
            """
            )
        )
        job_script = project_dir / "job.sh"
        job_script.touch(0o755)
        config_sbatch_args = load_cluv_config(p).get_cluster_config("cpu_cluster").sbatch_args[0]

        sbatch_command = build_sbatch_command(
            cluster="cpu_cluster",
            job_script=job_script,
            sbatch_args=config_sbatch_args,
            program_args=[],
        )
        # gpus removed by cluster override, time still present
        assert "--gpus" not in sbatch_command
        assert "--time=2:00:00" in sbatch_command

    def test_chunked_job_uses_array_output_pattern(self, project_dir: Path) -> None:
        """When `sbatch_args` carries an `array` key (as set by `apply_chunking`), the output
        path uses %A/%a (array job id / task id) instead of %j."""
        p = project_dir / "pyproject.toml"
        results_path = "results"
        p.write_text(
            textwrap.dedent(
                f"""\
                [tool.cluv]
                results_path = "{results_path}"
                [tool.cluv.clusters.mila]
                """
            )
        )
        job_script = project_dir / "scripts" / "my_script.sh"
        job_script.parent.mkdir()
        job_script.write_text("#SBATCH --time=20:00:00")

        n_chunks, chunked_args = apply_chunking(
            {"time": "10:00:00"},
            job_script=job_script,
            chunking=3,
            env_vars={"SBATCH_TIMELIMIT": "50:00:00"},
        )
        assert n_chunks == 4

        sbatch_command = build_sbatch_command(
            cluster="mila",
            job_script=job_script,
            sbatch_args=chunked_args,
            program_args=[],
        )

        assert f"{results_path}/mila_%A/slurm-%A_%a.out" in sbatch_command
        assert '"--time=03:00:00" "--array=0-3%1"' in sbatch_command

    def test_export_all_flag_added_so_env_vars_survive_a_wrapped_sbatch(
        self, project_dir: Path
    ) -> None:
        """`--export=ALL` keeps the submitting shell's environment from being discarded.

        Some clusters' login nodes shadow `sbatch` with a wrapper that hardcodes `--export=NONE`
        (trillium-gpu does), which drops the submitting shell's environment entirely - and with it
        GIT_COMMIT, CLUV_CLUSTER, WANDB_MODE, etc. - before the job ever starts. Since `sbatch`
        takes the last `--export` on its command line, ours wins; `ALL` then carries over the
        variables that the `KEY=VALUE` prefix set on that shell just before `sbatch`.
        """
        (project_dir / "pyproject.toml").write_text(
            textwrap.dedent(
                """\
            [tool.cluv]
            results_path = "results"
            [tool.cluv.env]
            WANDB_MODE = "offline"
            [tool.cluv.clusters.mila]
            """
            )
        )
        job_script = project_dir / "job.sh"
        job_script.touch(0o755)

        sbatch_command = build_sbatch_command(
            cluster="mila",
            job_script=job_script,
            sbatch_args={},
            program_args=[],
            git_commit="abc123",
        )
        export_flag = next(f for f in sbatch_command.split() if f.startswith('"--export='))
        assert export_flag == '"--export=ALL"'
        # `ALL` is only worth anything because the variables are on the submitting shell:
        assert (
            "export WANDB_MODE=offline GIT_COMMIT=abc123 CLUV_CLUSTER=mila; sbatch"
            in sbatch_command
        )

    @pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash to run the command")
    @pytest.mark.parametrize(
        ("sbatch_args", "expected_flag"),
        [
            ({"constraint": "ampere|lovelace|hopper"}, "--constraint=ampere|lovelace|hopper"),
            ({"constraint": "ampere&hopper"}, "--constraint=ampere&hopper"),
            ({"comment": "two words"}, "--comment=two words"),
            ({"comment": 'say "hi"'}, '--comment=say "hi"'),
            ({"account": "$MY_ACCOUNT"}, "--account=def-me"),
        ],
        ids=["or", "and", "space", "double-quote", "env-var"],
    )
    def test_sbatch_flags_reach_the_sbatch_process_intact(
        self, tmp_path: Path, sbatch_args: SbatchArgs, expected_flag: str
    ) -> None:
        """Shell metacharacters in sbatch flags reach `sbatch`, and env vars still get expanded.

        The command goes through two shells on the cluster: the login shell that runs what `ssh`
        was given, then the `bash -c` inside it. Both are run here, with a stub `sbatch` on the
        PATH that prints one argument per line. Unquoted, the `|` of
        `--constraint=ampere|lovelace|hopper` made `sbatch` the first command of a pipeline,
        without the job script (#227).
        """
        bin_dir = tmp_path / "bin"
        bin_dir.mkdir()
        stub = bin_dir / "sbatch"
        stub.write_text("#!/bin/sh\nprintf '%s\\n' \"$@\"\n")
        stub.chmod(0o755)

        command = get_sbatch_command(
            job_script=PurePosixPath("job.sh"),
            sbatch_args=sbatch_args,
            program_args=[],
            env_vars={},
        )
        # Drop `--login` so the user's profile can't touch the PATH or the variables under test.
        result = subprocess.run(
            ["bash", "-c", command.replace("bash --login -c", "bash -c", 1)],
            env={"PATH": f"{bin_dir}:/usr/bin:/bin", "MY_ACCOUNT": "def-me"},
            capture_output=True,
            text=True,
            check=True,
        )
        assert result.stdout.splitlines() == ["--parsable", expected_flag, "job.sh"]

    @pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash to run the command")
    def test_env_vars_reach_the_sbatch_process(self, tmp_path: Path) -> None:
        """The variables have to be *exported*, or `sbatch` (and so the job) never sees them.

        Runs the generated inner command locally, with a stub `sbatch` on the PATH that prints the
        variables it was given. A plain `K=V; sbatch` leaves them as unexported shell variables.
        """
        bin_dir = tmp_path / "bin"
        bin_dir.mkdir()
        stub = bin_dir / "sbatch"
        stub.write_text('#!/bin/sh\necho "GIT_COMMIT=$GIT_COMMIT MY_VAR=$MY_VAR"\n')
        stub.chmod(0o755)

        command = get_sbatch_command(
            job_script=PurePosixPath("job.sh"),
            sbatch_args={},
            program_args=[],
            env_vars={"MY_VAR": "1", "GIT_COMMIT": "abecdef"},
        )
        # Drop `--login` so the user's profile can't touch the PATH or the variables under test.
        inner_command = shlex.split(command.replace("bash --login -c", "bash -c", 1))[2]
        result = subprocess.run(
            ["bash", "-c", inner_command],
            env={"PATH": f"{bin_dir}:/usr/bin:/bin"},
            capture_output=True,
            text=True,
            check=True,
        )
        assert result.stdout.strip() == "GIT_COMMIT=abecdef MY_VAR=1"

    @pytest.mark.parametrize(
        "program_arg", ["", "two words", "it's"], ids=["empty", "space", "quote"]
    )
    def test_program_args_reach_sbatch_unchanged(self, program_arg: str) -> None:
        """Program args must reach `sbatch` exactly as written after `--`.

        The command goes through two shells on the cluster: the login shell that runs what `ssh`
        was given, then the `bash -c` inside it. `shlex.split` splits it into words the same way,
        once per shell. Quoting the inner command by hand
        (`bash -c '... {shlex.join(program_args)}'`) used to silently drop an empty argument, and
        split one containing a space, since `shlex.join`'s own quotes closed the outer ones.
        """
        program_args = ["Qwen/Qwen3.6-27B", program_arg, "impossible50"]
        command = get_sbatch_command(
            job_script=PurePosixPath("job.sh"),
            sbatch_args={},
            program_args=program_args,
            env_vars={},
        )
        login_shell_words = shlex.split(command)
        assert login_shell_words[:3] == ["bash", "--login", "-c"]
        assert shlex.split(login_shell_words[3]) == [
            "sbatch",
            "--parsable",
            "job.sh",
            *program_args,
        ]

    def test_caller_supplied_export_flag_is_replaced_by_cluvs_own(self, project_dir: Path) -> None:
        """A user-supplied `--export=...` is overwritten with cluv's `ALL`, not kept.

        cluv needs the submitting shell's environment to reach the job for `$GIT_COMMIT` and
        `$CLUV_CLUSTER` to be there, and `--export=NONE` would drop exactly that.
        """
        (project_dir / "pyproject.toml").write_text(
            textwrap.dedent(
                """\
            [tool.cluv]
            results_path = "results"
            [tool.cluv.clusters.mila]
            """
            )
        )
        job_script = project_dir / "job.sh"
        job_script.touch(0o755)

        sbatch_command = build_sbatch_command(
            cluster="mila",
            job_script=job_script,
            sbatch_args={"export": "NONE"},
            program_args=[],
        )
        assert sbatch_command.count("--export=") == 1
        assert "--export=ALL" in sbatch_command
        assert "--export=NONE" not in sbatch_command

    def test_caller_supplied_output_flag_is_replaced_by_cluvs_own(self, project_dir: Path) -> None:
        """A user-supplied `--output=...` is overwritten with cluv's, so `cluv sync` can find it.

        cluv's `--output` has to point inside `results_path` for the results of a run to be synced
        back, which is why it is the one that wins.
        """
        (project_dir / "pyproject.toml").write_text(
            textwrap.dedent(
                """\
            [tool.cluv]
            results_path = "results"
            [tool.cluv.clusters.mila]
            """
            )
        )
        job_script = project_dir / "job.sh"
        job_script.touch(0o755)

        sbatch_command = build_sbatch_command(
            cluster="mila",
            job_script=job_script,
            sbatch_args={"output": "custom/path/%j.out"},
            program_args=[],
        )
        assert sbatch_command.count("--output=") == 1
        assert "--output=results/mila_%j/slurm-%j.out" in sbatch_command


class TestJobScriptOverridesConfig:
    """An explicitly passed job script must win over the `job_script_path` from the config.

    The config setting only provides the default when `cluv submit` gets no script of its own;
    it used to override the one passed on the command line, so e.g. `cluv submit mila
    scripts/other_job.sh` would still run `scripts/job.sh`.
    """

    @staticmethod
    def _config_with_job_script_defaults(project_dir: Path) -> None:
        (project_dir / "pyproject.toml").write_text(
            textwrap.dedent(
                """\
            [tool.cluv]
            results_path = "results"
            job_script_path = "scripts/config_job.sh"
            [tool.cluv.clusters.mila]
            [tool.cluv.clusters.rorqual]
            job_script_path = "scripts/rorqual_job.sh"
            """
            )
        )

    async def test_passed_script_wins_over_global_config_default(self, project_dir: Path) -> None:
        self._config_with_job_script_defaults(project_dir)
        passed_script = project_dir / "scripts" / "passed_job.sh"
        passed_script.parent.mkdir()
        passed_script.touch(0o755)
        (project_dir / "scripts" / "config_job.sh").touch(0o755)

        submissions = await get_submissions(
            cluster="mila",
            remote=None,
            job_script=passed_script,
            sbatch_args=[],
            program_args=[],
            chunking=None,
            git_commit="abcdef",
        )
        assert len(submissions) == 1
        command = submissions[0].sbatch_command
        assert "$HOME/my_project/scripts/passed_job.sh" in command
        assert "config_job" not in command

    async def test_passed_script_wins_over_per_cluster_config_default(
        self, project_dir: Path
    ) -> None:
        self._config_with_job_script_defaults(project_dir)
        passed_script = project_dir / "scripts" / "passed_job.sh"
        passed_script.parent.mkdir()
        passed_script.touch(0o755)
        (project_dir / "scripts" / "rorqual_job.sh").touch(0o755)

        submissions = await get_submissions(
            cluster="rorqual",
            remote=None,
            job_script=passed_script,
            sbatch_args=[],
            program_args=[],
            chunking=None,
            git_commit="abcdef",
        )
        assert len(submissions) == 1
        command = submissions[0].sbatch_command
        assert "$HOME/my_project/scripts/passed_job.sh" in command
        assert "rorqual_job" not in command

    async def test_config_default_is_used_when_no_script_is_passed(
        self, project_dir: Path
    ) -> None:
        self._config_with_job_script_defaults(project_dir)
        (project_dir / "scripts").mkdir()
        (project_dir / "scripts" / "rorqual_job.sh").touch(0o755)

        submissions = await get_submissions(
            cluster="rorqual",
            remote=None,
            job_script=None,
            sbatch_args=[],
            program_args=[],
            chunking=None,
            git_commit="abcdef",
        )
        assert len(submissions) == 1
        # The configured path is used as-is on the cluster (here: relative to the project there).
        assert "scripts/rorqual_job.sh" in submissions[0].sbatch_command
        assert "my_project/scripts/rorqual_job.sh" not in submissions[0].sbatch_command


class TestGetLocalJobScript:
    @staticmethod
    def _config(project_dir: Path, job_script_path: str | None = None):
        default_line = f'job_script_path = "{job_script_path}"\n' if job_script_path else ""
        (project_dir / "pyproject.toml").write_text(
            f'[tool.cluv]\nresults_path = "results"\n{default_line}[tool.cluv.clusters.mila]\n'
        )
        return get_cluv_config().get_cluster_config("mila")

    def test_passed_script_is_returned_as_is(self, project_dir: Path) -> None:
        cluster_config = self._config(project_dir, job_script_path="scripts/config_job.sh")
        passed_script = project_dir / "scripts" / "passed_job.sh"
        passed_script.parent.mkdir()
        passed_script.touch()

        assert (
            get_local_job_script(passed_script, cluster="mila", cluster_config=cluster_config)
            == passed_script
        )

    def test_config_default_is_used_and_expanded_when_none_is_passed(
        self, project_dir: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("MY_SCRIPTS", "scripts")
        cluster_config = self._config(project_dir, job_script_path="$MY_SCRIPTS/job.sh")
        (project_dir / "scripts").mkdir()
        (project_dir / "scripts" / "job.sh").touch()

        assert get_local_job_script(None, cluster="mila", cluster_config=cluster_config) == Path(
            "scripts/job.sh"
        )

    def test_raises_when_no_script_is_passed_and_none_is_configured(
        self, project_dir: Path
    ) -> None:
        cluster_config = self._config(project_dir)
        with pytest.raises(ValueError, match="No job script specified for cluster 'mila'"):
            get_local_job_script(None, cluster="mila", cluster_config=cluster_config)

    def test_raises_when_passed_script_does_not_exist_locally(self, project_dir: Path) -> None:
        cluster_config = self._config(project_dir)
        missing_script = project_dir / "scripts" / "missing_job.sh"
        with pytest.raises(ValueError, match="does not exist on this machine"):
            get_local_job_script(missing_script, cluster="mila", cluster_config=cluster_config)

    def test_raises_when_config_default_does_not_exist_locally(self, project_dir: Path) -> None:
        cluster_config = self._config(project_dir, job_script_path="scripts/missing_job.sh")
        with pytest.raises(ValueError, match="does not exist on this machine"):
            get_local_job_script(None, cluster="mila", cluster_config=cluster_config)


class TestSubmitCliParsing:
    def test_job_script_can_be_omitted_when_using_separator(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(
            cluv_main, "submit", mock_submit := mock.AsyncMock(spec=cluv_main.submit)
        )

        cluv_main.main(["submit", "tamia", "--", "python", "main.py"])

        mock_submit.assert_called_once_with(
            **{
                "cluster": "tamia",
                "job_script": None,
                "sbatch_args": [],
                "program_args": ["python", "main.py"],
                "autocommit": False,
                "chunking": None,
                "vram": None,
                "sync_datasets": True,
                "fetch_results": True,
                "parsable": False,
            }
        )

    def test_empty_program_arg_is_kept(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """An empty argument after `--` is a real argument for the job script."""
        monkeypatch.setattr(
            cluv_main, "submit", mock_submit := mock.AsyncMock(spec=cluv_main.submit)
        )

        program_args = ["Qwen/Qwen3.6-27B", "", "impossible50"]
        cluv_main.main(["submit", "fir", "job.sh", "--", *program_args])

        assert mock_submit.call_args.kwargs["program_args"] == program_args

    def test_sbatch_args_are_not_mistaken_for_job_script(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(
            cluv_main, "submit", mock_submit := mock.AsyncMock(spec=cluv_main.submit)
        )

        cluv_main.main(["submit", "tamia", "--mem=8G", "--", "python", "main.py"])

        mock_submit.assert_called_once_with(
            **{
                "cluster": "tamia",
                "job_script": None,
                "sbatch_args": ["--mem=8G"],
                "program_args": ["python", "main.py"],
                "autocommit": False,
                "chunking": None,
                "vram": None,
                "sync_datasets": True,
                "fetch_results": True,
                "parsable": False,
            }
        )

    def test_vram_is_not_passed_along_to_sbatch(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(
            cluv_main, "submit", mock_submit := mock.AsyncMock(spec=cluv_main.submit)
        )

        cluv_main.main(["submit", "tamia", "--gpus=1", "--vram=10GB", "--", "python", "main.py"])

        mock_submit.assert_called_once_with(
            **{
                "cluster": "tamia",
                "job_script": None,
                "sbatch_args": ["--gpus=1"],
                "program_args": ["python", "main.py"],
                "autocommit": False,
                "chunking": None,
                "vram": "10GB",
                "sync_datasets": True,
                "fetch_results": True,
                "parsable": False,
            }
        )

    def test_existing_hyphen_prefixed_path_is_kept_as_job_script(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(
            cluv_main, "submit", mock_submit := mock.AsyncMock(spec=cluv_main.submit)
        )
        job_script = tmp_path / "-job.sh"
        job_script.write_text("#!/bin/bash\n")
        monkeypatch.chdir(tmp_path)

        cluv_main.main(["submit", "tamia", str(job_script)])

        mock_submit.assert_awaited_once_with(
            **{
                "cluster": "tamia",
                "job_script": job_script,
                "sbatch_args": [],
                "program_args": [],
                "autocommit": False,
                "chunking": None,
                "vram": None,
                "sync_datasets": True,
                "fetch_results": True,
                "parsable": False,
            }
        )

    def test_parsable_flag_is_forwarded_to_submit(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(
            cluv_main, "submit", mock_submit := mock.AsyncMock(spec=cluv_main.submit)
        )

        cluv_main.main(["submit", "tamia", "--parsable", "--", "python", "main.py"])

        mock_submit.assert_called_once_with(
            **{
                "cluster": "tamia",
                "job_script": None,
                "sbatch_args": [],
                "program_args": ["python", "main.py"],
                "autocommit": False,
                "chunking": None,
                "vram": None,
                "sync_datasets": True,
                "fetch_results": True,
                "parsable": True,
            }
        )

    def test_chunking_with_value_is_recovered_from_sbatch_args(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """`--chunking=N` placed before `--` can get swallowed into the REMAINDER `sbatch_args`
        along with the other sbatch flags; it should still be parsed as `chunking=N` and not be
        forwarded to `sbatch`."""
        monkeypatch.setattr(
            cluv_main, "submit", mock_submit := mock.AsyncMock(spec=cluv_main.submit)
        )

        cluv_main.main(["submit", "tamia", "--chunking=6", "--time=24:00:00", "--", "sleep", "10"])

        mock_submit.assert_called_once_with(
            **{
                "cluster": "tamia",
                "job_script": None,
                "sbatch_args": ["--time=24:00:00"],
                "program_args": ["sleep", "10"],
                "autocommit": False,
                "chunking": 6,
                "vram": None,
                "sync_datasets": True,
                "fetch_results": True,
                "parsable": False,
            }
        )

    def test_bare_chunking_recovered_from_sbatch_args_uses_default_chunk_size(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A bare `--chunking` recovered from the REMAINDER `sbatch_args` should default to
        `CHUNK_SIZE`, not `True`."""
        monkeypatch.setattr(
            cluv_main, "submit", mock_submit := mock.AsyncMock(spec=cluv_main.submit)
        )

        cluv_main.main(["submit", "tamia", "--chunking", "--time=24:00:00", "--", "sleep", "10"])

        mock_submit.assert_called_once_with(
            **{
                "cluster": "tamia",
                "job_script": None,
                "sbatch_args": ["--time=24:00:00"],
                "program_args": ["sleep", "10"],
                "autocommit": False,
                "chunking": CHUNK_SIZE,
                "vram": None,
                "sync_datasets": True,
                "fetch_results": True,
                "parsable": False,
            }
        )

    def test_no_fetch_results_is_recovered_from_sbatch_args(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """`--no-fetch-results` written after the job script must still reach `submit`.

        argparse puts everything after the job script into `sbatch_args` (a `REMAINDER`
        argument), cluv's own options included, and `main` then takes cluv's options back out of
        `sbatch_args`. Without that step, `sbatch` would receive `--no-fetch-results`, and the
        results would still be fetched.
        """
        monkeypatch.setattr(
            cluv_main, "submit", mock_submit := mock.AsyncMock(spec=cluv_main.submit)
        )

        cluv_main.main(["submit", "tamia", "job.sh", "--time=1:00:00", "--no-fetch-results"])

        assert mock_submit.call_args.kwargs["fetch_results"] is False
        assert mock_submit.call_args.kwargs["sbatch_args"] == ["--time=1:00:00"]


async def test_failed_sync_commands_are_logged(tmp_path: Path) -> None:
    log_path = tmp_path / "log.txt"
    with pytest.raises(subprocess.CalledProcessError), logging_commands_to((log_path,)):
        await cluv.remote.run(("false",))
    assert log_path.read_text().startswith("$ false\n(exited with 1)\nTraceback")


async def test_no_fetch_results_still_creates_the_results_dir(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`cluv submit` syncs the cluster before submitting. With `--no-fetch-results`
    (`fetch_results=False`), this sync must not call `fetch_results`, which rsyncs all the results
    back to this machine. The sync must still create the results dir on the cluster, and the
    `<project>/logs` link to the results dir.

    The function that decides whether to call `fetch_results` is `sync_per_cluster_part`. But this
    test doesn't call `sync_per_cluster_part` directly: it calls `wait_for_first_running_job`, so
    that the flag goes through the same functions as in a real `cluv submit`:

        wait_for_first_running_job(fetch_results=False)
        -> sync_and_submit_jobs_to_cluster(fetch_results=False)
        -> sync_per_cluster_part(sync_results=False)

    If one of these functions stops passing the flag on to the next one, the next one uses its
    default value, `True`, and the results get fetched anyway: `--no-fetch-results` stops working,
    without any error. This test then fails, whereas a test that calls `sync_per_cluster_part`
    directly would still pass.
    """
    config = CluvConfig(
        results_path="/scratch/me/results",
        clusters={"foo": PartialClusterConfig(project_dir="/home/me/proj")},
    )
    monkeypatch.setattr(sync_module, get_cluv_config.__name__, lambda: config)
    monkeypatch.setattr(cluv.cache, cluv.cache._get_cache_dir.__name__, lambda: tmp_path)
    for step in (sync_module.install_uv, sync_module.clone_project, sync_module.run_uv_sync):
        monkeypatch.setattr(sync_module, step.__name__, mock.AsyncMock())
    monkeypatch.setattr(
        sync_module, sync_module.fetch_results.__name__, mock_fetch_results := mock.AsyncMock()
    )
    monkeypatch.setattr(
        sync_module,
        sync_module.create_results_dir_with_symlink_to_scratch.__name__,
        mock_create_results_dir := mock.AsyncMock(),
    )
    remote = Remote(hostname="foo")

    await wait_for_first_running_job(
        {"foo": []},  # No job to submit: this test only checks the sync.
        cluster_to_remote={"foo": remote},
        found_running_job=asyncio.Event(),
        _skip_sync=False,
        sync_datasets=True,
        fetch_results=False,
        initial_delay=0,  # Otherwise, the test takes 10 s longer.
    )

    mock_fetch_results.assert_not_awaited()
    mock_create_results_dir.assert_awaited_once_with(
        remote,
        project_dir=PurePosixPath("/home/me/proj"),
        results_symlink="logs",
        results_path=PurePosixPath("/scratch/me/results"),
    )


class TestBuildSubmitCommand:
    def test_build_submit_command_with_program_args(self) -> None:
        assert (
            build_submit_command(
                cluster="mila",
                job_script=Path("scripts/job.sh"),
                sbatch_args=[],
                program_args=["--flag"],
            )
            == "cluv submit mila scripts/job.sh -- --flag"
        )

    def test_build_submit_command_without_job_script(self) -> None:
        assert (
            build_submit_command(
                cluster="mila",
                job_script=None,
                sbatch_args=["--mem=8G"],
                program_args=[],
            )
            == "cluv submit mila --mem=8G"
        )


class TestEnsureCleanGitState:
    def test_ensure_clean_git_state_exits_when_repo_dirty_without_autocommit(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The error lists the uncommitted changes, even when `--quiet` or `--parsable` silence
        the console. Untracked files don't block the submission, so the error doesn't list them."""
        monkeypatch.setenv("SKIP_CLEAN_GIT_CHECK", "0")  # in case it is set in the dev test env.
        monkeypatch.setattr(cluv.cli.submit.console, "quiet", True)

        def mock_subprocess_run(command: list[str], **kwargs) -> subprocess.CompletedProcess[str]:
            assert kwargs.get("capture_output") is True
            assert kwargs.get("text") is True
            if command == ["git", "status", "--porcelain"]:
                return subprocess.CompletedProcess(
                    command,
                    0,
                    stdout=" M cluv/cli/submit.py\nM  README.md\n?? notes.txt\n",
                    stderr="",
                )
            raise AssertionError(f"Unexpected subprocess.run call: {command}")

        monkeypatch.setattr(subprocess, "run", mock_subprocess_run)

        with pytest.raises(SystemExit) as exc_info:
            ensure_clean_git_state()

        # `sys.exit` prints this message on stderr.
        assert exc_info.value.code == (
            "Working directory is dirty. Jobs run the committed code, without these changes:\n"
            "   M cluv/cli/submit.py\n"
            "  M  README.md\n"
            "Please commit these changes before submitting, or use `--autocommit` "
            "(`hydra.launcher.autocommit=True` when using Hydra)."
        )

    def test_ensure_clean_git_state_prints_the_error_in_red_without_quiet(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Without `--quiet` or `--parsable`, the error goes through the console, in red."""
        messages: list[tuple[str, dict]] = []
        monkeypatch.setenv("SKIP_CLEAN_GIT_CHECK", "0")  # in case it is set in the dev test env.
        monkeypatch.setattr(cluv.cli.submit.console, "quiet", False)

        def mock_subprocess_run(command: list[str], **kwargs) -> subprocess.CompletedProcess[str]:
            if command == ["git", "status", "--porcelain"]:
                return subprocess.CompletedProcess(
                    command, 0, stdout=" M cluv/cli/submit.py\n", stderr=""
                )
            raise AssertionError(f"Unexpected subprocess.run call: {command}")

        monkeypatch.setattr(subprocess, "run", mock_subprocess_run)
        monkeypatch.setattr(
            cluv.cli.submit.console,
            "print",
            lambda message, **kwargs: messages.append((message, kwargs)),
        )

        with pytest.raises(SystemExit) as exc_info:
            ensure_clean_git_state()

        assert exc_info.value.code == 1
        assert messages == [
            (
                "Working directory is dirty. Jobs run the committed code, without these changes:\n"
                "   M cluv/cli/submit.py\n"
                "Please commit these changes before submitting, or use `--autocommit` "
                "(`hydra.launcher.autocommit=True` when using Hydra).",
                {"style": "red", "markup": False},
            )
        ]

    def test_ensure_clean_git_state_warns_about_untracked_files(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Untracked files don't block the submission, but a warning lists them, because
        untracked files don't reach the clusters."""
        messages: list[tuple[str, dict]] = []

        def mock_subprocess_run(command: list[str], **kwargs) -> subprocess.CompletedProcess[str]:
            if command == ["git", "status", "--porcelain"]:
                return subprocess.CompletedProcess(
                    command, 0, stdout="?? data/params.json\n?? logs/\n", stderr=""
                )
            raise AssertionError(f"Unexpected subprocess.run call: {command}")

        def mock_subprocess_check_output(command: list[str], **kwargs) -> str:
            if command == ["git", "rev-parse", "--abbrev-ref", "HEAD"]:
                return "main\n"
            if command == ["git", "rev-parse", "HEAD"]:
                return "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee\n"
            raise AssertionError(f"Unexpected subprocess.check_output call: {command}")

        monkeypatch.setattr(subprocess, "run", mock_subprocess_run)
        monkeypatch.setattr(subprocess, "check_output", mock_subprocess_check_output)
        monkeypatch.setattr(
            cluv.cli.submit.console,
            "print",
            lambda message, **kwargs: messages.append((message, kwargs)),
        )

        assert ensure_clean_git_state() == "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
        assert messages == [
            (
                "Warning: these untracked files are not sent to the cluster:\n"
                "  data/params.json\n"
                "  logs/\n"
                "Commit the ones that the job needs, and add the others to `.gitignore` to hide "
                "this warning.",
                {"style": "yellow", "markup": False},
            )
        ]

    def test_ensure_clean_git_state_creates_commit_when_autocommit_enabled(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        launched_job_command = "cluv submit mila scripts/job.sh -- --flag"
        expected_commit_body = f"Launched job command:\n\n{launched_job_command}"
        command_calls: list[tuple[list[str], dict]] = []

        def mock_subprocess_run(command: list[str], **kwargs) -> subprocess.CompletedProcess[str]:
            command_calls.append((command, kwargs))
            if command == ["git", "status", "--porcelain"]:
                return subprocess.CompletedProcess(
                    command, 0, stdout=" M cluv/cli/submit.py\n?? notes.txt\n", stderr=""
                )
            if command == ["git", "add", "-u"]:
                assert kwargs.get("check") is True
                assert kwargs.get("capture_output") is True
                assert kwargs.get("text") is True
                return subprocess.CompletedProcess(command, 0, stdout="", stderr="")
            if command[:2] == ["git", "commit"]:
                assert kwargs.get("check") is True
                assert kwargs.get("capture_output") is True
                assert kwargs.get("text") is True
                assert command[2:4] == ["-m", "cluv submit: auto-commit tracked changes"]
                assert command[4] == "-m"
                assert command[5] == expected_commit_body
                return subprocess.CompletedProcess(command, 0, stdout="", stderr="")
            raise AssertionError(f"Unexpected subprocess.run call: {command}")

        def mock_subprocess_check_output(command: list[str], **kwargs) -> str:
            assert kwargs.get("text") is True
            if command == ["git", "rev-parse", "--abbrev-ref", "HEAD"]:
                return "main\n"
            if command == ["git", "rev-parse", "HEAD"]:
                return "dddddddddddddddddddddddddddddddddddddddd\n"
            raise AssertionError(f"Unexpected subprocess.check_output call: {command}")

        monkeypatch.setattr(subprocess, "run", mock_subprocess_run)
        monkeypatch.setattr(subprocess, "check_output", mock_subprocess_check_output)

        assert (
            ensure_clean_git_state(
                autocommit=True,
                submit_command=launched_job_command,
            )
            == "dddddddddddddddddddddddddddddddddddddddd"
        )
        assert [call[0] for call in command_calls[:3]] == [
            ["git", "status", "--porcelain"],
            ["git", "add", "-u"],
            [
                "git",
                "commit",
                "-m",
                "cluv submit: auto-commit tracked changes",
                "-m",
                expected_commit_body,
            ],
        ]

    def test_ensure_clean_git_state_raises_when_autocommit_without_builder(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def mock_subprocess_run(command: list[str], **kwargs) -> subprocess.CompletedProcess[str]:
            assert kwargs.get("capture_output") is True
            assert kwargs.get("text") is True
            if command == ["git", "status", "--porcelain"]:
                return subprocess.CompletedProcess(
                    command, 0, stdout=" M cluv/cli/submit.py\n", stderr=""
                )
            raise AssertionError(f"Unexpected subprocess.run call: {command}")

        monkeypatch.setattr(subprocess, "run", mock_subprocess_run)

        with pytest.raises(ValueError, match="submit_command is required"):
            ensure_clean_git_state(autocommit=True)

    def test_prefers_branch_tip_in_github_actions_detached_head(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("GITHUB_ACTIONS", "true")
        monkeypatch.setenv("GITHUB_HEAD_REF", "proper_integration_tests")

        def mock_subprocess_run(command: list[str], **kwargs) -> subprocess.CompletedProcess[str]:
            assert kwargs.get("capture_output") is True
            assert kwargs.get("text") is True
            if command == ["git", "status", "--porcelain"]:
                return subprocess.CompletedProcess(command, 0, stdout="", stderr="")
            if command == ["git", "rev-parse", "--verify", "origin/proper_integration_tests"]:
                return subprocess.CompletedProcess(
                    command, 0, stdout="bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\n", stderr=""
                )
            raise AssertionError(f"Unexpected subprocess.run call: {command}")

        def mock_subprocess_check_output(command: list[str], **kwargs) -> str:
            assert kwargs.get("text") is True
            if command == ["git", "rev-parse", "--abbrev-ref", "HEAD"]:
                return "HEAD\n"
            if command == ["git", "rev-parse", "HEAD"]:
                return "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n"
            raise AssertionError(f"Unexpected subprocess.check_output call: {command}")

        monkeypatch.setattr(subprocess, "run", mock_subprocess_run)
        monkeypatch.setattr(subprocess, "check_output", mock_subprocess_check_output)

        assert ensure_clean_git_state() == "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

    def test_falls_back_to_head_if_remote_branch_ref_missing(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("GITHUB_ACTIONS", "true")
        monkeypatch.setenv("GITHUB_HEAD_REF", "missing_branch")

        def mock_subprocess_run(command: list[str], **kwargs) -> subprocess.CompletedProcess[str]:
            assert kwargs.get("capture_output") is True
            assert kwargs.get("text") is True
            if command == ["git", "status", "--porcelain"]:
                return subprocess.CompletedProcess(command, 0, stdout="", stderr="")
            if command == ["git", "rev-parse", "--verify", "origin/missing_branch"]:
                return subprocess.CompletedProcess(
                    command, 1, stdout="", stderr="unknown revision"
                )
            raise AssertionError(f"Unexpected subprocess.run call: {command}")

        def mock_subprocess_check_output(command: list[str], **kwargs) -> str:
            assert kwargs.get("text") is True
            if command == ["git", "rev-parse", "--abbrev-ref", "HEAD"]:
                return "HEAD\n"
            if command == ["git", "rev-parse", "HEAD"]:
                return "cccccccccccccccccccccccccccccccccccccccc\n"
            raise AssertionError(f"Unexpected subprocess.check_output call: {command}")

        monkeypatch.setattr(subprocess, "run", mock_subprocess_run)
        monkeypatch.setattr(subprocess, "check_output", mock_subprocess_check_output)

        assert ensure_clean_git_state() == "cccccccccccccccccccccccccccccccccccccccc"


@pytest.fixture(params=["mila", "tamia", "rorqual"])
def mock_current_cluster(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch):
    cluster = getattr(request, "param", "mila")
    mock = unittest.mock.Mock(spec=current_cluster, return_value=cluster)
    monkeypatch.setattr(cluv.utils, current_cluster.__name__, mock)
    # `get_cluster_to_remote()` (which resolves `current_cluster()`) lives in `cluv.cli.sync`.
    monkeypatch.setattr(sync_module, current_cluster.__name__, mock)
    yield cluster
    mock.assert_called()


@pytest.fixture
def no_active_remotes(monkeypatch: pytest.MonkeyPatch):
    """Sidesteps real SSH control-socket checks: pretend no cluster has an active connection."""
    monkeypatch.setattr(
        sync_module,
        sync_module.get_active_remotes.__name__,
        unittest.mock.AsyncMock(return_value=[]),
    )


async def test_can_submit_on_current_cluster(
    monkeypatch: pytest.MonkeyPatch,
    mock_current_cluster: str,
    cluv_project_dir: Path,
    no_active_remotes,
) -> None:
    dummy_commit = "dummy_git_commit"
    monkeypatch.setattr(
        cluv.cli.submit,
        ensure_clean_git_state.__name__,
        mock_ensure_clean_git_state := unittest.mock.Mock(
            wraps=ensure_clean_git_state, side_effect=lambda *args, **kwargs: dummy_commit
        ),
    )
    here = mock_current_cluster
    monkeypatch.setenv("CC_CLUSTER", here)

    jobid = 123

    sbatch_args = ["--account=my_account", "--mem=8G"]
    program_args = ["program_arg_1", "program_arg_2"]

    async def fake_run(
        program_and_args: tuple[str, ...],
        input: str | None = None,
        warn: bool = False,
        hide: cluv.remote.Hide = False,
        **other_kwargs,
    ) -> subprocess.CompletedProcess[str]:
        full_command = shlex.join(program_and_args)
        assert (
            "ssh" not in full_command
        )  # Should not SSH since we're submitting to the current cluster.
        if "sbatch --parsable" in full_command:
            assert " ".join(program_args) in full_command
            assert all(sbatch_arg in full_command for sbatch_arg in sbatch_args)
            for i, arg in enumerate(sbatch_args[:-1]):
                next_arg = sbatch_args[i + 1]
                assert full_command.index(arg) < full_command.index(next_arg)

            return subprocess.CompletedProcess(
                program_and_args, returncode=0, stdout=f"{jobid}", stderr=""
            )
        if f"sacct -j {jobid}" in full_command:
            return subprocess.CompletedProcess(
                program_and_args, returncode=0, stdout=f"{jobid}|RUNNING", stderr=""
            )
        raise AssertionError(f"Unexpected command: {full_command}")

    run_name = cluv.remote.run.__name__
    for module in (cluv.remote, cluv.slurm, cluv.cli.submit):
        monkeypatch.setattr(module, run_name, mock := unittest.mock.Mock(wraps=fake_run))

    job_script = cluv_project_dir / "my_script.sh"
    job_script.parent.mkdir(exist_ok=True)
    job_script.write_text("#!/bin/bash\necho Hello World\n")
    job_script.touch(0o755)

    returned_job = await submit(
        cluster=here,
        job_script=job_script,
        sbatch_args=sbatch_args,
        program_args=program_args,
        chunking=None,
        _skip_sync=True,
    )

    assert returned_job
    assert returned_job.job_id == jobid
    mock_ensure_clean_git_state.assert_called_once()
    mock.assert_called()


async def test_parsable_prints_only_the_job_id_on_stdout(
    monkeypatch: pytest.MonkeyPatch,
    mock_current_cluster: str,
    cluv_project_dir: Path,
    no_active_remotes,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """With `--parsable`, stdout must carry nothing but the job id: logs, the live jobs table
    and command outputs are all silenced (like `--quiet`)."""
    monkeypatch.setattr(
        cluv.cli.submit,
        ensure_clean_git_state.__name__,
        lambda *args, **kwargs: "dummy_git_commit",
    )
    here = mock_current_cluster
    monkeypatch.setenv("CC_CLUSTER", here)

    jobid = 123

    async def fake_run(
        program_and_args: tuple[str, ...], **kwargs
    ) -> subprocess.CompletedProcess[str]:
        full_command = shlex.join(program_and_args)
        if "sbatch --parsable" in full_command:
            return subprocess.CompletedProcess(
                program_and_args, returncode=0, stdout=f"{jobid}", stderr=""
            )
        if f"sacct -j {jobid}" in full_command:
            return subprocess.CompletedProcess(
                program_and_args, returncode=0, stdout=f"{jobid}|RUNNING", stderr=""
            )
        raise AssertionError(f"Unexpected command: {full_command}")

    run_name = cluv.remote.run.__name__
    for module in (cluv.remote, cluv.slurm, cluv.cli.submit):
        monkeypatch.setattr(module, run_name, unittest.mock.AsyncMock(wraps=fake_run))

    job_script = cluv_project_dir / "my_script.sh"
    job_script.parent.mkdir(exist_ok=True)
    job_script.write_text("#!/bin/bash\necho Hello World\n")
    job_script.touch(0o755)

    try:
        returned_job = await submit(
            cluster=here,
            job_script=job_script,
            sbatch_args=[],
            program_args=[],
            _skip_sync=True,
            parsable=True,
        )
    finally:
        console.quiet = False  # `submit(parsable=True)` mutes the shared console as a side effect.

    assert returned_job
    assert returned_job.job_id == jobid
    captured = capsys.readouterr()
    assert captured.out == f"{jobid}\n"


@pytest.mark.xfail(
    reason="TODO: Test is broken, and a bit difficult to fix, because of how mocked it is.",
    strict=True,
)
async def test_submit_cancels_in_flight_jobs_when_interrupted(
    monkeypatch: pytest.MonkeyPatch,
    mock_current_cluster: str,
    cluv_project_dir: Path,
    no_active_remotes,
) -> None:
    """A user stopping `cluv submit` (Ctrl+C) while a job is already submitted shouldn't leave
    it running unattended -- it should get scancel'd on the way out."""
    monkeypatch.setattr(
        cluv.cli.submit,
        ensure_clean_git_state.__name__,
        mock_ensure_clean_git_state := unittest.mock.Mock(
            spec_set=ensure_clean_git_state, return_value="dummy_git_commit"
        ),
    )
    here = mock_current_cluster
    monkeypatch.setenv("CC_CLUSTER", here)

    jobid = 999

    async def fake_run(
        program_and_args: tuple[str, ...], **kwargs
    ) -> subprocess.CompletedProcess[str]:
        full_command = shlex.join(program_and_args)
        if f"sacct -j {jobid}" in full_command:
            return subprocess.CompletedProcess(
                program_and_args, returncode=0, stdout=f"{jobid}|PENDING", stderr=""
            )
        if "sbatch --parsable" in full_command:
            return subprocess.CompletedProcess(
                program_and_args, returncode=0, stdout=f"{jobid}", stderr=""
            )
        if f"scancel {jobid}" in full_command:
            return subprocess.CompletedProcess(
                program_and_args, returncode=0, stdout="", stderr=""
            )

        raise AssertionError(f"Unexpected command: {full_command}")

    mock_remote = unittest.mock.AsyncMock(spec_set=Remote)

    run_name = cluv.remote.run.__name__
    mock_runs: dict[str, unittest.mock.AsyncMock] = {}
    for module in (cluv.remote, cluv.slurm, cluv.cli.submit, cluv.cli.submit_utils.vram):
        monkeypatch.setattr(module, run_name, mock_run := unittest.mock.AsyncMock(wraps=fake_run))
        mock_runs[module.__name__] = mock_run
    found_running_job = asyncio.Event()

    async def _fake_wait_for_first_running_job(
        cluster_to_job_submissions: dict[str, list[SubmissionProgress]], *_args, **_kwargs
    ):
        # Let the concurrently-scheduled submission task actually run and get a job id
        # before "the user hits Ctrl+C" -- otherwise nothing would be in flight to cancel.
        for _ in range(50):
            _successful_submissions = await sync_and_submit_jobs_to_cluster(
                cluster=mock_current_cluster,
                remote=mock_remote,
                job_submissions=cluster_to_job_submissions[mock_current_cluster],
                found_running_job=found_running_job,
                _skip_sync=True,
                sync_datasets=False,
            )
            _states = await cluv.slurm.get_job_states_with_sacct(
                mock_remote,
                [
                    job.job_id
                    for job in cluster_to_job_submissions[mock_current_cluster]
                    if job.job_id is not None
                ],
            )
            for _cluster, cluster_jobs in cluster_to_job_submissions.items():
                for job in cluster_jobs:
                    if job.job_id is not None:
                        return job
            await asyncio.sleep(0.01)
        raise asyncio.CancelledError()

    monkeypatch.setattr(
        cluv.cli.submit,
        cluv.cli.submit.wait_for_first_running_job.__name__,
        fake_wait_for_first_running_job := unittest.mock.AsyncMock(
            wraps=_fake_wait_for_first_running_job, spec_set=wait_for_first_running_job
        ),
    )
    monkeypatch.setattr(
        cluv.cli.submit,
        cluv.cli.submit.run_scancel.__name__,
        mock_run_scancel := unittest.mock.AsyncMock(wraps=cluv.cli.submit.run_scancel),
    )

    job_script = cluv_project_dir / "my_script.sh"
    job_script.parent.mkdir(exist_ok=True)
    job_script.write_text("#!/bin/bash\necho Hello World\n")
    job_script.touch(0o755)

    with pytest.raises(asyncio.CancelledError):
        await submit(
            cluster=here,
            job_script=job_script,
            sbatch_args=[],
            program_args=[],
            # vram="5GB",
            vram=None,
            chunking=None,
            _skip_sync=True,
        )

    mock_ensure_clean_git_state.assert_called_once()
    mock_runs["cluv.remote"].assert_not_awaited()
    mock_runs["cluv.slurm"].assert_not_awaited()
    mock_runs["cluv.cli.submit"].assert_not_awaited()
    mock_runs["cluv.cli.submit_utils.vram"].assert_not_awaited()
    fake_wait_for_first_running_job.assert_awaited_once()
    mock_run_scancel.assert_awaited_once()
    assert mock_run_scancel.await_args is not None
    (cancelled_rows,) = mock_run_scancel.await_args.args
    assert [row.job_id for row in cancelled_rows] == [jobid]


async def test_submit_races_the_allocations_of_a_cluster(
    monkeypatch: pytest.MonkeyPatch, project_dir: Path, no_active_remotes
) -> None:
    """A cluster with two allocations gets one job per allocation, and the loser is cancelled."""
    cluster = "narval"
    (project_dir / "pyproject.toml").write_text(
        textwrap.dedent(
            f"""\
        [tool.cluv]
        results_path = "results"
        [tool.cluv.sbatch_args]
        time = "1:00:00"
        [tool.cluv.clusters.{cluster}]
        sbatch_args = [{{ account = "rrg-bengioy-ad" }}, {{ account = "def-bengioy" }}]
        """
        )
    )
    # Submit from the cluster itself, so that everything runs locally (no ssh, no sync).
    current_cluster_mock = unittest.mock.Mock(spec=current_cluster, return_value=cluster)
    monkeypatch.setattr(cluv.utils, current_cluster.__name__, current_cluster_mock)
    monkeypatch.setattr(sync_module, current_cluster.__name__, current_cluster_mock)
    monkeypatch.setattr(
        cluv.cli.submit, ensure_clean_git_state.__name__, lambda **kwargs: "dummy_git_commit"
    )
    real_sleep = asyncio.sleep
    monkeypatch.setattr(asyncio, "sleep", lambda _: real_sleep(0))

    job_script = project_dir / "job.sh"
    job_script.write_text("#!/bin/bash\necho Hello World\n")

    # The job of the `def-` allocation starts right away; the `rrg-` one stays pending.
    rrg_job_id, def_job_id = 111, 222
    cancelled: list[int] = []

    async def fake_run(program_and_args: tuple[str, ...], **kwargs):
        full_command = shlex.join(program_and_args)

        def _result(stdout: str):
            return subprocess.CompletedProcess(
                program_and_args, returncode=0, stdout=stdout, stderr=""
            )

        if "sbatch --parsable" in full_command:
            assert "--time=1:00:00" in full_command  # global sbatch args are applied to both
            if "--account=rrg-bengioy-ad" in full_command:
                return _result(str(rrg_job_id))
            assert "--account=def-bengioy" in full_command
            return _result(str(def_job_id))
        if "sacct -j" in full_command and "--format=JobID,State" in full_command:
            # `sacct` calls are batched: one call per cluster, covering every job id still
            # being watched on it, joined by commas.
            ids = [
                int(x) for x in full_command.split("sacct -j ", 1)[1].split(" ", 1)[0].split(",")
            ]
            states = []
            for job_id in ids:
                if job_id == rrg_job_id:
                    states.append(
                        f"{job_id}|CANCELLED" if rrg_job_id in cancelled else f"{job_id}|PENDING"
                    )
                else:
                    assert job_id == def_job_id
                    states.append(f"{job_id}|RUNNING")
            return _result("\n".join(states))
        if f"scancel {rrg_job_id}" in full_command:
            cancelled.append(rrg_job_id)
            return _result("")
        pytest.fail(f"Unexpected command: {full_command}")

    run_name = cluv.remote.run.__name__
    for module in (cluv.remote, cluv.slurm, cluv.cli.submit):
        monkeypatch.setattr(module, run_name, unittest.mock.AsyncMock(wraps=fake_run))

    returned_job = await submit(
        cluster=cluster, job_script=job_script, sbatch_args=[], program_args=[], _skip_sync=True
    )

    assert returned_job
    assert returned_job.job_id == def_job_id
    # The allocation that was used is saved with the job, along with the flags cluv adds to it.
    assert returned_job.sbatch_args == {
        "time": "1:00:00",
        "account": "def-bengioy",
        "job-name": "cluv-job",
        "output": "results/narval_%j/slurm-%j.out",
        "chdir": "$HOME/my_project",
        "export": "ALL",
    }
    assert cancelled == [rrg_job_id]


@pytest.fixture()
def fixed_ssh_options(monkeypatch: pytest.MonkeyPatch, request: pytest.FixtureRequest):
    """Mocks the function that returns the SSH options to use for a host so it always gives an empty result.

    The output of that function normally depends on the content of the local ~/.ssh/config.
    A dev machine that has run `mila init` already sets ControlMaster/ControlPath, so cluv adds no options,
    while a cloud CI runner has no ssh config at all and gets `-oControlMaster=auto -oControlPath=...`
    inserted before the hostname. Pretend there is no ssh config, so unit tests see the same
    command everywhere.
    """
    # This fixture shouldn't be used by integration tests that connect for real and need the ControlPath
    # of the actual ssh config to reuse the existing connection (otherwise every command would prompt for 2FA).
    assert request.node.get_closest_marker("integration") is None, (
        "This fixture shouldn't be used by integration tests."
    )

    monkeypatch.setattr(
        cluv.remote, cluv.remote._get_ssh_options_for_host.__name__, lambda hostname: ()
    )


@pytest.mark.parametrize(
    "runs_first_on_current_cluster",
    [True, False],
    ids=["current_cluster_runs_first", "other_cluster_runs_first"],
)
async def test_submit_first_considers_current_cluster(
    monkeypatch: pytest.MonkeyPatch,
    mock_current_cluster: str,
    cluv_project_dir: Path,
    runs_first_on_current_cluster: bool,
    fixed_ssh_options: None,
) -> None:
    """Test that `submit(cluster="first", ...)` also considers the current cluster as an option.

    Test that it submits a job locally, and also cancels the local job.
    """
    monkeypatch.setattr(
        cluv.cli.submit, ensure_clean_git_state.__name__, lambda **kwargs: "dummy_git_commit"
    )

    run_commands: list[tuple[str, ...]] = []
    this_cluster_jobid = 123
    other_cluster_jobid = 456
    this_cluster_wait_time = 1 if runs_first_on_current_cluster else 3
    other_cluster_wait_time = 3 if runs_first_on_current_cluster else 1
    scancel_received_on_this_cluster = False
    scancel_received_on_other_cluster = False
    real_sleep = asyncio.sleep
    # Speed up the test by patching sleep
    # (we're not doing real sacct / scancel / sbatch.)
    monkeypatch.setattr(asyncio, "sleep", lambda x: real_sleep(0.1 * x))

    async def fake_run(
        program_and_args: tuple[str, ...],
        input: str | None = None,
        warn: bool = False,
        hide: cluv.remote.Hide = False,
        **other_kwargs,
    ) -> subprocess.CompletedProcess[str]:
        nonlocal this_cluster_wait_time, other_cluster_wait_time
        nonlocal scancel_received_on_this_cluster, scancel_received_on_other_cluster
        full_command = shlex.join(program_and_args)
        run_commands.append(program_and_args)

        def _result(stdout: str):
            return subprocess.CompletedProcess(
                program_and_args, returncode=0, stdout=stdout, stderr=""
            )

        parts = full_command.split()
        print(f"Running command: {full_command}")
        if "-O check" in full_command:  # the SSH connection is up.
            return subprocess.CompletedProcess(
                program_and_args, returncode=0, stdout="", stderr="Master running (pid=1)"
            )
        # `sbatch` resolves env vars in the cluster's results_path through a login shell before
        # putting it in `--output` (see `get_sbatch_command` for why it can't be left to the
        # shell that runs sbatch).
        if "bash --login -c" in full_command and "echo " in full_command:
            return _result("/scratch/testuser/logs/my_project")
        if full_command.startswith("bash --login -c '") and "sbatch --parsable" in full_command:
            return _result(str(this_cluster_jobid))
        if "ssh" in parts and other_cluster in parts and "sbatch --parsable" in full_command:
            return _result(str(other_cluster_jobid))

        # Querying for the job's state:
        if f"sacct -j {this_cluster_jobid} --format=JobID,State" in full_command:
            this_cluster_wait_time -= 1
            if scancel_received_on_this_cluster:
                return _result(f"{this_cluster_jobid}|CANCELLED")
            if this_cluster_wait_time > 0:
                return _result(f"{this_cluster_jobid}|PENDING")
            return _result(f"{this_cluster_jobid}|RUNNING")
        if (
            "ssh" in parts
            and other_cluster in parts
            and f"sacct -j {other_cluster_jobid} --format=JobID,State" in full_command
        ):
            other_cluster_wait_time -= 1
            if scancel_received_on_other_cluster:
                return _result(f"{other_cluster_jobid}|CANCELLED")
            if other_cluster_wait_time > 0:
                return _result(f"{other_cluster_jobid}|PENDING")
            return _result(f"{other_cluster_jobid}|RUNNING")

        # Cancelling once the jobs are running.
        if (
            runs_first_on_current_cluster
            and "ssh" in parts
            and other_cluster in parts
            and f"scancel {other_cluster_jobid}" in full_command
        ):
            scancel_received_on_other_cluster = True
            return _result("")
        if not runs_first_on_current_cluster and f"scancel {this_cluster_jobid}" in full_command:
            scancel_received_on_this_cluster = True
            return _result("")
        print(*run_commands, sep="\n")
        pytest.fail(f"Unexpected command: {full_command}, {runs_first_on_current_cluster=}")

    monkeypatch.setattr(
        cluv.remote, cluv.remote.run.__name__, _mock := unittest.mock.AsyncMock(wraps=fake_run)
    )
    monkeypatch.setattr(
        cluv.slurm, cluv.slurm.run.__name__, _mock := unittest.mock.AsyncMock(wraps=fake_run)
    )
    monkeypatch.setattr(
        cluv.cli.submit,
        cluv.cli.submit.run.__name__,
        _mock := unittest.mock.AsyncMock(wraps=fake_run),
    )

    # Make `get_active_remotes()` return a Remote that is not for the current cluster, instead
    # of trying to connect for real.
    other_cluster = "mila" if mock_current_cluster != "mila" else "tamia"
    other_cluster_remote = cluv.remote.Remote(hostname=other_cluster)
    monkeypatch.setattr(
        sync_module,
        sync_module.get_active_remotes.__name__,
        mock_get_active_remotes := unittest.mock.AsyncMock(return_value=[other_cluster_remote]),
    )

    job_script = cluv_project_dir / "my_script.sh"
    job_script.parent.mkdir(exist_ok=True)
    job_script.write_text("#!/bin/bash\necho Hello World\n")
    job_script.touch(0o755)

    sbatch_args = ["--account=my_account", "--mem=8G"]
    program_args = ["program_arg_1", "program_arg_2"]
    returned_job = await submit(
        cluster="first",
        job_script=job_script,
        sbatch_args=sbatch_args,
        program_args=program_args,
        chunking=None,
        _skip_sync=True,
    )
    assert returned_job
    mock_get_active_remotes.assert_awaited_once()
    if runs_first_on_current_cluster:
        assert returned_job.job_id == this_cluster_jobid
    else:
        assert returned_job.job_id == other_cluster_jobid


def test_submit_exits_nonzero_when_every_submission_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`cluv submit first` exits 1, not 0, when every racing job failed (#257)."""
    monkeypatch.setattr(
        cluv_main, "submit", mock.AsyncMock(spec=cluv_main.submit, return_value=None)
    )

    with pytest.raises(SystemExit) as exc_info:
        cluv_main.main(["submit", "first", "--", "python", "main.py"])

    assert exc_info.value.code == 1


async def test_wait_for_jobs_to_cancel_gives_up_after_timeout(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """If a job never gets cancelled (e.g. `scancel` keeps failing), warn instead of hanging."""
    job = cluv.cache.Job(
        cluster="killarney",
        remote=None,
        job_script=Path("scripts/job.sh"),
        sbatch_args={},
        program_args=[],
        sbatch_command="sbatch ...",
        n_chunks=None,
        git_commit="deadbeef",
        job_id=1234,
        submitted_at=datetime.datetime(2026, 1, 1),
    )
    row = SubmissionProgress(job=job, log_path=tmp_path / "log.txt", state="RUNNING")

    async def _always_running(_remote, job_ids):
        return ["RUNNING" for _ in job_ids]

    monkeypatch.setattr(cluv.cli.submit, "run_scancel", unittest.mock.AsyncMock())
    monkeypatch.setattr(cluv.cli.submit, "get_job_states_with_sacct", _always_running)

    with console.capture() as cap:
        await asyncio.wait_for(
            wait_for_jobs_to_cancel(
                [row], {"killarney": None}, initial_delay=0, timeout_seconds=0.1
            ),
            timeout=5,
        )
    assert row.state == "RUNNING"
    output = cap.get()
    assert "Could not confirm that these jobs were cancelled" in output
    assert "scancel 1234" in output


async def test_wait_for_jobs_to_cancel_stops_waiting_when_connection_drops(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """If `sacct` fails (e.g. the SSH connection dropped), stop waiting on that cluster and warn."""
    job = cluv.cache.Job(
        cluster="killarney",
        remote=None,
        job_script=Path("scripts/job.sh"),
        sbatch_args={},
        program_args=[],
        sbatch_command="sbatch ...",
        n_chunks=None,
        git_commit="deadbeef",
        job_id=1234,
        submitted_at=datetime.datetime(2026, 1, 1),
    )
    row = SubmissionProgress(job=job, log_path=tmp_path / "log.txt", state="PENDING")
    calls = 0

    async def _failing_sacct(_remote, job_ids):
        nonlocal calls
        calls += 1
        raise ConnectionError("The SSH connection to killarney was lost.")

    monkeypatch.setattr(cluv.cli.submit, "run_scancel", unittest.mock.AsyncMock())
    monkeypatch.setattr(cluv.cli.submit, "get_job_states_with_sacct", _failing_sacct)

    with console.capture() as cap:
        await asyncio.wait_for(wait_for_jobs_to_cancel([row], {"killarney": None}), timeout=5)

    assert calls == 1
    assert row.state == "UNKNOWN"
    assert "scancel 1234" in cap.get()


async def test_get_job_states_with_sacct_times_out_on_hung_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A connection that is dead but not noticed by ssh makes `sacct` hang: treat it as lost."""
    remote = Remote("killarney")

    async def _hang(*args, **kwargs):
        await asyncio.sleep(100)

    monkeypatch.setattr(cluv.slurm, "control_socket_is_running", mock.AsyncMock(return_value=True))
    monkeypatch.setattr(cluv.slurm, "SACCT_TIMEOUT_SECONDS", 0.05)
    monkeypatch.setattr(Remote, "get_output", _hang)

    with pytest.raises(ConnectionError, match="didn't respond"):
        await cluv.slurm.get_job_states_with_sacct(remote, [1234])


async def test_run_scancel_times_out_on_hung_connection(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """`scancel` on a dead-but-not-noticed connection must not hang forever."""
    job = cluv.cache.Job(
        cluster="killarney",
        remote=Remote("killarney"),
        job_script=Path("scripts/job.sh"),
        sbatch_args={},
        program_args=[],
        sbatch_command="sbatch ...",
        n_chunks=None,
        git_commit="deadbeef",
        job_id=1234,
        submitted_at=datetime.datetime(2026, 1, 1),
    )
    row = SubmissionProgress(job=job, log_path=tmp_path / "log.txt", state="RUNNING")

    async def _hang(*args, **kwargs):
        await asyncio.sleep(100)

    monkeypatch.setattr(
        cluv.cli.submit, "control_socket_is_running", mock.AsyncMock(return_value=True)
    )
    monkeypatch.setattr(cluv.cli.submit, "SCANCEL_TIMEOUT_SECONDS", 0.05)
    monkeypatch.setattr(Remote, "get_output", _hang)

    await asyncio.wait_for(cluv.cli.submit.run_scancel([row]), timeout=5)
