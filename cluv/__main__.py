"""CLUV: Tool to use UV with multiple clusters."""

# todo: typer doesn't quite work for commands that need the argparse.REMAINDER feature like `run` and `launch`.
# It requires you to pass the command in quotes, but I'd like to be able
# to do `cluv run ls -l` for example. Here it errors out saying "no -l option".
from __future__ import annotations

import argparse
import asyncio
import inspect
import logging
import subprocess
import sys
import typing
from pathlib import Path
from typing import Callable

import rich
import rich.logging
import rich_argparse
import simple_parsing

from . import __version__
from .cli.clean import clean
from .cli.disable import disable, enable
from .cli.init import init
from .cli.login import login
from .cli.run import run
from .cli.sh import sh
from .cli.status import status
from .cli.submit import submit
from .cli.submit_utils.chunking import CHUNK_SIZE
from .cli.sync import sync
from .utils import console

logger = logging.getLogger("cluv")
if typing.TYPE_CHECKING:
    Subparsers = argparse._SubParsersAction[simple_parsing.ArgumentParser]


def main(argv: list[str] | None = None) -> None:
    if argv is None:
        argv = sys.argv[1:]

    # argparse consumes '--' before REMAINDER sees it, so we extract program
    # args (everything after the first '--' following 'submit') before parsing.
    submit_program_args: list[str] = []
    try:
        sub_idx = argv.index("submit")
        sep_idx = argv.index("--", sub_idx + 1)
        submit_program_args = list(argv[sep_idx + 1 :])
        argv = list(argv[:sep_idx])
    except ValueError:
        pass

    parser = simple_parsing.ArgumentParser(
        description=__doc__,
        formatter_class=rich_argparse.RichHelpFormatter,
        epilog="For more information, see the documentation. You rock.",
    )
    _add_v_arg(parser, _root=True)  # add -v/--verbose on the top-level parser.
    parser.add_argument(
        "--version",
        action="version",
        version=f"cluv {__version__}",
    )

    subparsers = parser.add_subparsers(dest="<command>", required=True)

    # add -v/--verbose to each subparser as well.
    init_parser = add_init_args(subparsers)
    _add_v_arg(init_parser)

    run_parser = add_run_args(subparsers)
    _add_v_arg(run_parser)

    sh_parser = add_sh_args(subparsers)
    _add_v_arg(sh_parser)

    login_parser = add_login_args(subparsers)
    _add_v_arg(login_parser)

    sync_parser = add_sync_args(subparsers)
    _add_v_arg(sync_parser)

    clean_parser = add_clean_args(subparsers)
    _add_v_arg(clean_parser)

    submit_parser = add_submit_args(subparsers)
    _add_v_arg(submit_parser)

    status_parser = add_status_args(subparsers)
    _add_v_arg(status_parser)

    disable_parser = add_disable_args(subparsers)
    _add_v_arg(disable_parser)

    enable_parser = add_enable_args(subparsers)
    _add_v_arg(enable_parser)

    args = parser.parse_args(argv)
    args_dict = vars(args)

    # These flags can be passed either to the root logger or the subcommand loggers.
    verbose: int = max(args_dict.pop("verbose", 0), args_dict.pop("_verbose", 0))
    quiet: bool = max(args_dict.pop("quiet", False), args_dict.pop("_quiet", False))
    setup_logging(verbose=verbose, quiet=quiet)
    subcommand = args_dict.pop("<command>")
    function: Callable = args_dict.pop("func")

    if subcommand == "submit":
        # job script is an optional positional argument. When not passed, an sbatch argument like
        # --gpus will be parsed as the job script. We rectify that here.
        job_script: Path | None = args_dict["job_script"]
        if job_script and str(job_script).startswith("-") and not job_script.exists():
            args_dict["sbatch_args"] = [str(job_script), *args_dict["sbatch_args"]]
            job_script = None
            args_dict["job_script"] = None

        # `--autocommit` / `--chunking` / `--no-sync-datasets` can end up swallowed into the
        # `sbatch_args` REMAINDER instead of being recognized as its own flag, since REMAINDER
        # consumes all remaining tokens (including ones that look like other known options) once
        # positional parsing starts.
        #
        # Boolean flags are rescued by literal token match, since a `BooleanOptionalAction`'s
        # `--flag`/`--no-flag` spellings share one Action object with no `const`/`type` that could
        # tell them apart - both spellings are checked. Value-taking flags (like `--chunking`) use
        # the option's own `const`/`type` instead, so `--chunking=6` ends up with `6` (not left in
        # `sbatch_args`) and a bare `--chunking` ends up with its `const` default (not `True`).
        for flag, current_value in list(args_dict.items()):
            dashed = flag.replace("_", "-")
            if isinstance(current_value, bool):
                for token, value in ((f"--{dashed}", True), (f"--no-{dashed}", False)):
                    if token in args_dict["sbatch_args"]:
                        args_dict["sbatch_args"] = [
                            a for a in args_dict["sbatch_args"] if a != token
                        ]
                        args_dict[flag] = value
                continue
            action = next((a for a in submit_parser._actions if a.dest == flag), None)
            if action is None or not action.option_strings:
                continue
            dashed = action.option_strings[0].removeprefix("--")
            if isinstance(action, argparse._AppendAction):
                # Repeatable flags (`--extra`): both `--extra=foo` and `--extra foo` are rescued.
                remaining_sbatch_args = []
                sbatch_args = iter(args_dict["sbatch_args"])
                for arg in sbatch_args:
                    name, eq, value = arg.partition("=")
                    if name != f"--{dashed}":
                        remaining_sbatch_args.append(arg)
                        continue
                    if not eq:
                        # Same error as argparse when the next token is missing or is an option.
                        value = next(sbatch_args, None)
                        if value is None or value.startswith("-"):
                            submit_parser.error(f"argument --{dashed}: expected one argument")
                    args_dict[flag] = [*(args_dict[flag] or []), value]
                args_dict["sbatch_args"] = remaining_sbatch_args
                continue
            remaining_sbatch_args = []
            for arg in args_dict["sbatch_args"]:
                name, _, value = arg.partition("=")
                if name == f"--{dashed}":
                    args_dict[flag] = (
                        action.type(value)
                        if value and callable(action.type)
                        else value or action.const
                    )
                else:
                    remaining_sbatch_args.append(arg)
            args_dict["sbatch_args"] = remaining_sbatch_args
        # argparse didn't check the flags rescued above, so it couldn't apply the mutually
        # exclusive group of `--extra` and `--all-extras` (see `_add_extras_args`).
        if args_dict["extras"] and args_dict["all_extras"]:
            submit_parser.error("argument --all-extras: not allowed with argument --extra")
        args_dict["program_args"] = submit_program_args

    if subcommand == "status" and quiet:
        console.print("Warning: --quiet has no effect with the 'status' command.", style="yellow")
        quiet = False
    if subcommand == "init":
        # `cluv init --quiet` doesn't ask any question: it uses the default answers.
        args_dict["quiet"] = quiet
    console.quiet = quiet

    try:
        if inspect.iscoroutinefunction(function):
            result = asyncio.run(function(**args_dict))
        else:
            result = function(**args_dict)
    except subprocess.CalledProcessError as err:
        logger.error(f"Command '{err.cmd}' failed with exit code {err.returncode}:")
        if err.output:
            logger.error(f"Standard output:\n{err.output}")
        else:
            logger.error("No standard output.")
        if err.stderr:
            logger.error(f"Standard error:\n{err.stderr}")
        else:
            logger.error("No standard error.")
        sys.exit(err.returncode)

    if subcommand == "submit" and result is None:
        # `submit` returns None when every submission failed, e.g. with `first`.
        sys.exit(1)


def add_submit_args(subparsers: Subparsers):
    submit_parser = subparsers.add_parser(
        "submit",
        help="Submit a SLURM job on a remote cluster.",
        formatter_class=rich_argparse.RichHelpFormatter,
        usage="cluv submit <cluster> [<job.sh>] [sbatch-args...] [-- program-args...]",
    )
    submit_parser.add_argument(
        "cluster",
        metavar="<cluster>",
        help=(
            "The cluster to submit the job on. "
            "Set at 'first' to ask every cluster (with `sbatch --test-only`) when the job would "
            "start, and submit it only to the one where it would start the earliest. "
            "This also happens when more than one sbatch_args is configured for the cluster."
        ),
    )
    submit_parser.add_argument(
        "job_script",
        metavar="<job.sh>",
        nargs="?",
        default=None,
        type=Path,
        help="Path to the sbatch job script (relative to project root). Defaults to the job script specified in the config at 'job_script_path'.",
    )
    submit_parser.add_argument(
        "--autocommit",
        action="store_true",
        help="Create a local commit with tracked changes before submitting the job.",
    )
    submit_parser.add_argument(
        "--chunking",
        nargs="?",
        const=CHUNK_SIZE,
        default=None,
        type=int,
        metavar="HOURS",
        help=(
            "Split the job into multiple consecutive short jobs of HOURS hours each. "
            f"Defaults to {CHUNK_SIZE} hours when --chunking is used without a value."
        ),
    )
    submit_parser.add_argument(
        "--sync-datasets",
        dest="sync_datasets",
        action=argparse.BooleanOptionalAction,
        default=True,
        help=(
            "Push datasets from data_source to the cluster during the sync that precedes the "
            "submission. Use --no-sync-datasets when the data is already there."
        ),
    )
    submit_parser.add_argument(
        "--fetch-results",
        dest="fetch_results",
        action=argparse.BooleanOptionalAction,
        default=True,
        help=(
            "Fetch the cluster's results back to this machine during the sync that precedes the "
            "submission. Use --no-fetch-results to submit sooner when the results are large or "
            "slow to read."
        ),
    )
    _add_extras_args(submit_parser)
    submit_parser.add_argument(
        "--vram",
        metavar="<amount>",
        default=None,
        help=(
            "Amount of GPU memory needed by the job, e.g. '--vram=10GB'. Every GPU type of the "
            "cluster that has at least that much VRAM (including the MIG slices) is considered, "
            "and the job is submitted on the one where it would start the earliest."
        ),
    )
    submit_parser.add_argument(
        "--parsable",
        action="store_true",
        help=(
            "Output only the job ID (or '<cluster>:<job_id>' when cluster is 'first'), "
            "for programmatic use."
        ),
    )
    submit_parser.add_argument(
        "sbatch_args",
        nargs=argparse.REMAINDER,
        metavar="...",
        help="sbatch flags (before --) and/or program arguments (after --).",
    )
    submit_parser.set_defaults(func=submit)
    return submit_parser


def add_status_args(subparsers: Subparsers):
    status_parser = subparsers.add_parser(
        "status",
        help="Get the status of clusters and jobs.",
        formatter_class=rich_argparse.RichHelpFormatter,
    )
    status_parser.add_argument(
        "table",
        nargs="?",
        choices=["clusters", "jobs", "all"],
        default="all",
        metavar="<table>",
        help="Which table to display: cluster overview, jobs overview, or both (default: all).",
    )
    status_parser.add_argument(
        "--all-jobs",
        action="store_true",
        help="Show all jobs instead of only the 10 most recent.",
    )
    status_parser.set_defaults(func=status)
    return status_parser


def _add_extras_args(parser: argparse.ArgumentParser):
    """The `--extra`, `--all-extras` and `--no-extra` flags, which adjust the `extras` of the config
    for one command (see `uv_sync_extras_args`)."""
    extras_group = parser.add_mutually_exclusive_group()
    extras_group.add_argument(
        "--extra",
        dest="extras",
        action="append",
        default=None,
        metavar="<extra>",
        help="Also install this extra, in addition to the `extras` of the config.",
    )
    extras_group.add_argument(
        "--all-extras",
        dest="all_extras",
        action="store_true",
        help="Install all the extras.",
    )
    parser.add_argument(
        "--no-extra",
        dest="no_extras",
        action="append",
        default=None,
        metavar="<extra>",
        help="Don't install this extra, even if it is in the `extras` of the config or with --all-extras.",
    )


def add_sync_args(subparsers: Subparsers):
    sync_parser = subparsers.add_parser(
        "sync",
        help="Synchronizes the current project across clusters.",
        formatter_class=rich_argparse.RichHelpFormatter,
    )
    sync_parser.add_argument(
        "clusters",
        nargs="*",
        default=None,
        metavar="<cluster>",
        help=(
            "The cluster(s) to synchronize with. "
            "Leave empty to synchronize with all currently logged in clusters. "
            "Use a comma to separate multiple clusters."
        ),
    )
    sync_parser.add_argument(
        "--sync-datasets",
        dest="sync_datasets",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Push datasets from data_source to each cluster. Requires data_source in config.",
    )
    sync_parser.add_argument(
        "--fetch-results",
        dest="fetch_results",
        action=argparse.BooleanOptionalAction,
        default=True,
        help=(
            "Fetch each cluster's results back to this machine. Use --no-fetch-results "
            "when the results are large or slow to read."
        ),
    )
    _add_extras_args(sync_parser)
    # TODO: Try to add a 'remainder' arg to pass extra args to `uv sync` on the remote cluster, but it seems to be a bit tricky.
    # sync_parser.add_argument(
    #     "--",
    #     dest="_",
    #     # type=str,
    #     # help="The arguments to pass to `uv sync` on the remote cluster.",
    #     # dest=argparse.SUPPRESS,
    # )
    # sync_parser.add_argument(
    #     "--",
    #     dest="uv_sync_args",
    #     # type=str,
    #     # metavar="<uv sync arguments>",
    #     help="The arguments to pass to `uv sync` on the remote cluster.",
    #     nargs=argparse.REMAINDER,
    # )
    sync_parser.set_defaults(func=sync)
    return sync_parser


def add_clean_args(subparsers: Subparsers):
    clean_parser = subparsers.add_parser(
        "clean",
        help="Remove run results from clusters that have been deleted from the local results dir.",
        formatter_class=rich_argparse.RichHelpFormatter,
    )
    clean_parser.add_argument(
        "clusters",
        nargs="*",
        default=None,
        metavar="<cluster>",
        help=(
            "The cluster(s) to clean. Leave empty to clean every currently logged in cluster "
            "that has been synced before."
        ),
    )
    clean_parser.add_argument(
        "-f",
        "--force",
        action="store_true",
        help="Skip the confirmation prompt.",
    )
    clean_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Show what would be deleted, without deleting anything.",
    )
    clean_parser.set_defaults(func=clean)
    return clean_parser


def add_login_args(subparsers: Subparsers):
    login_parser = subparsers.add_parser(
        "login",
        help="Login to the specified clusters.",
        formatter_class=rich_argparse.RichHelpFormatter,
    )
    login_parser.add_argument(
        "clusters",
        nargs="*",
        help="The cluster(s) to login to. Leave empty to login to all clusters.",
    )
    login_parser.set_defaults(func=login)
    return login_parser


def add_init_args(subparsers: Subparsers):
    init_parser = subparsers.add_parser(
        "init",
        help="Initialize the current project across clusters.",
        description=(
            "Initialize the current project across clusters. Asks a few questions to write the "
            "cluv config. With -q/--quiet, or when stdin isn't a terminal, no question is asked "
            "and the default answers are used."
        ),
        formatter_class=rich_argparse.RichHelpFormatter,
    )
    init_parser.add_argument(
        "path",
        nargs="?",
        default=None,
        metavar="<path>",
        type=Path,
        help="Path to initialize the project in. Creates the directory if it doesn't exist. Defaults to the current directory.",
    )
    init_parser.set_defaults(func=init)
    return init_parser


def add_run_args(subparsers: Subparsers):
    run_parser = subparsers.add_parser(
        "run",
        help="Run a command on a cluster",
        formatter_class=rich_argparse.RichHelpFormatter,
    )
    run_parser.add_argument(
        "cluster",
        metavar="<cluster>",
        help="The cluster to run the command on",
    )
    run_parser.add_argument(
        "command",
        type=str,
        metavar="<command>",
        help="The command to run",
        nargs=argparse.REMAINDER,
    )
    # Before `<cluster>` on the command line: everything after it is the command.
    run_parser.add_argument(
        "--sync-datasets",
        dest="sync_datasets",
        action=argparse.BooleanOptionalAction,
        default=True,
        help=(
            "Push datasets from data_source to the cluster during the sync that precedes the "
            "command. Use --no-sync-datasets when the data is already there."
        ),
    )
    run_parser.add_argument(
        "--fetch-results",
        dest="fetch_results",
        action=argparse.BooleanOptionalAction,
        default=True,
        help=(
            "Fetch the cluster's results back to this machine during the sync that precedes the "
            "command. Use --no-fetch-results to run the command sooner when the results are "
            "large or slow to read."
        ),
    )
    _add_extras_args(run_parser)
    run_parser.set_defaults(func=run)
    return run_parser


def add_sh_args(subparsers: Subparsers):
    sh_parser = subparsers.add_parser(
        "sh",
        help="Run a raw command on every currently-connected cluster (and locally, if applicable) via clush.",
        formatter_class=rich_argparse.RichHelpFormatter,
        usage="cluv sh <command...>",
    )
    sh_parser.add_argument(
        "command",
        type=str,
        metavar="<command>",
        help="The command to run on every currently-connected cluster.",
        nargs=argparse.REMAINDER,
    )
    sh_parser.set_defaults(func=sh)
    return sh_parser


def add_disable_args(subparsers: Subparsers):
    disable_parser = subparsers.add_parser(
        "disable",
        help="Disable a cluster for a given period (or indefinitely).",
        formatter_class=rich_argparse.RichHelpFormatter,
    )
    disable_parser.add_argument(
        "cluster",
        metavar="<cluster>",
        help="The cluster hostname to disable.",
    )
    disable_parser.add_argument(
        "period",
        nargs="?",
        default=None,
        metavar="<period>",
        help=(
            "How long to disable the cluster. "
            "Accepts an integer (days), HH:MM:SS / D-HH:MM:SS (Slurm-style), "
            "or suffixed values like '2h', '1d 6h'. "
            "Omit to disable indefinitely."
        ),
    )
    disable_parser.set_defaults(func=disable)
    return disable_parser


def add_enable_args(subparsers: Subparsers):
    enable_parser = subparsers.add_parser(
        "enable",
        help="Re-enable a previously disabled cluster.",
        formatter_class=rich_argparse.RichHelpFormatter,
    )
    enable_parser.add_argument(
        "cluster",
        metavar="<cluster>",
        help="The cluster hostname to re-enable.",
    )
    enable_parser.set_defaults(func=enable)
    return enable_parser


def setup_logging(verbose: int | None, quiet: bool = False) -> None:
    verbose = verbose or 0
    handler = rich.logging.RichHandler(
        console=console,
        show_time=console is not None,
        rich_tracebacks=True,
        markup=True,
    )
    logger.addHandler(handler)
    if quiet:
        logger.setLevel(logging.CRITICAL)
    elif verbose == 0:
        logger.setLevel(logging.WARNING)
    elif verbose == 1:
        logger.setLevel(logging.INFO)
    elif verbose >= 2:
        logger.setLevel(logging.DEBUG)


def _add_v_arg(parser: argparse.ArgumentParser, _root: bool = False) -> None:
    parser.add_argument(
        "-v",
        "--verbose",
        dest="_verbose" if _root else "verbose",
        action="count",
        default=0,
        help="Increase logging verbosity",
    )
    parser.add_argument(
        "-q",
        "--quiet",
        dest="_quiet" if _root else "quiet",
        action="store_true",
        help="Disable command output.",
    )


if __name__ == "__main__":
    main()
