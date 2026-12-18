#!/bin/bash
# ================================================================================
# DO NOT MODIFY THIS SCRIPT: unlike the job script, which sbatch copies at submission, this one is
# read from the project folder when the job starts. A change synced while jobs are queued would
# apply to them too. Put the resources, modules and setup steps in a job script instead.
# ================================================================================
# Shared body of the job scripts created by `cluv init`. `job.sh` and the `job_<cluster>.sh`
# scripts only hold the `#SBATCH` resources of their clusters, then run this script.
#
# It runs the command passed after the `--` of `cluv submit` with `uv run`, once per Slurm task:
#   cluv submit <cluster> -- python main.py --lr 0.01
#
# Code checkpointing: the project folder on the cluster follows every `cluv sync`, so a job that
# waits in the queue could otherwise start with newer code than it was submitted with. `cluv submit`
# exports $GIT_COMMIT, the commit it synced to the cluster, and this script clones the project at
# that commit on the local disk of each node ($SLURM_TMPDIR) to run the command from there.

set -euo pipefail

if [ $# -eq 0 ]; then
    echo "ERROR: no command to run. Pass it after the '--' of 'cluv submit', for example:" >&2
    echo "  cluv submit <cluster> -- python main.py" >&2
    exit 1
fi

echo "Date:       $(date)"
echo "Cluster:    ${CLUV_CLUSTER:-?}"
echo "Nodes:      $SLURM_JOB_NODELIST"
echo "Git commit: ${GIT_COMMIT:-<not set>}"
echo "Command:    uv run $*"

# `cluv submit` runs `sbatch --chdir=<project_dir>`, so the job starts in the project folder.
project_dir=$(pwd)
if [ -n "${GIT_COMMIT:-}" ]; then
    : "${SLURM_TMPDIR:?is not set on this cluster: cannot clone the project on the nodes}"
    # The project can be a subfolder of the git repo (a uv workspace member for example).
    # The commands below run on each node with `srun`, which passes them the exported variables.
    # They are in single quotes, so that each node expands the variables itself ($SLURM_TMPDIR is
    # node-local) and no space or quote in a path can break the command.
    export REPO_ROOT REPO_NAME PROJECT_IN_REPO
    REPO_ROOT=$(git rev-parse --show-toplevel)
    REPO_NAME=$(basename "$REPO_ROOT")
    PROJECT_IN_REPO=$(realpath --relative-to="$REPO_ROOT" "$project_dir")
    echo "Cloning the project at commit $GIT_COMMIT into \$SLURM_TMPDIR/$REPO_NAME on each node"
    # Once per node, not once per task. The uv cache is usually on another filesystem than
    # $SLURM_TMPDIR, so uv can't hardlink from it and copies the packages instead.
    # The submodules are cloned from their copies in the project folder (checked out by
    # `cluv sync`), since the compute nodes of most clusters have no internet access.
    srun --ntasks-per-node=1 --ntasks="$SLURM_JOB_NUM_NODES" bash -euc '
        git clone --quiet "$REPO_ROOT" "$SLURM_TMPDIR/$REPO_NAME"
        cd "$SLURM_TMPDIR/$REPO_NAME"
        git checkout --quiet --detach "$GIT_COMMIT"
        if [ -f .gitmodules ]; then
            git config --file .gitmodules --get-regexp "\.path$" | while read -r key path; do
                name=${key#submodule.}
                git config "submodule.${name%.path}.url" "$REPO_ROOT/$path"
            done
            git -c protocol.file.allow=always submodule update --quiet --init --recursive
        fi
        cd "$PROJECT_IN_REPO"
        start=$SECONDS
        # The extras of the config and of `cluv submit` (`--extra` and the like), separated by commas.
        IFS=, read -ra uv_sync_args <<< "${CLUV_UV_SYNC_ARGS:-}"
        UV_LINK_MODE=copy uv sync --locked "${uv_sync_args[@]}"
        echo "$(hostname): virtual environment ready in $((SECONDS - start))s"'
    # One `uv run` per Slurm task, from the clone. The command is passed as arguments ("$@") to
    # keep its quoting.
    srun bash -c 'cd "$SLURM_TMPDIR/$REPO_NAME/$PROJECT_IN_REPO" && exec uv run "$@"' _ "$@"
else
    echo "WARNING: \$GIT_COMMIT is not set, so the job runs from $project_dir, whose code can" >&2
    echo "change while the job is queued. Submit with 'cluv submit' to set it." >&2
    # One `uv run` per Slurm task, from the project folder.
    srun uv run "$@"
fi
