# Getting started

This guide shows how to set up a project with [`cluv init`](../commands.md#cluv-init) and how to
adapt the generated config and job scripts to your clusters and your workload.

## Prerequisites

- [uv](https://docs.astral.sh/uv/getting-started/installation/) installed on your local machine.
- An account on at least one Slurm cluster (e.g. Mila, or a DRAC cluster like Rorqual or Narval).
- SSH access to clusters through an entry in your `~/.ssh/config` (see [Setting up SSH access to all clusters](../troubleshooting.md#setting-up-ssh-access-to-all-clusters)).
- A git repository for your project, hosted on GitHub (see [Setting up SSH access to GitHub](../troubleshooting.md#setting-up-ssh-access-to-github-from-the-clusters)).

Then install `cluv`:

```console
uv tool install cluster-uv
```

## Run `cluv init`

Pass the path of your project to `cluv init` to generate a default config and job scripts. It must
be somewhere under your home directory (`$HOME`), and the folder is created if it doesn't exist yet:

```console
cluv init ~/my-project
```
This adds a `[tool.cluv]` section to your `pyproject.toml` and job script templates in
`scripts/`. It only creates what's missing, so it's safe to re-run.

Before writing the config, `cluv init` asks whether you have access to the Mila cluster, which
clusters you use, your Slurm accounts on each of them, and where to put your results, your project
and your datasets on the clusters. Press Enter to keep the default answer. With `--quiet`,
`cluv init` asks nothing and uses the default answers.

At the end, `cluv init` checks the clusters of the config, and shows the results in a frame for
each cluster. It offers to connect to the clusters that aren't connected yet (with a 2FA prompt for
each cluster), to check your access to GitHub, your Slurm accounts and your folders there.
**Read the output carefully**: each warning (!) or problem (✘) says how to fix it, often with a
change of the config (see the next section). Run `cluv init` again at any time to check your setup.

## Adapt the config to your needs

The generated config uses your answers to `cluv init`, and defaults for everything else. Open
`pyproject.toml` and go through the steps below to adapt it further to your access and your
workload.

The config has two levels: settings in `[tool.cluv]` apply to every cluster, and each
`[tool.cluv.clusters.<name>]` table can override them for one cluster. See the
[Config reference](../reference/config.md) for every option.

### Keep only your clusters

Each `[tool.cluv.clusters.<name>]` table declares a cluster that cluv can log into, sync to and
submit to. The `<name>` must match a `Host` in your `~/.ssh/config`. `cluv init` adds the clusters
you selected, among Mila and the DRAC and PAICE clusters, each with a link to its documentation
(`cluster_link`). An empty table is enough to enable a cluster with the global defaults:

```toml title="pyproject.toml"
[tool.cluv.clusters.mila]

[tool.cluv.clusters.rorqual]
```

`cluv init` also adds the clusters that you didn't select, commented out. To use one of these
clusters later, remove one `#` at the start of each line of the cluster's table, and replace the
example account (`def-yourpi` or `aip-yourpi`), if there is one, with your own account:

```toml title="pyproject.toml"
# [tool.cluv.clusters.narval]
# cluster_link = "https://docs.alliancecan.ca/wiki/Narval"
# sbatch_args = { account = "def-yourpi" }
```

For the clusters you don't want to use (no access, missing SSH entry, ...), you have two options:

- **Remove or comment out their table** in the config.
- **Disable them** with [`cluv disable`](../commands.md#cluv-disable), without touching the config:

    ```console
    cluv disable narval        # Until `cluv enable narval` is run.
    cluv disable tamia 2d      # For two days.
    ```

    Disabled clusters are skipped by every command unless you name them explicitly.

### Set your allocation accounts

Some clusters require an `--account` for every job. `cluv init` asks for your accounts on each
cluster, except the Mila cluster, where jobs usually don't need one. One question covers the
clusters of the same kind (DRAC or PAICE) with the same suggested accounts. If you have access to
the Mila cluster, it suggests Mila's allocations (`rrg-bengioy-ad`, `def-bengioy`), which are
available to core Mila students. To change the accounts later, for example on a single cluster,
adjust them to the allocations you actually have access to:

- **Add** your PI's accounts (`def-*` or `rrg-*` for DRAC clusters, `aip-*` for PAICE clusters).
- **Remove** the Mila accounts if you don't have access to them.

To find your accounts, run `cluv init` again: on each connected cluster, it checks the accounts of
the config, and suggests a `sbatch_args` line with all your accounts on the cluster. It also shows
the clusters where you have no account, since Slurm refuses your jobs there.

When you have access to multiple accounts on a cluster, you can list them all in the config.
`cluv submit` will submit one job per allocation and keep the first one that starts.

For example, a core Mila student whose PI also has an allocation on Rorqual:

```toml title="pyproject.toml"
[tool.cluv.clusters.rorqual]
sbatch_args = [{ account = "rrg-bengioy-ad" }, { account = "def-yourpi" }]
```

Setting accounts in the config is optional. You can leave them out and pass one when submitting a
job, like any other `sbatch` flag:

```console
cluv submit rorqual --account=def-yourpi -- python main.py
```

### Set default job resources

Anything under `[tool.cluv.sbatch_args]` is passed to `sbatch` on every cluster (keys are `sbatch`
options without the `--`). The template only sets `requeue = true`, so that preempted jobs go back
in the queue.

Add the resources most of your jobs use, and override them per cluster when needed:

```toml title="pyproject.toml"
[tool.cluv.sbatch_args]
requeue = true
time = "4:00:00"
mem = "16G"
gpus = "1"

[tool.cluv.clusters.narval]
sbatch_args = { account = "def-yourpi", time = "12:00:00" }
```

Flags given on the command line always take precedence. See
[Configuring job submission](submit/config.md) for the full merge rules.

### Set environment variables

`[tool.cluv.env]` sets environment variables for the jobs. The defaults assume compute nodes have
no internet access, so `uv` and Weights & Biases run offline. The template overrides
them on clusters where compute nodes do have internet (Mila, Fir and Nibi):

```toml title="pyproject.toml"
[tool.cluv.env]
UV_OFFLINE = "1"
WANDB_MODE = "offline"

[tool.cluv.clusters.mila]
env = { UV_OFFLINE = "0", WANDB_MODE = "online" }
```

!!! note
    You can still use cluv on clusters whose compute nodes have no internet access.
    [`cluv sync`](../commands.md#cluv-sync) runs `uv sync` on the login nodes, which do have internet
    access. Your environment is therefore installed before the job starts, and the job only uses
    it offline.

### Choose where results and code go

On each cluster, cluv keeps your code and your results apart. The code is a git clone of your
project, by default in `$HOME`. Results can get large, so they're written to `$SCRATCH`, with a
symlink in your project to reach them. The defaults follow these cluster conventions, so you
usually don't need to change them:

- `results_path` (`$SCRATCH/logs/<project-name>` in the template): where job outputs are written
  on each cluster. `cluv sync` copies new results back from there. When you run cluv on your own
  machine, `[tool.cluv.local]` sets `$SCRATCH` to `$HOME/scratch` so the same path works locally.
- `results_symlink` (`logs` in the template): a symlink in your project that points to
  `results_path`, so you can browse results from the project folder.
- `project_dir` (by default, the same path relative to `$HOME` as on your machine): where the
  project is cloned on each cluster. Some clusters don't allow jobs to run from `$HOME` (e.g.
  Killarney, Trillium), so `cluv init` puts the project in `$SCRATCH/repos/<repo-name>` there.

```toml title="pyproject.toml"
[tool.cluv.clusters.trillium]
project_dir = "$SCRATCH/repos/my-project"
```

All of these can be set globally or per cluster. On each connected cluster, `cluv init` shows where
the project and the results go, and checks that `cluv sync` can create these folders.

!!! note
    `cluv sync` only copies back what's under `results_path`. By default, a job only writes its
    Slurm output there. If you want other results back on your machine (checkpoints, metrics,
    logs, ...), make your program write them under `results_path` too, ideally in the same per-job
    folder.

To fetch Slurm output without checkpoints or other run artifacts, save these rsync rules in
`logs-only.rules`.

```text
+ */
+ slurm-*.out
+ slurm-*.err
- *
```

```console
cluv sync mila --no-sync-datasets --results-rsync-filter logs-only.rules
```

To make this the default, add `results_rsync_filter = "logs-only.rules"` under
`[tool.cluv]` in `pyproject.toml`. Pass `--results-rsync-filter FILE` to use a
different rules file for a single sync.

### Configure dataset syncing (optional)

If your jobs need a dataset, `data_source` and `datasets_path` let `cluv sync` replicate it from
one cluster to all the others. See [Syncing datasets](syncing-datasets.md).

## Adapt the job scripts

`cluv init` creates two job scripts in `scripts/`. Both are plain `sbatch` scripts that run the
command you pass after `--` with `uv run`:

- **`job.sh`**: the default job script (set by `job_script_path`), used when you don't pass one to
  `cluv submit`. Runs directly from the synced project folder. Good for short and simple jobs that
  start quickly.
- **`safe_job.sh`**: clones the exact commit you submitted into `$SLURM_TMPDIR` before running, so
  a later `cluv sync` can't change the code under a job that is still queued.

Keep these two as simple references. When your jobs need something more specific (more resources,
modules, setup steps, ...), add a new job script rather than editing them. Make sure it forwards its
arguments to your program with `"$@"`, then pass it to `cluv submit` or make it the default:

```toml title="pyproject.toml"
[tool.cluv]
job_script_path = "scripts/train.sh"
```

Clusters often differ (GPU types, number of GPUs per node, available modules, ...), so you can
also set a different job script per cluster:

```toml title="pyproject.toml"
[tool.cluv.clusters.mila]
job_script_path = "scripts/job_mila.sh"

[tool.cluv.clusters.rorqual]
job_script_path = "scripts/job_rorqual.sh"
```

`cluv submit <cluster>` then picks the right script automatically. The
[ImageNet example](https://github.com/mila-iqia/cluv/tree/master/examples/imagenet) uses this to run
a multi-node, multi-GPU training on every cluster: it's a good place to start for your own scripts.

See [Writing a job script](submit/job-scripts.md) for the conventions cluv relies on.

## Commit and try it out

cluv deploys your project through git, so commit and push the files generated by `cluv init`.

```console
git add pyproject.toml scripts/
git commit -m "Add cluv config"
git push
```

Then connect to your clusters, sync the project and submit your first job:

```console
cluv login                         # Connect to every cluster (answer the 2FA prompts).
cluv sync                          # Clone the project and run `uv sync` on each cluster.
cluv submit mila -- python main.py # Submit a job.
cluv status                        # Follow the job.
cluv sync                          # Copy the results back into `logs/` (once the job is done).
```

!!! note
    `cluv submit` refuses to submit a job when your working directory has uncommitted changes
    (untracked files are ignored), so that every job can be traced back to the exact commit it ran
    with. Commit your changes first, or pass `--autocommit` to let cluv commit them for you.

## Next steps

- [ImageNet example](https://github.com/mila-iqia/cluv/tree/master/examples/imagenet): a
  complete multi-node, multi-GPU training project, ready to run on every cluster.
- [Configuring job submission](submit/config.md): merge rules, multiple job configurations,
  and what cluv injects into every job.
- [Racing clusters with `cluv submit first`](submit/racing-clusters.md).
- [Hydra launcher](../hydra-launcher.md): launch Hydra sweeps on remote clusters.
