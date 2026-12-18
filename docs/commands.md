# Commands

## cluv

A tool to sync UV-based Python projects across HPC clusters.

**Usage**
```console
cluv <command> [options]
```

**Commands**

**[`cluv init`](#cluv-init)**
:   Initialize a project.

**[`cluv login`](#cluv-login)**
:   Establish SSH connections to clusters.

**[`cluv sync`](#cluv-sync)**
:   Sync your project on clusters.

**[`cluv submit`](#cluv-submit)**
:   Submit a job to clusters.

**[`cluv clean`](#cluv-clean)**
:   Remove run results from clusters once they're gone locally.

**[`cluv status`](#cluv-status)**
:   Show the status of clusters and jobs.

**[`cluv disable`](#cluv-disable)**
:   Temporarily skip a cluster in other commands.

**[`cluv enable`](#cluv-enable)**
:   Re-enable a previously disabled cluster.

**[`cluv run`](#cluv-run)**
:   Run a command on a specific cluster.

**[`cluv sh`](#cluv-sh)**
:   Run a raw shell command on every connected cluster.

**Options**

Available for all commands.

`-h`, `--help`
:   Show the help message for the command and exit.


`-v`, `--verbose`
:   Increase logging verbosity. Can be repeated: `-v` shows info-level logs, `-vv` (or more)
    shows debug-level logs. Defaults to warning-level logs only.

`-q`, `--quiet`
:   Disable command output. Has no effect on `cluv status`. With `cluv init`, also skips the
    questions and uses the default answers.


---

## [`cluv init`](#cluv-init)

Initialize a cluv project.

If the project already have a `pyproject.toml` file, it will add a `[tool.cluv]` section to the file.
If not, it will create one with [`uv init`](https://docs.astral.sh/uv/reference/cli/#uv-init) and
add a `[tool.cluv]` section.

To write the `[tool.cluv]` section, `cluv init` asks a few questions:

- **Whether you have access to the Mila cluster.** If so, the Mila cluster is selected by default.
- **The clusters to use.** The other clusters that have a `Host` entry in your `~/.ssh/config` are
  selected by default. The clusters you don't select are also added to the config, commented out.
  Each cluster in the config has a link to its documentation (`cluster_link`).
- **Your Slurm accounts on the selected clusters**, except the Mila cluster, where jobs usually
  don't need an account. One question covers the clusters of the same kind (DRAC or PAICE) with
  the same pre-filled accounts. If you have access to the Mila cluster, the answers are pre-filled
  with the accounts of Mila members, which you can change or complete. Narval then gets its own
  question, since the accounts of Mila members are different on Narval.
- **Where to put the job results and the project** on the clusters (`results_path` and
  `project_dir`). The question about the project shows its default path: the same as on your
  machine, relative to `$HOME`. Some clusters can't run jobs from `$HOME` (Killarney, Trillium):
  there, the project goes in `$SCRATCH/repos/<repo-name>`, unless your answer is a path in
  `$SCRATCH`. When you select these clusters, a note before the question says so.
- **The datasets to copy to all the clusters**, if any (`data_source` and `datasets_path`).

With `--quiet`, or when the input isn't a terminal, `cluv init` asks no question and uses the
default answers.

Also tries to add a `scripts/` directory with template job scripts and a `logs/` symlink to the
`results_path` (`$SCRATCH/logs/<project_name>` by default), and checks that the job scripts of the
config (`job_script_path`) exist.

Finally, `cluv init` checks each cluster of the config, and shows the results in a frame for each
cluster: ✔ for what works, ! for a warning and ✘ for a problem, with how to fix it. It checks that:

- The cluster has an entry in your `~/.ssh/config`. If not, run
  [`mila init`](troubleshooting.md#setting-up-ssh-access-to-all-clusters) to add it, or see the
  `cluster_link` of the cluster to get access to it.
- The SSH entry of the cluster has `ControlMaster`, `ControlPath` and `ControlPersist`. With these
  options, the cluv commands use the connection that [`cluv login`](#cluv-login) opens, so you only
  go through 2FA once. If not, `cluv init` shows the lines to add. `mila init` also adds them, for
  the Mila, DRAC and PAICE clusters.
- The cluster isn't disabled with [`cluv disable`](#cluv-disable).
- cluv can connect to the cluster.
- The cluster has
  [SSH access to GitHub](troubleshooting.md#setting-up-ssh-access-to-github-from-the-clusters), to
  clone your project.
- You have a Slurm account on the cluster (without one, Slurm refuses your jobs), and the accounts
  of the config are yours. When you have other accounts on the cluster, `cluv init` suggests a
  `sbatch_args` line with all your accounts.
- The folders of the project, of the results and of the datasets (`project_dir`, `results_path`
  and `datasets_path`) exist on the cluster, or `cluv sync` can create them. The paths can't use
  variables that the cluster doesn't define. On the cluster of the `data_source`, the datasets to
  copy have to exist.

The last four checks run on the cluster. If some clusters aren't connected yet, `cluv init` asks
whether to connect to them now, with a 2FA prompt for each cluster, like
[`cluv login`](#cluv-login). With `--quiet`, or when the input isn't a terminal, it only checks the
clusters that are already connected. A cluster has 60 seconds to answer these checks. When a
cluster doesn't answer in time, for example because one of its file systems is down, `cluv init`
stops its checks and shows a warning.

It also suggests the SSH options that keep idle connections open (`ServerAliveInterval`). Run
`cluv init` again at any time to check your setup: it only adds what is missing.

Default project structure after [`cluv init`](#cluv-init) (if the project didn't already exist):
```
my_project/
├── README.md
├── logs -> $SCRATCH/logs/<project_name>   # symlink to cluster logs at `results_path`
├── pyproject.toml        # includes [tool.cluv] config
├── scripts/
│   ├── job.sh            # default Slurm job script (resources for most clusters)
│   ├── job_<cluster>.sh  # job scripts of the clusters that allocate whole nodes
│   └── run.sh            # shared body: runs the submitted commit from $SLURM_TMPDIR
└── src/
    └── my_project/
        └── __init__.py
```

**Usage**
```console
cluv init [path]
```

**Arguments**

`path`
:   The path to use for the project. Defaults to the current working directory.

---

## [`cluv login`](#cluv-login)

Create an SSH connection with the clusters. Reuse existing connections when possible.

Run this command before any command that requires a live connection (submit, sync, ...).

!!! tip
    If you don't have a SSH config to connect to the clusters, consider using [milatools](https://github.com/mila-iqia/milatools) to generate your config.

**Usage**
```console
cluv login [clusters]
```

**Arguments**

`clusters`
:   The clusters to connect to. If not specified, will connect to all clusters in the config. Unreachable clusters will be skipped.

---

## [`cluv sync`](#cluv-sync)

Synchronize the current project across clusters.

This pushes local git commits, then on each remote cluster: clones the project (if needed),
fetches and checks out the current commit, runs `uv sync`, and fetches back any new results
via `rsync`.

To reduce package compilation load on login nodes, the remote `uv sync` runs with `MAX_JOBS=1`
on the `mila` and `tamia` SSH hosts and `MAX_JOBS=6` on all other hosts.

Optionally also pushes/pulls datasets, see the ["Syncing datasets across clusters"](guides/syncing-datasets.md) guide.

**Usage**
```console
cluv sync [clusters] [--sync-datasets | --no-sync-datasets] [--fetch-results | --no-fetch-results] [--extra <extra>... | --all-extras] [--no-extra <extra>...]
```

**Arguments**

`clusters`
:   One or more cluster hostnames to synchronize with (space-separated).
    If omitted, synchronizes with every cluster you currently have an active SSH connection to (see [`cluv login`](#cluv-login)).

**Options**

`--sync-datasets`, `--no-sync-datasets`
:   Push/pull datasets from `data_source` to each cluster as part of the sync.
    Requires `data_source` to be set in the config. Enabled by default.

`--extra <extra>`, `--all-extras`, `--no-extra <extra>`
:   Adjust the [`extras`](guides/submit/config.md#config-fields-used-by-cluv-submit) of the config
    for this sync only: `--extra` adds an extra and can be repeated, `--all-extras` installs them
    all, and `--no-extra` removes one, e.g. `--all-extras --no-extra sim`. `--extra` and
    `--all-extras` cannot be combined. `uv sync` removes the extras that aren't requested, so the
    next sync without these flags runs `uv sync` again, even on an unchanged commit. Dependency
    groups need no flag: list them in `default-groups` under `[tool.uv]`
    (e.g. `default-groups = ["embed"]`), and every `uv sync` installs them, in the jobs too.

`--fetch-results`, `--no-fetch-results`
:   Fetch each cluster's results back to this machine. Enabled by default. Use
    `--no-fetch-results` when the results are large or slow to read.

---

## [`cluv submit`](#cluv-submit)

Submit a Slurm job on a remote cluster.

Enforces a clean git working tree, syncs the project to the target cluster (equivalent to running
[`cluv sync`](#cluv-sync)), then runs `sbatch` on the remote, merging the global and per-cluster
arguments from the config with the args from the command line.

If tracked files have uncommitted changes, `cluv submit` lists them and exits with code 1. With
`--quiet` or `--parsable`, the list still appears, on stderr. Untracked files (that `.gitignore`
doesn't ignore) don't block the submission, but they don't reach the cluster: `cluv submit` lists
them in a warning. Commit the ones that your job needs, and add the others to `.gitignore`.

See the ["Configuring job submission"](guides/submit/config.md) guide for more information.

**Usage**
```console
cluv submit <cluster> [<job.sh>] [options] [sbatch-args...] [-- program-args...]
```

**Arguments**

`cluster`
:   The cluster to submit the job on. Can be set to `first` to [submit the job to the cluster
    where it would start the earliest](guides/submit/racing-clusters.md): cluv asks every cluster
    when the job would start with `sbatch --test-only`, and only submits it to the earliest one.
    The same happens when the target cluster has
    [more than one job configuration](guides/submit/config.md#multiple-job-configurations-on-the-same-cluster)
    configured: only the configuration that would start the earliest is submitted.
    If every submission fails (or is rejected by `sbatch --test-only`), `cluv submit` exits with code 1.

`job.sh`
:   Path to the sbatch job script, relative to the project root. Defaults to the job script
    configured at `job_script_path` for the target cluster.

`sbatch-args` / `program-args`
:   Any arguments before `--` are forwarded as flags to `sbatch`. Arguments after `--` are passed to the job script itself.

**Options**

`--autocommit`
:   Automatically create a local commit with the tracked changes before submitting, instead of failing when the working tree is dirty.
    Untracked files are not committed.

`--chunking`
:   Split the submitted job into an array of smaller consecutive jobs ("chunks"), based on the requested time.
    Before using this option, make sure that checkpointing is implemented in your code so it can be restarted at any step.
    Default size of a chunk is 3 hours. For example, a job of 12h will be split into 4 jobs of 3h.

`--sync-datasets`, `--no-sync-datasets`
:   Whether the sync that precedes the submission should also replicate `data_source` to the
    cluster's `datasets_path`. Enabled by default. Use `--no-sync-datasets` when the data is already
    on the cluster, or when a separate `cluv sync` is already replicating it.

`--fetch-results`, `--no-fetch-results`
:   Whether the sync that precedes the submission should also fetch the cluster's results back to
    this machine, as `cluv sync` does. Enabled by default. Use `--no-fetch-results` to submit
    sooner when the results are large or slow to read, and fetch them later with `cluv sync`.

`--extra <extra>`, `--all-extras`, `--no-extra <extra>`
:   Adjust the `extras` of the config for this submission, as in [`cluv sync`](#cluv-sync): in the
    `uv sync` of the sync that precedes the submission, and in the `uv sync` that `scripts/run.sh`
    runs in the job. The job gets the resulting extras, those of the config included, in the
    `CLUV_UV_SYNC_ARGS` environment variable, separated by commas (e.g. `--extra,embed`).
    `cluv submit` keeps `--extra` for itself: to use the `--extra` option of `sbatch`, write
    `#SBATCH --extra=...` in the job script, or `extra = "..."` in the
    [`sbatch_args`](guides/submit/config.md#config-fields-used-by-cluv-submit) of the config.

`--vram=<amount>`
:   The amount of GPU memory your job needs, for example `--vram=10GB`. One job is submitted for
    each GPU type of the cluster that has at least that much VRAM, and only the one that
    `sbatch --test-only` says would start the earliest is submitted.

    This makes single-GPU jobs start much sooner on the clusters that have
    [MIG](https://docs.alliancecan.ca/wiki/Multi-Instance_GPU) slices (Fir, Rorqual, Narval, ...),
    since those slices are usually idle and are never allocated unless you ask for them explicitly:

    ```console
    cluv submit rorqual scripts/job.sh --gpus=1 --vram=10GB
    ```

    On Rorqual, this compares a `1g.10gb` slice, a `2g.20gb` slice, a `3g.40gb` slice and a full
    H100. When a GPU model is already requested (e.g. `--gpus=h100:1`), only that
    model and its MIG slices are considered.

    The GPU types (and how much VRAM they have) are read from `sinfo` on the cluster and cached for
    a week, so new GPU models and MIG profiles are picked up automatically.

    This option is ignored for jobs that ask for more than one GPU, since MIG slices can only be
    used one at a time.

`--parsable`
:   Print only the job ID (or `<cluster>:<job_id>` when `cluster` is `first`) on stdout, for use in
    scripts. Everything else (logs, the live jobs table) is silenced, as with `--quiet`.

---

## [`cluv clean`](#cluv-clean)

Remove run result directories from remote clusters that have been deleted from the local
results dir.

Only considers clusters that have been synced at least once. A remote run
directory is only deleted if it has no local counterpart *and* it already existed at the time of
that last sync; brand-new remote runs that were never fetched locally are left alone. Clusters
that have never been synced are skipped with a warning.

See the ["Cleaning up run results on the clusters"](guides/cleaning-runs.md) guide for more information.

**Usage**
```console
cluv clean [clusters] [-f | --force] [--dry-run]
```

**Arguments**

`clusters`
:   One or more cluster hostnames to clean. If omitted, cleans every cluster you currently have an
    active SSH connection to and that has been synced before.

**Options**

`-f`, `--force`
:   Skip the confirmation prompt.

`--dry-run`
:   Show what would be deleted, without deleting anything.

---

## [`cluv status`](#cluv-status)

Show the status of clusters and jobs.

The `clusters` table shows each cluster's live GPU availability and storage usage, along with
counts of your running/pending/failed/completed cluv jobs on that cluster.

The `jobs` table shows jobs submitted with [`cluv submit`](#cluv-submit) (from the local job cache),
enriched with live Slurm status, wait time, and elapsed time.

Requires an active connection (see [`cluv login`](#cluv-login)) to fetch live data for a cluster;
otherwise it is shown as disconnected.

The tables fill in as the clusters answer: the row of a cluster, and the rows of its jobs, appear
as soon as that cluster answers, without waiting for the other clusters. A spinner marks the rows
that are still waiting for an answer.

If a cluster does not answer within 60 seconds (for example during maintenance), `cluv status`
shows it as `No answer` and does not ask it for its jobs. It also prints what to try:
`cluv disable <cluster> 1d` to skip the cluster for now, or `ssh -O exit <cluster>` followed by
`cluv login <cluster>` to reset its connection.

**Usage**
```console
cluv status [table] [options]
```

**Arguments**

`table`
:   Which table to display in the status output. Can be one of `jobs`, `clusters`, or `all`. Defaults to `all`.

**Options**

`--all-jobs`
:   Show all jobs instead of only the 10 most recent. By default, only the 10 most recent jobs are shown.

---

## [`cluv disable`](#cluv-disable)

Temporarily skip a cluster in other commands (`sync`, `submit`, `clean`, ...) without removing it
from the config.

Disabled clusters are recorded locally and are skipped automatically whenever no explicit cluster
list is given to another command. Re-enable with [`cluv enable`](#cluv-enable), or let the period
expire.

**Usage**
```console
cluv disable <cluster> [period]
```

**Arguments**

`cluster`
:   The cluster hostname to disable.

`period`
:   How long to disable the cluster for. Accepts an integer (days), a Slurm-style `HH:MM:SS` / `D-HH:MM:SS` string,
    or suffixed values like `2h`, `1d 6h`. Omit to disable indefinitely, until [`cluv enable`](#cluv-enable) is run.

---

## [`cluv enable`](#cluv-enable)

Re-enable a previously disabled cluster with [`cluv disable`](#cluv-disable).

**Usage**
```console
cluv enable <cluster>
```

**Arguments**

`cluster`
:   The cluster hostname to re-enable.

---

## [`cluv run`](#cluv-run)

Run a command in the synced project on a cluster.

Similar in spirit to `uv run`, but syncs the project to the target cluster first (equivalent to
[`cluv sync`](#cluv-sync)) and then runs the command there via `uv run`.

**Usage**
```console
cluv run [--sync-datasets | --no-sync-datasets] [--fetch-results | --no-fetch-results] [--extra <extra>... | --all-extras] [--no-extra <extra>...] <cluster> <command>
```

**Arguments**

`cluster`
:   The cluster to run the command on.

`command`
:   The command to run, along with any of its arguments.

**Options**

`--sync-datasets`, `--no-sync-datasets`, `--fetch-results`, `--no-fetch-results`, `--extra <extra>`, `--all-extras`, `--no-extra <extra>`
:   Same as in [`cluv sync`](#cluv-sync), for the sync that precedes the command. They go before
    `<cluster>`: everything after it is the command.

---

## [`cluv sh`](#cluv-sh)

Run a raw shell command on every cluster you currently have an active SSH connection to, via
[`clush`](https://clustershell.readthedocs.io/). If run from a cluster (i.e. inside a job or on a
login node), also runs the command locally first.

Unlike [`cluv run`](#cluv-run), this does not sync the project or wrap the command in `uv run` —
it just runs the given command as-is. It also never tries to connect to clusters you aren't
already connected to, so it never triggers a 2FA prompt.

**Usage**
```console
cluv sh <command...>
```

**Arguments**

`command`
:   The command to run, along with any of its arguments.
