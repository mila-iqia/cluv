# Picking the earliest cluster with `cluv submit first`

[`cluv submit`](../../commands.md#cluv-submit) normally takes a single cluster name. Pass `first`
instead, and cluv asks **every cluster you're connected to** when the job would start, then
submits it only to the cluster where it would start the earliest:

```console
cluv submit first scripts/job.sh -- python main.py --lr 0.01
```

Queue times vary a lot between clusters (and between allocations on the same cluster) depending on
who else is using them right now. If you don't especially care *where* a job runs, `cluv submit
first` lets cluv figure out which cluster happens to be least busy at that moment.

## Which clusters are considered

`first` considers every cluster you currently have an active SSH connection to (see [`cluv
login`](../../commands.md#cluv-login)), plus the cluster you're running from if you're already on
one. It does **not** connect to clusters you haven't logged into, and it skips [disabled
clusters](../../commands.md#cluv-disable).

```console
cluv login mila narval      # connect to the clusters you want considered
cluv submit first job.sh    # compares mila and narval
```

A cluster with more than one job configuration (a list of `sbatch_args`, see ["Multiple job
configurations on the same cluster"](config.md#multiple-job-configurations-on-the-same-cluster))
contributes one candidate per configuration. `cluv submit first` and a per-cluster `sbatch_args`
list compose, so a `cluv submit first` with two clusters that each have two configurations
compares four candidates.

## How it works

1. cluv builds a submission for every connected cluster (and every job configuration on each), and
syncs the project to all of them.
2. Each submission is run with
[`sbatch --test-only`](https://slurm.schedmd.com/sbatch.html#OPT_test-only), which validates the
job and estimates when it would start, without queuing it. A submission that Slurm rejects is
dropped.
3. cluv submits only the one that would start the earliest, with that estimate as its Slurm
comment. If you set a `comment` in `sbatch_args`, the estimate is appended to it, after a `; `.
A `#SBATCH --comment` line in the job script is replaced by the estimate.

The comment has the format `cluv estimated start: <YYYY-MM-DDTHH:MM:SS>Z`, with `unknown` in place of the
time when Slurm gave no estimate. The time is always in
UTC, as the trailing `Z` says, whatever the timezone of the cluster or of your machine (unlike the
table below, which shows it in your local timezone). Read it back with
`squeue --me --format="%i %k"` or `scontrol show job <job_id>`:

```console
$ squeue --me --format="%i %k"
JOBID COMMENT
4522 cluv estimated start: 2026-12-09T15:02:00Z
```

A live table tracks every candidate :

```console
$ cluv submit first scripts/job.sh -- python main.py --lr 0.01
                                         Submitting jobs...
┏━━━━━━━━━┳━━━━━━━━┳━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┓
┃ Cluster ┃ Job ID ┃ Status    ┃ Estimated start             ┃ Command                                 ┃
┡━━━━━━━━━╇━━━━━━━━╇━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┩
│ mila    │ -      │ SKIPPED   │ 2026-12-09 14:30            │ bash --login -c '(...) --gpus=1 --      │
│         │        │           │ (in 3h06m)                  │ python main.py'                         │
├─────────┼────────┼───────────┼─────────────────────────────┼─────────────────────────────────────────┤
│ narval  │ 4522   │ SUBMITTED │ 2026-12-09 10:02            │ bash --login -c '(...) --gpus=1 --      │
│         │        │           │ (now)                       │ python main.py'                         │
└─────────┴────────┴───────────┴─────────────────────────────┴─────────────────────────────────────────┘
Successfully submitted job 4522 on cluster narval.
```

The estimated start times are shown in your local timezone (cluv has `sbatch` print them in UTC,
so that clusters in different timezones can be compared). Once the job is submitted, cluv reports
which cluster it landed on (`narval` here) exactly as it would for a normal single-cluster
submission. You can then use `cluv sync` to fetch results from that cluster, once the job is done.

!!! note
      The start time is only Slurm's estimate at submission time: it changes as other jobs finish
      early or new jobs with a higher priority arrive. A candidate whose start time can't be read
      from the `sbatch --test-only` output is only used if no other candidate has one.

## Scripting against the result

With `--parsable`, cluv prints only `<cluster>:<job_id>` for the submitted job (instead of
just `<job_id>` for a single-cluster submission), and suppresses everything else:

```console
$ cluv submit first scripts/job.sh --parsable -- python main.py
narval:1234
```
