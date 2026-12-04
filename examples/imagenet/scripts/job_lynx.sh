#!/bin/bash
# Lynx: 1 of the 8 B200 GPUs (180GB of VRAM) of a node. The Lynx docs don't give the cores or RAM per
# node, so these per-GPU shares are conservative: raise them once you know the node layout.
# Note: compute nodes on Lynx don't have internet access, so the virtualenv has to have been created
# by `cluv sync` on the login node first. Jobs can run for at most 24h.
#SBATCH --nodes=1
#SBATCH --ntasks-per-node=1
#SBATCH --gpus-per-node=b200:1
#SBATCH --cpus-per-task=8
#SBATCH --mem-per-gpu=64G

# `cluv submit` runs `sbatch --chdir=<project dir>`, so the job starts in this project's
# folder on the cluster, and the rest of the work is shared with the other clusters:
exec bash scripts/train.sh "$@"
