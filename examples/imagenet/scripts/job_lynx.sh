#!/bin/bash
# Lynx: 1 of the 8 B200 GPUs (180GB of VRAM) of a node. The Lynx docs don't give the cores or RAM per
# node, so these per-GPU shares are conservative: raise them once you know the node layout.
# The partition is temporarily set until it is automatically set by the cluster.
#SBATCH --partition=gpubase_bynode_b3
#SBATCH --nodes=1
#SBATCH --ntasks-per-node=1
#SBATCH --gpus-per-node=b200:1
#SBATCH --cpus-per-task=8
#SBATCH --mem-per-gpu=64G

# `cluv submit` runs `sbatch --chdir=<project dir>`, so the job starts in this project's
# folder on the cluster, and the rest of the work is shared with the other clusters:
exec bash scripts/train.sh "$@"
