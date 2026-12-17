#!/bin/bash
#
# Trillium's CPU nodes are allocated whole (192 cores per node), with all their memory: `--mem` is
# rejected, and jobs must last at least 15 minutes.
#
#SBATCH --nodes=1
#SBATCH --ntasks-per-node=1
#SBATCH --cpus-per-task=192
#SBATCH --time=0:15:00

# Clone the project at the submitted commit and run the command (see scripts/run.sh).
exec bash scripts/run.sh "$@"
