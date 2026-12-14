#!/usr/bin/env bash
# Clone E-MM1 without the large files, then pull only the CSVs in scope.
# Usage: scripts/fetch_csvs.sh [dest=./data] [ranks="1 2 3"]
set -euo pipefail
DEST=${1:-./data}; RANKS=${2:-"1 2 3"}
mkdir -p "$DEST" && cd "$DEST"
[ -d E-MM1 ] || GIT_LFS_SKIP_SMUDGE=1 git clone https://github.com/encord-team/E-MM1.git
cd E-MM1
INC="datasets/e-mm1_100m/infos/text.csv,datasets/e-mm1_100m/infos/image.csv,datasets/e-mm1_100m/infos/points.csv"
INC="$INC,datasets/e-mm1_1m/triplets.csv,datasets/e-mm1_1m/annotation_mapping.csv"
INC="$INC,datasets/e-mm1_1m/infos/text.csv,datasets/e-mm1_1m/infos/image.csv,datasets/e-mm1_1m/infos/points.csv"
for k in $RANKS; do INC="$INC,datasets/e-mm1_100m/nn_$k/data_groups.csv"; done
git lfs pull --include="$INC"
