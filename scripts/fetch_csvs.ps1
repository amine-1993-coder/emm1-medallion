# Clone E-MM1 without the large files, then pull only the CSVs in scope.
# Usage (PowerShell):  .\scripts\fetch_csvs.ps1 [-Dest .\data] [-Ranks 1,2,3]
param([string]$Dest = ".\data", [int[]]$Ranks = @(1,2,3))
$ErrorActionPreference = "Stop"
New-Item -ItemType Directory -Force -Path $Dest | Out-Null
Set-Location $Dest
if (-not (Test-Path "E-MM1")) {
  $env:GIT_LFS_SKIP_SMUDGE = "1"
  git clone https://github.com/encord-team/E-MM1.git
  Remove-Item Env:\GIT_LFS_SKIP_SMUDGE
}
Set-Location E-MM1
git lfs install --local
$inc = @(
  "datasets/e-mm1_100m/infos/text.csv", "datasets/e-mm1_100m/infos/image.csv", "datasets/e-mm1_100m/infos/points.csv",
  "datasets/e-mm1_1m/triplets.csv", "datasets/e-mm1_1m/annotation_mapping.csv",
  "datasets/e-mm1_1m/infos/text.csv", "datasets/e-mm1_1m/infos/image.csv", "datasets/e-mm1_1m/infos/points.csv"
) + ($Ranks | ForEach-Object { "datasets/e-mm1_100m/nn_$_/data_groups.csv" })
$incStr = $inc -join ","
git lfs pull --include="$incStr"
Get-ChildItem -Recurse -Filter *.csv datasets | Where-Object { $_.Length -gt 1024 } | Select-Object FullName, Length
