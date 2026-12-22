#!/bin/zsh
set -euo pipefail
HERE=${0:A:h}
mkdir -p "$HERE/运行结果"
exec "$HERE/.venv/bin/snakemake" --snakefile "$HERE/Snakefile" --directory "$HERE/运行结果" --cores 1 --scheduler greedy --rerun-incomplete --config mode=batch
