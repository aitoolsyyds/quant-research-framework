#!/bin/bash
set -eu
root=$(pwd -P)
here="$root/05_数据与运行支撑/项目地图/V1.2并行分派/monthly/checkpoint_recovery_54_2019/supplemental_numeric_independent"
[[ $# -eq 1 && $1 =~ ^[A-Za-z0-9][A-Za-z0-9_-]*$ && -f "$here/verify.py" ]]
label=$1
set -o noclobber
log="$here/$label.log"
exit_note="$here/$label.exit.json"
[[ ! -e "$here/$label" && ! -e "$log" && ! -e "$exit_note" ]]
rc=0
export TZ=Australia/Melbourne OPENBLAS_NUM_THREADS=2 OMP_NUM_THREADS=2 MKL_NUM_THREADS=2
"$root/.venv-qlib/bin/python" -B -u "$here/verify.py" "$label" > "$log" 2>&1 &
pid=$!
wait "$pid" || rc=$?
printf '{"pid":%d,"exit":%d}\n' "$pid" "$rc" > "$exit_note"
cat "$log"
exit "$rc"
