#!/bin/zsh
set -eu
cd "${0:A:h}"
PY="/Library/Frameworks/Python.framework/Versions/3.12/bin/python3"
exec "$PY" -IB tools/quant_results_volume.py --output '/Volumes/量化研究数据/计算结果/.临时计算' -- "$PY" -IB '05_数据与运行支撑/Investment_OS_2.0/launch.py' "$@"
