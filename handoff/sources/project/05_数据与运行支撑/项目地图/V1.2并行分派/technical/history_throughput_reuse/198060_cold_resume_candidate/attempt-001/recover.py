import sys
sys.path.insert(0, '/Users/LOCAL_USER/Documents/项目/量化研究/05_数据与运行支撑/项目地图/V1.2并行分派/technical/history_throughput_reuse/198060_cold_resume_candidate')
from managed import worker
worker(*sys.argv[1:])
