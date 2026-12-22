from pathlib import Path
import sys
sys.path.insert(0, '/Users/LOCAL_USER/Documents/项目/量化研究/05_数据与运行支撑/项目地图/V1.2并行分派/technical/history_throughput_reuse/188808_bucket08_cold_resume_candidate')
from run_original import worker
worker(Path('/Users/LOCAL_USER/Documents/项目/量化研究/05_数据与运行支撑/项目地图/V1.2并行分派/technical/history_throughput_reuse/188808_bucket08_cold_resume_candidate/attempt-001'), *sys.argv[1:])
