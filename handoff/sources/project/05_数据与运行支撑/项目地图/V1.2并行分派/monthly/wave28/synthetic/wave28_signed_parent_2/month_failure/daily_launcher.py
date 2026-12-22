import runpy
m=runpy.run_path('/Users/LOCAL_USER/Documents/项目/量化研究/05_数据与运行支撑/项目地图/V1.2并行分派/monthly/wave28/test_signed_pair.py')
from pathlib import Path
import sys
p=Path(sys.argv[sys.argv.index('--slot')+1])
assert m['pin'](p)['sha256']==sys.argv[sys.argv.index('--slot-sha256')+1]
sys.exit(m['branch'](Path('/Users/LOCAL_USER/Documents/项目/量化研究/05_数据与运行支撑/项目地图/V1.2并行分派/monthly/wave28/synthetic/wave28_signed_parent_2/month_failure'),'daily',p))
