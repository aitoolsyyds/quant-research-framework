from pathlib import Path
import sys,json
sys.path.insert(0,'/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/Goal接手推进_2026-12-03/cross26_2011_failed_fullcheck_readback_v1');import fixture
assert sys.argv[1:]==['fixture','2011_03.entry_fixture'];print(json.dumps(fixture.entry('2011_03')))
