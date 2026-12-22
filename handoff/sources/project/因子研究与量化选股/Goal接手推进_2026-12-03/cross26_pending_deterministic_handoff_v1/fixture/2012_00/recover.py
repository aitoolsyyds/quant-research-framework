from pathlib import Path
import sys,json
sys.path.insert(0,'/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/Goal接手推进_2026-12-03/cross26_pending_deterministic_handoff_v1');import tests
assert sys.argv[1:]==['fixture','2012_00.entry_fixture'];print(json.dumps(tests.entry('2012_00')))
