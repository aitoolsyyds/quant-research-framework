from pathlib import Path
import sys,json
sys.path.insert(0,str(Path(__file__).resolve().parents[1]));from independent import main
assert sys.argv[1:]==['check','reference_pool.binary_invariance.independent_v1']
print(json.dumps(main()))
