import sys,json
from prove import main
assert sys.argv[1:]==['check','reference_pool.binary_invariance.proof_v1']
print(json.dumps(main()))
