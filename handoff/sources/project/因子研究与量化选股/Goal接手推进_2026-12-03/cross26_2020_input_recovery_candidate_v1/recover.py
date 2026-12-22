import sys,json
from entry import dispatch
assert len(sys.argv)==3
print(json.dumps(dispatch(*sys.argv[1:])))
