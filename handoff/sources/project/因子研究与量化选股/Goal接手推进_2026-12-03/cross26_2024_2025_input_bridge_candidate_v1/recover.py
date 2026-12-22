import sys,json
from bridge import dispatch
assert len(sys.argv)==3
print(json.dumps(dispatch(*sys.argv[1:]),ensure_ascii=False))
