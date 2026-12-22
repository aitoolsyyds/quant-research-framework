import sys,json
assert sys.argv[1:]==['check','cross26.44.2010.stream_v3']
from check_entry import check
print(json.dumps(check(),ensure_ascii=False))
