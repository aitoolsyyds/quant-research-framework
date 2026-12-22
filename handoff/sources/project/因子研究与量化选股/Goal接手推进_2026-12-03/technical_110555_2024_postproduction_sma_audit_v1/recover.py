import sys,json
from audit import expected,compare
assert sys.argv[1:]in [['expected','extra_sma.expected'],['check','extra_sma.check']]
result=expected()if sys.argv[1]=='expected'else compare()
print(json.dumps(result))
