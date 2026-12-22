from resource_gate import *
assert allowed(1,[1600]*3,15<<30,2<<30,40<<30)
for args in [(2,[1]*3,0,2<<30,50<<30),(1,[1651]*3,0,2<<30,50<<30),(1,[1]*3,17<<30,2<<30,50<<30),(1,[1]*3,0,2<<30,39<<30),(1,[],0,2<<30,50<<30)]:assert not allowed(*args)
print('RESOURCE_GATE_POSITIVE_AND_FIVE_NEGATIVE_CASES_PASS_NO_FORMULA')
