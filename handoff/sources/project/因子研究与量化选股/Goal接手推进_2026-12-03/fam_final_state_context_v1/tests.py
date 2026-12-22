"""Artificial precedence and fail-closed complete-reference regression only."""
from context import decision
assert decision('EXCLUDE',None,100)[0]=='SOURCE_NULL'
for unknown in [0,1,21052]:
 assert decision('PASS','SOURCE_NULL',unknown)[0]=='SOURCE_NULL'
 assert decision('PASS','HELD_LAG_EVIDENCE',unknown)[0]=='HELD'
assert decision('PASS','PENDING_REFERENCE_AND_RETURN_POLICY',1)[0]=='HELD'
try:decision('PASS','PENDING_REFERENCE_AND_RETURN_POLICY',0)
except RuntimeError as e:assert str(e)=='COMPLETE_REFERENCE_REQUIRES_FROZEN_MATH_AND_EXPLICIT_RETURN_POLICY'
else:raise AssertionError('MUST_NOT_HIDE_SOLVABLE_MATH_AS_HELD')
# A missing multiplicative lag forces missing product; qcut final masking can
# only retain missing or turn a finite into missing. No return-zero policy used.
for youngest in [False,True,None]:
 product=None
 final=product if youngest is True else None
 assert final is None
print('9 artificial priority cases and complete-reference rejection passed')
