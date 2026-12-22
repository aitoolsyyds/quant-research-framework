"""Exact original-supervisor child protocol; produce is deliberately absent."""
import sys
assert len(sys.argv)==3 and sys.argv[2]=='chnr.type.extra.independent.sourcecheck.v3'
if sys.argv[1]=='test':
 from tests import main
elif sys.argv[1]=='check':
 from verify import run as main
else:raise ValueError('NO_PRODUCE_OR_OTHER_PHASE_IN_V3')
main()
