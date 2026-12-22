"""Thin exact phase entry required by the original native supervisor."""
import sys
assert len(sys.argv)==3 and sys.argv[2]=='chnr.type.evidence.isolated.qualification'
if sys.argv[1]=='test':
 from tests import main
elif sys.argv[1]=='produce':
 from build import run as main
elif sys.argv[1]=='check':
 from check import run as main
else:raise ValueError('UNRECOGNIZED_CANDIDATE_PHASE')
main()
