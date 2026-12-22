"""Exact original supervisor child protocol, qualification/data metadata only."""
import sys
from common import TASK
assert len(sys.argv)==3 and sys.argv[2]==TASK
if sys.argv[1]=='test':
 from tests import main
elif sys.argv[1]=='produce':
 from materialize import run as main
elif sys.argv[1]=='check':
 from check_materialized import run as main
else:raise ValueError('UNKNOWN_QUALIFICATION_MATERIALIZATION_PHASE')
main()
