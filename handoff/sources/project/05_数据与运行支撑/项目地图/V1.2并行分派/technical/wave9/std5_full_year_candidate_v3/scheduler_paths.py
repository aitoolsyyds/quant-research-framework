"""Load the immutable installed scheduler's lease and process helpers."""
import sys

from common import SCHEDULER

sys.path.insert(0,str(SCHEDULER.parent))
from pipeline import inherited_production_lease, checked_receipt
from processes import process_identity
