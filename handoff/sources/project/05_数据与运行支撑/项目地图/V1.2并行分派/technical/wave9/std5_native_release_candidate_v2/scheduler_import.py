"""Use process identity from the installed original supervisor."""
import sys
from common import INSTALLED
sys.path.insert(0,str(INSTALLED/"scheduler_v2"))
from processes import process_identity
