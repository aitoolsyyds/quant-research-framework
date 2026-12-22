from pathlib import Path
from types import FunctionType
import sys
import api
HERE=Path(__file__).resolve().parent
OLD=api.load(api.V1/'recover.py','_frozen_v1_recursive_scope_entry')
def main():
 f=FunctionType(OLD.main.__code__,vars(OLD)|dict(HERE=HERE,api=api),OLD.main.__name__,OLD.main.__defaults__,OLD.main.__closure__);return f()
if __name__=='__main__':main()
