"""Exercise the actual A69 per-native guard with no quote values."""
from types import SimpleNamespace
import os
from qa import import_frozen_thin

class PassedGate(Exception):
    pass

class Calendar:
    def __init__(self,n):
        self.n=n
    def __len__(self):
        return self.n
    def __iter__(self):
        raise PassedGate


def main():
    thin=import_frozen_thin()
    reader=thin.Inputs()
    engine=reader.import_member('_b66_a69_actual_context_guard',thin.A69,'supply.py')
    limits=[]
    for rows,days in [(7401,1),(0,7401),(0,0),(0,7400)]:
        try:
            engine.Engine.prepared(SimpleNamespace(),800008,range(rows),Calendar(days),None,None)
        except ValueError as ex:
            assert (rows,days)!=(0,7400) and 'A69_PER_NATIVE_CONTEXT_LIMIT' in str(ex)
            limits.append([rows,days,'rejected'])
        except PassedGate:
            assert (rows,days)==(0,7400)
            limits.append([rows,days,'guard_passed_before_iteration'])
        else:
            raise AssertionError('missing boundary result')
    print('native context guard',os.getpid(),limits,flush=True)

if __name__=='__main__':main()
