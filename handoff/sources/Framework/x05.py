import sys,unittest,hashlib
from pathlib import Path
os=Path(__file__).resolve().parents[4]/'project/Investment_OS_2.0'
sys.path[:0]=[str(os),str(os/'tests')]
def guard(k,v):
    if k.startswith(('socket.','subprocess.','os.system','sqlite3.connect')) or k=='open' and v[2]&3:
        raise RuntimeError(k)
sys.addaudithook(guard)
for name in ['tests/test_execution_fills.py','domains/execution/fills.py','domains/execution/orders.py']:
    print(name,hashlib.sha256((os/name).read_bytes()).hexdigest())
suite=unittest.defaultTestLoader.loadTestsFromNames(['test_execution_fills.FillTests.test_X05_'+k for k in ('ok','error','acceptance')])
result=unittest.TextTestRunner(verbosity=2).run(suite)
assert result.wasSuccessful() and result.testsRun==3 and not result.skipped
