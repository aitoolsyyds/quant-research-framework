"""Prove one clean original runtime identity works while a second local load is refused."""
import json
import os
from pathlib import Path
import subprocess
import sys
from unittest.mock import patch

HERE=Path(__file__).resolve().parent
M=HERE/"managed_pair_candidate"
A=HERE/"adoption_candidate"
sys.path.insert(0,str(M))
from scope_preview import frozen
from contract import read_pin
from pair_parent import runtime

scope=frozen()
actual_control=read_pin(read_pin(scope["plans"]["monthly"])["control"])
package=actual_control["installed"]
_,identity,_=runtime(package)
expected=identity(os.getpid())
assert expected
try:
    runtime(package)
except ValueError as failure:
    assert "RUNTIME_MODULE_ALREADY_LOADED" in str(failure), str(failure)
    refused=str(failure)
else:
    raise AssertionError("Original protected runtime accepted a second load")
worker=A/"native_identity_readonly.py"
code='''import json,runpy,sys
from pathlib import Path
directory=Path(sys.argv[1])
sys.path.insert(0,str(directory))
import adopt
package=json.loads(sys.argv[2])
pid=sys.argv[3]
adopt.contract=lambda: [{"installed":package}]
path=directory/"native_identity_readonly.py"
sys.argv=[str(path),pid]
runpy.run_path(str(path),run_name="__main__")
'''
observed=subprocess.run([sys.executable,"-I","-B","-c",code,str(A),json.dumps(package),str(os.getpid())],
                        capture_output=True,text=True,timeout=15,check=False)
assert observed.returncode==0 and not observed.stderr,observed.stderr
found=json.loads(observed.stdout)
assert found["requested_pid"]==os.getpid() and found["identity"]==list(expected)
sys.path.insert(0,str(A))
import adopt
original_run = subprocess.run
def delegate(argv, **kwargs):
    assert Path(argv[-2])==worker
    return original_run([sys.executable,"-I","-B","-c",code,str(A),json.dumps(package),argv[-1]],**kwargs)
with patch.object(adopt.subprocess,"run",side_effect=delegate):
    wrapped = adopt.post_identity(os.getpid())
    assert type(wrapped) is tuple and wrapped==expected

print(json.dumps({"status":"PASS_ORIGINAL_CLEAN_IDENTITY_READER_WITH_LOADED_PARENT","original_second_load_refused":refused,
                  "clean_child_exit":observed.returncode,"clean_requested_pid":found["requested_pid"],
                  "original_clean_worker":str(worker),"private_contract_fixture":True,"wrapper_matches_original_tuple_identity":True,
                  "production_lock_opened":False,"production_started":False,"formal_written":False},indent=2))
