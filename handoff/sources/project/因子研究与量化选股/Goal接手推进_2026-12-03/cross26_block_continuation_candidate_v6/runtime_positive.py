"""Real native positive runtime contract only; no factor or pair imports."""
import json,sys,os
import runtime_binding as R
launch=[R.CANONICAL,'-B','-u',str(R.HERE/'runtime_positive.py')]
inv=dict(runtime_binding=R.pin(R.HERE.parent/'cross26_python_runtime_identity_probe_v1/RUNTIME_BINDING.json'),expected_runtime_argv=[R.ALIAS]+launch[1:])
actual=R.assert_runtime(launch,sys.orig_argv,inv)
print(json.dumps(dict(pid=os.getpid(),status='EXACT_PROBED_RUNTIME_ALIAS_AND_FULL_SUFFIX_PASSED',launch_argv=launch,runtime_argv=actual,identity=R.snapshot(),factor_calls=0,pair_reads=0),ensure_ascii=False))
