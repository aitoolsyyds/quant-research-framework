from pathlib import Path
import importlib.util,sys,inspect,json,os
H=Path(__file__).resolve().parent;G=H.parent
s=importlib.util.spec_from_file_location('_CHNR_daily6_original_supervisor',G/'fiscal_partial_recovery/supervise.py');m=importlib.util.module_from_spec(s);sys.modules[s.name]=m;s.loader.exec_module(m);text=inspect.getsource(m.phase);assert text.count("cap=(3 if kind=='compute' else 2)*(1<<30)")==1;text=text.replace("cap=(3 if kind=='compute' else 2)*(1<<30)",'cap=1<<30');ns=vars(m)|dict(HERE=H);exec(compile(text,str(m.__file__)+':original_daily6_1GiB_oracle_pilot','exec'),ns)
(H/'PILOT_STARTED.json').write_text(json.dumps(dict(pid=os.getpid(),identity=m.process_identity(os.getpid()),year=2010,scope='ONLY_CHNR_DELTA_INDEPENDENT_ORACLE_NOT_PRODUCTION')))
try:
 for phase in ['projection','expected']:ns['phase']('other6.CHNR.2010',phase)
 (H/'PILOT_TERMINAL.json').write_text(json.dumps(dict(status='2010_CHNR_72_PROJECTION_AND_INDEPENDENT_EXPECTED_NATIVE0_NOT_PRODUCTION',formal_credit=0)))
except BaseException as e:(H/'PILOT_FAILED.json').write_text(json.dumps(dict(error=repr(e),no_auto_retry=True)));raise
