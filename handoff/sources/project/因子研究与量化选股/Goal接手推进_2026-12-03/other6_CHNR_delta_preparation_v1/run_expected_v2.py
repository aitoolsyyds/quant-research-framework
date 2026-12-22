from pathlib import Path
import importlib.util,sys,inspect
H=Path(__file__).resolve().parent;G=H.parent
s=importlib.util.spec_from_file_location('_CHNR_original_expected_v2_supervisor',G/'fiscal_partial_recovery/supervise.py');m=importlib.util.module_from_spec(s);sys.modules[s.name]=m;s.loader.exec_module(m);text=inspect.getsource(m.phase)
for old,new in [("cap=(3 if kind=='compute' else 2)*(1<<30)",'cap=1<<30'),("str(HERE/'recover.py')","str(HERE/'recover_expected_v2.py')")]:assert text.count(old)==1;text=text.replace(old,new)
ns=vars(m)|dict(HERE=H);exec(compile(text,str(m.__file__)+':original_expected_v2_same_budget','exec'),ns);ns['phase']('other6.CHNR.2010','expected_v2')
