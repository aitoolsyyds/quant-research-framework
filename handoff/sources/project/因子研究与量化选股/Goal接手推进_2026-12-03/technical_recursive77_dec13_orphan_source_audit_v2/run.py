from pathlib import Path
import importlib.util,sys,inspect
H=Path(__file__).resolve().parent;G=H.parent
s=importlib.util.spec_from_file_location('_dec13_original_supervisor',G/'fiscal_partial_recovery/supervise.py');m=importlib.util.module_from_spec(s);sys.modules[s.name]=m;s.loader.exec_module(m)
text=inspect.getsource(m.phase);assert text.count("cap=(3 if kind=='compute' else 2)*(1<<30)")==1;text=text.replace("cap=(3 if kind=='compute' else 2)*(1<<30)",'cap=1<<30');ns=vars(m)|dict(HERE=H);exec(compile(text,str(m.__file__)+':same_phase_1GiB','exec'),ns);ns['phase']('dec13.orphan77.audit','check')
