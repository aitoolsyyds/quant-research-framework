from pathlib import Path
import importlib.util,sys,inspect,os,json
H=Path(__file__).resolve().parent;G=H.parent
s=importlib.util.spec_from_file_location('_chnr_original_phase',G/'fiscal_partial_recovery/supervise.py');m=importlib.util.module_from_spec(s);sys.modules[s.name]=m;s.loader.exec_module(m);text=inspect.getsource(m.phase);assert text.count("cap=(3 if kind=='compute' else 2)*(1<<30)")==1;text=text.replace("cap=(3 if kind=='compute' else 2)*(1<<30)",'cap=1<<30');ns=vars(m)|dict(HERE=H);exec(compile(text,str(m.__file__)+':original_singleGiB_input_gate192','exec'),ns)
(H/'STARTED.json').write_text(json.dumps(dict(pid=os.getpid(),identity=m.process_identity(os.getpid()),kind='INDEPENDENT489869_SOURCE_READBACK_NO_FORMULA')))
assert (G/'momvol_CHNR_fullstate_candidate_v2/TERMINAL.json').exists()
ns['phase']('momvol.CHNR.full489869.readback','check')
