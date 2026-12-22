"""Artificial export-helper counterexample. No STCtrajectory/input is run."""
from pathlib import Path
from fractions import Fraction as F
import importlib.util,json,sys
sys.dont_write_bytecode=True
H=Path(__file__).resolve().parent;p=H.parent/'B_阶段6统一调用_v3/stc_adapter.py';s=importlib.util.spec_from_file_location('_a21_stc_export_only',p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m)
S=1<<256;A=F(1,10**12);R=F(1,10**10);rad=((A+R)*S).__floor__()
class ArtificialBox:
 bits=256
 def fractions(self):return F(S-rad,S),F(S+rad,S)
 def record(self):return dict(lo=str(S-rad),hi=str(S+rad),scale_power2=256,input_is_artificial=True)
b=ArtificialBox();value,status,proof=m.endpoint(dict(state='CERTIFIED',outputs=[b],first_branches=[],certificates=[]));l,u=b.fractions();err=abs(F.from_float(value)-l);tol=A+R*abs(l)
r=dict(status='PUBLIC_EXPORT_BOUNDARY_COUNTEREXAMPLE_ONLY',helper_status=status,value=value,exceeds_true_endpoint_relative_tolerance=err>tol,error=str(err),endpoint_tolerance=str(tol),artificial_interval=b.record(),production_STC_reachability_proved=False,fixed_accepted_STC_values_impact='NOT_TESTED_NOT_ASSERTED',old_payload_reads=0,source_kind='publichelper standalonecall, notfactor/oracle')
assert status=='CERTIFIED_RATIONAL_TARGET'and err>tol;(H/'public_export_probe.json').write_text(json.dumps(r,indent=2)+'\n');print('CONFIRMED helper midpoint-vs-endpoint boundary; no actualSTC impactclaim')
