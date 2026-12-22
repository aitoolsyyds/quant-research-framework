"""Registered source/math/project lanes on already validated in-memory prices."""
from native import C,call
from oracle import series
from stable_project import endpoint,hilbert_decimal_parity,VERSIONS

def stable_series(sid,values):
 c=C[sid];name=c['name'];beg=c['lookback']
 if name not in VERSIONS:return None
 if name=='ht_phasor':return hilbert_decimal_parity(values)
 return[endpoint(name,values[:i+1],c['parameters'])for i in range(beg,len(values))]

def evaluate(sid,values):
 c=C[sid];beg,source=call(sid,values);ob,reference=series(c['name'],values,c['parameters'],c['lookback'],c['kind']);assert beg==ob==c['lookback']and len(source)==len(reference);project=stable_series(sid,values)
 if project is not None:assert len(project)==len(source)
 return{'source_begin':beg,'source':source,'reference80':reference,'project':project,'project_version':VERSIONS.get(c['name']),'source_identity':sid}
