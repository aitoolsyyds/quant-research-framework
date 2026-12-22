"""Exact accepted CS math with group-specific historical pools and unit gates."""
from pathlib import Path
import numpy as np
class MatrixRows:
 def __init__(self,matrices,pids,ordinal):self.matrices=matrices;self.index={p:i for i,p in enumerate(pids)};self.ordinal=ordinal
 def get(self,key,default=None):
  p,t=key
  if p not in self.index or t<0 or t>=self.ordinal.shape[1]:return default
  i=self.index[p]
  if self.ordinal[i,t]<0:return default
  return[None if not np.isfinite(self.matrices[f][i,t])else float(self.matrices[f][i,t])for f in ['open','high','low','close','volume']]

def calculate(g,c,routes,*,module,read_json,read_parquet,row,checked,READS):
 import pyarrow as pa,pyarrow.compute as pc
 receipt=read_json(g['C81_input']);p=checked(receipt['checkpoint'])
 with np.load(p,allow_pickle=False)as z:a={k:z[k]for k in z.files}
 pids=a['pids'].tolist();assert pids==receipt['pids'];dates=receipt['dates'];schedule=read_json(c['pool_schedule'])
 rawdates=c['time_policy']['source_dates'];cols=[dates.index(d)for d in rawdates];assert len(cols)==len(rawdates)
 if 'historical_pools'in schedule:pools=[schedule['historical_pools'].get(d,[])for d in rawdates]
 else:pools=[schedule['pools'][d]['eligible_native_ids']if d in schedule['pools']else[]for d in rawdates]
 union=set(p for pool in pools for p in pool);assert union<=set(pids)and len(pools[-1])==2590
 matrices={f:a[f][:,cols]for f in ['open','high','low','close','volume']};ordinal=a['ordinal'][:,cols];idx={p:i for i,p in enumerate(pids)}
 signal=c['time_policy']['signal'];clock_cap=__import__('datetime').datetime.fromisoformat(signal).timestamp()*1_000_000_000
 observed=a['ordinal']>=0;assert (a['assumed_available_ns'][observed]<=clock_cap).all()and(a['assumed_available_ns'][observed]>a['bar_close_ns'][observed]).all()
 if 'units'in c:
  unitrows=read_json(c['units']);unitmap={x['native_security_id']:x for x in unitrows};assert union<=set(unitmap)
  um=np.zeros(ordinal.shape,bool)
  for pid in union:
   u=unitmap[pid];um[idx[pid]]=[not u['explicit_unit_class']and(u['common_unit_start']is None or d>=u['common_unit_start'])for d in rawdates]
  for f in matrices:matrices[f]=np.where(um,matrices[f],np.nan)
  prod=module('_C81_CS_kernel',checked(g['operator'])).Production(matrices,pids,pools)
 else:
  table=read_parquet(c['input_unit_scaffold']);table=table.filter(pc.is_in(table['native_security_id'],value_set=pa.array(sorted(union),pa.int64())))
  units={}
  for u in table.to_pylist():
   day=str(u['date'])[:10]
   if day in rawdates:units[u['native_security_id'],rawdates.index(day)]=u['common_input_unit_ready']
  assert len(units)==len(union)*len(rawdates)
  prod=module('_C81_CS_kernel',checked(g['operator'])).Production(MatrixRows(matrices,pids,ordinal),pools,units)
 answer=prod.compute(len(rawdates)-1);out=[]
 READS.append(dict(path=str(p),file_bytes=p.stat().st_size,matrix_shape=list(a['close'].shape),selected_calendar_slots=len(cols),full_endpoint_pool=len(pools[-1])))
 for rt in routes:
  short=rt['_sid'].split(':')[-1];values=answer[short]
  assert set(values)==set(pools[-1])
  for pid in pools[-1]:
   value=values[pid];state='VALID'if value is not None else'INVALID'
   out.append(row(rt,dict(version=rt['project_version'],endpoint=c['time_policy']['endpoint'],score_at=signal),'SHARADAR:'+str(pid),value,state,()if value is not None else('BOUND_DEPENDENCY_OR_SOURCE_DOMAIN_INVALID',),signal,unit='bound Formulaic raw feature units; source-intrinsic ranks not portfolio score'))
 return out
