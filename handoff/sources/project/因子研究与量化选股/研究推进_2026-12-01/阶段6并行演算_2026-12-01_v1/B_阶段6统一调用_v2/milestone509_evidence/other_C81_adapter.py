"""Remaining exact C81 ABIs. Reuse source kernels and real packet type, never ArtificialPacket."""
from pathlib import Path
from datetime import datetime
import math,sys,json,numpy as np

def close_grid(c,read_parquet):
 packet=c.get('packet',c.get('inputs',{}).get('packet'));rows=read_parquet(packet).to_pylist();assert len(rows)==2268
 out={}
 for pid in [107345,108317,108939]:
  rr=sorted([x for x in rows if x['native_security_id']==pid],key=lambda x:x['session_date']);assert len(rr)==756
  assert str(rr[0]['session_date'])[:10]=='2018-01-02'and str(rr[-1]['session_date'])[:10]=='2020-12-31'
  clean=[]
  for x in rr:
   assert x['origin']=='REAL'and x['published_at']is None and x['available_at']is None
   valid=x['source_observation_present']and x['field_issue_mask']is not None and not(int(x['field_issue_mask'])&776)and x['close']is not None and math.isfinite(x['close'])and x['close']>0
   if x['source_observation_present']:assert x['parquet_physical_ordinal']is not None
   clean.append(float(x['close'])if valid else None)
  out[pid]=(rr,clean)
 return out

def calculate(g,c,routes,*,module,read_json,read_parquet,row,checked,READS,NUM):
 kind=g['kind'];out=[]
 if kind in ['close_series','rsqr']:
  op=module('_C81_series_kernel',checked(g['operator']));grids=close_grid(c,read_parquet)
  for pid,(rr,values)in grids.items():
   signal=rr[-1]['assumed_available_at'];signal=signal.isoformat();cfg=dict(version='REGISTERED_SOURCE_KERNEL_FIXEDCASE',endpoint='2020-12-31',score_at=signal)
   for rt in routes:
    args=rt['C81_variant']['literal_call_recipe']['literal_arguments']
    if kind=='rsqr':result=op.point(values,**args);value=result['raw'];state='PROJECT_NUMERIC_FINITE'if value is not None else'PROJECT_UNDEFINED';reasons=()if value is not None else(result['reason'],)
    else:
     series=op.qlib_series(args['variant'],values)if'variant'in args else op.formulaic_series(args['sid'],values);value=series[-1];state='SOURCE_FINITE'if value is not None else'UNDEFINED_OR_MISSING_SOURCE_RESULT';reasons=()if value is not None else(state,)
    out.append(row(rt,cfg,'SHARADAR:'+str(pid),value,state,reasons,signal,unit='exact source expression units; bound fixedsnapshot split-adjusted price, not score'))
  return out
 if kind=='qlib26':
  native=module('_C81_Q26_native',checked(g['native_operator']));stable=module('_C81_WVMA_project',checked(g['stable_operator']));rows=read_parquet(c['packet']).to_pylist();dates=c['source_window']if isinstance(c.get('source_window'),list)else None
  # Exact2020 prefix is part of the source contract; keep every declared calendar slot.
  units={(x['native_security_id'],x['date']):x['known_ordinary_unit_ready']for x in read_json(c['unit_metadata'])};fields=['open','high','low','close','volume'];signal=c['signal'];cfg=dict(version='C81_QLIB26_BOUND',endpoint=c['endpoint'],score_at=signal)
  for pid in c['native_ids']:
   rr=sorted([x for x in rows if x['native_security_id']==pid and'2020-01-02'<=str(x['session_date'])[:10]<='2020-12-31'],key=lambda x:x['session_date']);assert len(rr)==253
   inputs={f:[]for f in fields}
   for x in rr:
    day=str(x['session_date'])[:10];assert x['origin']=='REAL'and x['published_at']is None and x['available_at']is None
    if x['source_observation_present']:assert x['assumed_available_at']<=datetime.fromisoformat(signal)and x['bar_close_at']==x['calendar_bar_close_at']and x['assumed_available_at']==x['calendar_assumed_available_at']
    for i,f in enumerate(fields):
     v=x[f];mask=256|512|(1<<i)|(128 if f in ['open','high','low']else 0);valid=x['source_observation_present']and x['field_issue_mask']is not None and not(int(x['field_issue_mask'])&mask)and v is not None and math.isfinite(v)and(v>=0 if f=='volume'else v>0)and units[pid,day]
     inputs[f].append(float(v)if valid else None)
   for rt in routes:
    args=rt['C81_variant']['literal_call_recipe']['literal_arguments']
    if rt['_sid']=='QLIB::WVMA':series=stable.evaluate(inputs,args['window']);left=args['window']
    else:series,left=native.evaluate(inputs=inputs,**args)
    value=series[-1];usedfields=[f.split('.')[1]for b in rt['role_bindings']for f in b['actual_fields']];missing=sum(inputs[f][i]is None for f in usedfields for i in range(max(0,len(rr)-left-1),len(rr)));gap=rt['_sid']in ['QLIB::IMAX','QLIB::IMIN','QLIB::IMXD']and missing>0
    state='SOURCE_UNDEFINED_OR_MISSING'if value is None else'FINITE_SOURCE_ARGEXTREMA_WITH_GAP_INTERPRETATION_HELD'if gap else'FINITE_NUMERIC_CASE'
    out.append(row(rt,cfg,'SHARADAR:'+str(pid),value,state,()if state=='FINITE_NUMERIC_CASE'else(state,),signal,unit='bound source expression units; WVMA explicit stable project, raw not score'))
  return out
 if kind=='quick3':
  root=NUM/'C_Qlib_Formulaic计算实现_v2';sys.path.insert(0,str(root));sys.modules.pop('dispatcher',None);op=module('dispatcher',root/'dispatcher.py');real=module('_C81_REAL_packet_type',root/'real_rank.py');calc=op.Calculator()
  rows=read_parquet(c['packet']).to_pylist();assert len(rows)==15;byid={pid:sorted([x for x in rows if x['native_security_id']==pid],key=lambda x:x['session_date'])for pid in [107345,108317,108939]}
  for rt in routes:
   request=calc.request(rt['_sid']);fields=[f.split('.')[1]for f in request.fields];prepared=[]
   for pid,rr in byid.items():
    assert[str(x['session_date'])[:10]for x in rr]==c['dates']
    for x in rr:
     assert x['origin']=='REAL'and x['published_at']is None and x['available_at']is None;valid={}
     for f in fields:
      i=['open','high','low','close','volume'].index(f);mask=256|512|(1<<i)|(128 if f in ['open','high','low']else 0);v=x[f];valid[f]=x['source_observation_present']and not(int(x['field_issue_mask'])&mask)and v is not None and math.isfinite(v)and(v>=0 if f=='volume'else v>0)and x['assumed_available_at']<=x['score_at'];assert valid[f]==x[f+'_usable']
     prepared.append(dict(origin='REAL',security_id='SHARADAR:'+str(pid),session_date=str(x['session_date'])[:10],snapshot=x['source_snapshot_id'],bar_close_at=x['calendar_bar_close_at'].isoformat(),assumed_available_at=x['calendar_assumed_available_at'].isoformat(),values={f:x[f]for f in fields},valid=valid))
   rr=byid[107345];packet=real.RealRankWindow(tuple(prepared),tuple(c['dates']),tuple(x['calendar_bar_close_at'].isoformat()for x in rr),tuple(x['calendar_assumed_available_at'].isoformat()for x in rr),tuple('SHARADAR:'+str(p)for p in byid),'sharadar-full-history-2026-12-01-fixed-snapshot','legacy-first-strictly-next-XNAS-session-close-v1-assumption',calc.policy['price_unit'],calc.policy['volume_unit'])
   for result in calc._calculate_bound(request,packet,5):
    if result['period_id']!=c['endpoint']:continue
    cfg=dict(version=rt['project_version'],endpoint=c['endpoint'],score_at=result['signal_available_at']);out.append(row(rt,cfg,result['security_id'],result['raw'],result['validity'],()if result['reason']is None else(result['reason'],),result['signal_available_at'],unit='source expression units; exact REAL packet ABI'))
  return out
 if kind=='cross018':
  cp=read_json(g['checkpoint_interface']);p=checked(cp['checkpoint'])
  with np.load(p,allow_pickle=False)as z:o=z['O'];cl=z['CL'];pids=z['pids'].tolist()
  assert o.shape==cl.shape==(2590,201);op=module('_C81_root_order',checked(g['operator']));expressions={}
  for i,pid in enumerate(pids):expressions[pid]=op.component018(o[i,-10:],cl[i,-10:])if np.isfinite(o[i,-10:]).all()and np.isfinite(cl[i,-10:]).all()else None
  answer,bounds,proof=op.rank018(expressions);signal=cp['time']['score_at'];READS.append(dict(path=str(p),file_bytes=p.stat().st_size,shape=list(o.shape),full_pool=len(pids),rank_proof=proof))
  for rt in routes:
   for pid in pids:
    value=answer[pid];out.append(row(rt,dict(version=rt['project_version'],endpoint=cp['source_dates'][-1],score_at=signal),'SHARADAR:'+str(pid),value,'VALID'if value is not None else'INVALID',()if value is not None else('BOUND_DEPENDENCY_OR_CORRELATION_UNDEFINED',),signal,unit='dimensionless negative exact-root cross-sectional rank'))
  return out
 if kind=='cross033':
  receipt=read_json(g['C81_input']);pool=read_json(c['expected_pool']);p=checked(receipt['checkpoint'])
  with np.load(p,allow_pickle=False)as z:o=z['open'];cl=z['close'];pids=z['pids'].tolist();ordinal=z['ordinal']
  ix={p:i for i,p in enumerate(pids)};components=[]
  for pid in pool['native_ids']:
   i=ix[pid];a=float(o[i,-1]);b=float(cl[i,-1]);valid=math.isfinite(a)and math.isfinite(b);components.append(dict(security_id='SHARADAR:'+str(pid),open=a if math.isfinite(a)else None,close=b if math.isfinite(b)else None,input_ready=valid,invalid_reason=None if valid else'BOUND_NO_BAR_OR_FIELD_QUALITY_DOMAIN_INVALID'))
  op=module('_C81_exact_ratio_rank',checked(g['operator']));answer=op.calculate(components,pool['expected_security_ids']);signal=pool['signal_available_at'];READS.append(dict(path=str(p),file_bytes=p.stat().st_size,endpoint_pool=len(components)))
  for rt in routes:
   for x in answer:out.append(row(rt,dict(version=rt['project_version'],endpoint=pool['source_date'],score_at=signal),x['security_id'],x['raw_rank'],x['value_status'],()if x['missing_reason']is None else(x['missing_reason'],),signal,unit='dimensionless cross-sectional average rank over valid full-pool components'))
  return out
 raise ValueError('C81_UNBOUND_ABI:'+kind)
