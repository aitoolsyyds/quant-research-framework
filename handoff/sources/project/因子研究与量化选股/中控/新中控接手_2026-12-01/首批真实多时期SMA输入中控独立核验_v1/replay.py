from pathlib import Path
from datetime import datetime
import json,hashlib,io,csv,sys,importlib.util,math,resource,collections
import numpy as np
import pyarrow as pa,pyarrow.parquet as pq
H=Path(__file__).resolve().parent;ROOT=Path.cwd();NUM=ROOT/'因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';CTL=H.parent
scope=json.loads((H/'scope.json').read_text())
def loadpin(pin):
 raw=Path(pin['path']).read_bytes();assert len(raw)==pin['bytes'] and hashlib.sha256(raw).hexdigest()==pin['sha256'];return raw
m=json.loads(loadpin(scope['manifest']));a=json.loads(loadpin(scope['prep_authority']));assert m['origin']=='REAL'and m['native_ids']==[108994,109026,109426]and m['rows']==747
sources=a['read_sources'];rec=json.loads(loadpin(sources['matrix_receipt']));pools=json.loads(loadpin(sources['pool_schedule']))['historical_pools'];calendar=list(csv.DictReader(io.StringIO(loadpin(sources['public_calendar']).decode())));units={r['native_security_id']:r for r in json.loads(loadpin(sources['exact_unit_metadata']))};snapshot=json.loads(loadpin(sources['source_cache_manifest']))
ids=sorted((set(pools['2020-12-23'])&set(pools['2020-12-24'])&set(rec['pids']))-{107345,108317,108939})[:3];assert ids==m['native_ids']
assert all(set(ids)<=set(pools[d])for d in ['2020-12-23','2020-12-24','2020-12-28'])
assert rec['dates']==[r['session_date']for r in calendar]
for signal in m['signals']:
 cal=next(x for x in calendar if x['session_date']==signal['observation_cutoff']);assert datetime.fromisoformat(cal['assumed_available_at'])==datetime.fromisoformat(signal['signal_at'])
stage=NUM.parent/'阶段5顺序数据验收/A_阶段5统一入口收尾_v1/reader.py';sys.path.insert(0,str(stage.parent));sp=importlib.util.spec_from_file_location('ROOT_REAL_INPUT_STAGE5',stage);mod=importlib.util.module_from_spec(sp);sp.loader.exec_module(mod);rd=mod.Stage5Reader();approval=CTL/'阶段5总体中控验收_v1.json';gd=rd.read_for_use('TALIB::SMA','inReal',purpose='stage6_numeric_validation',**rd.guard_identity(),binding={'fields':['stocks.close']},stage5_approval={'path':str(approval),'sha256':hashlib.sha256(approval.read_bytes()).hexdigest()});assert gd.allowed
stats=dict(source_file_bytes=0,memory_archive_read_bytes=0,packet_file_bytes=0,source_file_opens=0)
class Buffer(io.BytesIO):
 def read(self,n=-1):
  b=super().read(n);stats['memory_archive_read_bytes']+=len(b);assert sum(stats[k]for k in ['source_file_bytes','memory_archive_read_bytes','packet_file_bytes'])<=scope['budget']['logical_total_bytes_cap'];return b
raw=loadpin(sources['prepared_matrix']);stats['source_file_bytes']=len(raw);stats['source_file_opens']=1
with np.load(Buffer(raw),allow_pickle=False)as z:arr={name:z[name]for name in scope['arrays']}
assert arr['pids'].tolist()==rec['pids'];rr=[rec['pids'].index(i)for i in ids];cc=[i for i,d in enumerate(rec['dates'])if d<='2020-12-24'];assert len(cc)==249
small={k:v[np.ix_(rr,cc)]for k,v in arr.items()if k!='pids'};small['pids']=np.array(ids,dtype=np.int64);np.savez(H/'independent_matrix_projection.npz',**small);del arr,raw
packet=loadpin(m['packet']);stats['packet_file_bytes']=len(packet);table=pq.read_table(pa.BufferReader(packet));rows=table.to_pylist();assert len(rows)==747 and table.schema.names==m['columns'];assert table['close'].null_count==0
cal249=calendar[:249];comparisons=0;counts={};seen=set()
for i,pid in enumerate(ids):
 count=collections.Counter()
 for j,cal in enumerate(cal249):
  row=rows[i*249+j];key=pid,cal['session_date'];assert key not in seen;seen.add(key)
  v=float(small['close'][i,j]);ord=int(small['ordinal'][i,j]);q=int(small['field_issue_mask'][i,j]);observed=ord>=0
  bar=datetime.fromisoformat(cal['close']);avail=datetime.fromisoformat(cal['assumed_available_at']);ready=not units[pid]['explicit_unit_class'] and(units[pid]['common_unit_start']is None or cal['session_date']>=units[pid]['common_unit_start'])
  if observed:
   assert int(bar.timestamp())*10**9==int(small['bar_close_ns'][i,j])and int(avail.timestamp())*10**9==int(small['assumed_available_ns'][i,j]);count['observed']+=1
  else:
   assert int(small['bar_close_ns'][i,j])==int(small['assumed_available_ns'][i,j])==-1 and q==2**32-1 and math.isnan(v);count['absent']+=1
  reason='ABSENT_PREPARED_MATRIX_SLOT_RAW_REASON_UNRESOLVED'if not observed else'COMMON_INPUT_UNIT_RULE_REJECT'if not ready else'PREPARED_SOURCE_CLOSE_QUALITY_MASK_REJECT_RAW_REASON_UNRESOLVED'if q&776 else'PREPARED_CLOSE_NONFINITE_OR_DOMAIN_FILTERED_RAW_REASON_UNRESOLVED'if not math.isfinite(v)or v<=0 else'VALID_PREPARED_CLOSE'
  expected=dict(security_id='SHARADAR:'+str(pid),native_class_id=pid,date=cal['session_date'],close=v,field_issue_mask=q,source_parquet_physical_ordinal=ord if observed else None,bar_close_at=bar,assumed_available_at=avail,actual_published_at=None,snapshot_id=snapshot['source_snapshot_id'],source_file_reference=snapshot['source_file_id'],unit_ready=ready,reason=reason)
  for f,val in expected.items():
   actual=row[f]
   if f=='date':assert actual.isoformat()==val
   elif f=='close':assert math.isnan(val)and math.isnan(actual)or val==actual
   else:assert val==actual,(pid,j,f)
   comparisons+=1
  count[reason]+=1;count['prepared_NaN']+=int(math.isnan(v))
 counts[str(pid)]=dict(count)
assert counts==m['counts'];windows=[]
for signal in m['signals']:
 for pid in ids:
  eligible=[r for r in rows if r['native_class_id']==pid and r['date'].isoformat()<=signal['observation_cutoff']][-30:];assert len(eligible)==30
  assert all(r['assumed_available_at']<=datetime.fromisoformat(signal['signal_at'])for r in eligible)
  windows.append(dict(id=pid,period=signal['period_id'],calendar_bars=len(eligible),valid_bars=sum(r['reason']=='VALID_PREPARED_CLOSE'for r in eligible)))
assert comparisons==9711 and stats['source_file_bytes']+stats['packet_file_bytes']<=scope['budget']['file_bytes_cap']
assert resource.getrusage(resource.RUSAGE_SELF).ru_maxrss<=scope['budget']['RSS_cap']
assert hashlib.sha256(Path(scope['manifest']['path']).read_bytes()).hexdigest()==scope['manifest']['sha256']
result=dict(status='PASS_CONTROLLER_INDEPENDENT_747_CELL_INPUT_MATCH_NOT_FACTOR',scalar_checks=comparisons,keys=len(seen),counts=counts,windows=windows,io=stats,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,stage5=gd.code,origin='REAL',original_source_reads=0,source_cache64_reopens=0,new_factor_outputs=0,actual_published_at_all_NULL=True,preparedNaN_notrawSOURCE_NULL=True)
(H/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps(result,ensure_ascii=False))
