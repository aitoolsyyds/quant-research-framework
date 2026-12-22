"""Actual metadata/Stage5 preflight and non-executable source/scope negatives, data0."""
from pathlib import Path
from copy import deepcopy
from unittest.mock import patch
import io,builtins,json
import sys
sys.path.insert(0,'/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/B_阶段6统一调用_v8_1')
from api import H,Registry,calculate_batch
from prepared_real import C,metadata_preflight,active_worker
ROOT_QA=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/中控/新中控接手_2026-12-01/首批真实多时期SMA输入中控独立核验_v1/real_v8_1');F=ROOT_QA/"metadata";F.mkdir(parents=True,exist_ok=True);r=Registry();route=r.routes('TALIB::SMA')[0];call=r.call('TALIB::SMA',source_version=C['source_version'],project_version=C['project_version'],input_basis=C['input_basis'],parameters=C['source_parameters']);scope=deepcopy(C['scope']);execution=dict(artifact_root=str(ROOT_QA/'runs'),resume=False,real_authorization=C['authority']);attempts=[];checks=[]
packet=Path(C['packet']['path']).resolve();matrix=Path(H.parent/'B_阶段6统一调用_v2/C81_input/input.npz').resolve();orig_io=io.open;orig_open=builtins.open

def watched(fn):
 def op(file,*args,**kw):
  if isinstance(file,(str,bytes,Path)):
   p=Path(file).resolve()
   if p==packet or p==matrix or 'C_全命名空间2020共享行情缓存_v1/parts/'in str(p):attempts.append(str(p));raise RuntimeError('PRIVATE_DATA_BEFORE_PREFLIGHT')
  return fn(file,*args,**kw)
 return op
with patch.object(io,'open',watched(orig_io)),patch.object(builtins,'open',watched(orig_open)):
 result=metadata_preflight([call],scope,C['input_manifest'],execution,r);assert result[5]['actual_stage5_code'];w=active_worker();assert Path(w.__file__).resolve()==(H/'worker.py').resolve();fixture=w.row(dict(_sid='TALIB::SMA',_source_version=C['source_version'],project_version=C['project_version'],parameters=C['source_parameters'],_input_manifest_sha256='ARTIFICIAL_METADATA_FIXTURE',route_id=C['route_id']),dict(version='ARTIFICIAL_METADATA_ROW',period='20201223',period_convention='YYYYMMDD',score_at='2020-12-24T18:00:00+00:00'),'ARTIFICIAL:MODULE_ORIGIN',None,'METADATA_ONLY');assert fixture['period_convention']=='YYYYMMDD';checks.append(dict(test='active_worker_origin_and_daily_period_ARTIFICIAL_METADATA_ROW',status='PASS',worker_file=w.__file__,data_opens=0));checks.append(dict(test='actual_REAL_authority_scope_Stage5_preflight',status='PASS',data_opens=0,guard=result[5]))
 for field,bad in [('source_id','FORMULAIC101:029'),('project_version','OLD'),('source_version','OLD'),('purpose','effects'),('parameters',{'optInTimePeriod':14})]:
  q=deepcopy(call);q[field]=bad
  try:calculate_batch([q],scope=scope,input_manifest=C['input_manifest'],execution=execution,registry=r)
  except (ValueError,AssertionError)as e:checks.append(dict(test='call_'+field,status='PASS',error=str(e),data_opens=len(attempts)))
  else:raise AssertionError('UNEXPECTED_ACCEPT_'+field)
 for label,mutate in [('fractional_native_ID',lambda s:s['native_ids'].__setitem__(0,108994.5)),('integral_float_native_ID',lambda s:s['native_ids'].__setitem__(0,108994.0)),('bool_native_ID',lambda s:s['native_ids'].__setitem__(0,True)),('naive_clock',lambda s:s['signals'][0].update(signal_at='2020-12-24T18:00:00')),('early_clock',lambda s:s['signals'][0].update(signal_at='2020-12-24T17:59:59+00:00')),('wrong_daily_period',lambda s:s['signals'][0].update(period_id='202012')),('wrong_unit',lambda s:s.update(input_price_basis='MILLION_USD_NOMINAL')),('monthly_frequency',lambda s:s.update(score_frequency='monthly'))]:
  sc=deepcopy(scope);mutate(sc)
  try:calculate_batch([call],scope=sc,input_manifest=C['input_manifest'],execution=execution,registry=r)
  except (ValueError,AssertionError)as e:checks.append(dict(test=label,status='PASS',error=str(e),data_opens=len(attempts)))
  else:raise AssertionError('UNEXPECTED_SCOPE_ACCEPT_'+label)
 for label,change in [('unapproved_output',dict(artifact_root=str(H.parents[3]/'UNAPPROVED_REAL_OUTPUT'))),('missing_auth',dict(real_authorization=None)),('fake_auth',dict(real_authorization={**C['authority'],'sha256':'0'*64}))]:
  ex={**execution,**change}
  try:calculate_batch([call],scope=scope,input_manifest=C['input_manifest'],execution=ex,registry=r)
  except (ValueError,AssertionError)as e:checks.append(dict(test=label,status='PASS',error=str(e),data_opens=len(attempts)))
  else:raise AssertionError('UNEXPECTED_EXEC_ACCEPT_'+label)
 # Root-owned exact approved output path is a metadata-positive test, no writes.
 ex={**execution,'artifact_root':str(Path(C['independent_QA_root'])/'new_REAL_SMA_numeric_API_QA')};metadata_preflight([call],scope,C['input_manifest'],ex,r);checks.append(dict(test='actual_pinned_controller_REAL_QA_root',status='PASS_METADATA_ONLY',writes=0,data_opens=0))
 assert not attempts
(F/'result.json').write_text(json.dumps(dict(status='PASS_REAL_METADATA_PREFLIGHT_DATA0',checks=checks,private_data_opens=0,factor_outputs=0,authority=C['authority']),ensure_ascii=False,indent=2)+'\n');print('PASS_REAL_PREFLIGHT',len(checks))
