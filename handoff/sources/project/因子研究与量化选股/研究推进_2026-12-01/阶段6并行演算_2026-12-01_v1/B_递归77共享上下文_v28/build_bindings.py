from pathlib import Path
import json,hashlib,collections
H=Path(__file__).resolve().parent;N=H.parent

def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def main():
 batch=next(x for x in json.loads((N/'A_统一引擎全范围接口审查_v21/batch_source_ids.json').read_text())['batches']if x['batch'].startswith('S03'));assert len(set(batch['source_ids']))==77
 registry=json.loads((N/'B_阶段6统一调用_v20/registry.json').read_text());records={};groups={};pins={}
 def add(r):
  if Path(r['path']).name=='dependency_windows.json':raise ValueError('FORBIDDEN_OLD_WINDOW_BODY')
  pins[r['path']]=r
 for sid in batch['source_ids']:
  rec=registry['records'][sid];routes=rec['routes'];stable=[r for r in routes if r.get('primary_lane')in['stable_project_raw','project_exact','project_raw']];r=dict((stable or routes)[0]);r['_sid']=sid;r['_source_version']=rec['source_version'];r['_input_manifest_sha256']='ARTIFICIAL_DECLARED_PREFIX_NOT_REAL_INPUT'
  g=r['group'];kind='HT_FULL_STATE'if g=='HT_MAMA_SHARED_FULL_STATE_V19'else'STC_CERTIFIED'if g=='STC_rational_unity'else'RSI_C'if g=='rsi_real'else'TECHNICAL_PREFIX'
  if kind=='TECHNICAL_PREFIX':
   e=r['source_entry'];assert e.get('category',e.get('kind'))=='STRICT_PREFIX_STATE';fields=e.get('fields')or[e['field'].split('.')[-1]];outputs=r['outputs'];minimum=e['container_bars'];groups[g]=registry['groups'][g]
  elif kind=='HT_FULL_STATE':
   fields=['close'];outputs={'TALIB::MAMA':['outMAMA','outFAMA'],'TALIB::HT_DCPHASE':['outDCPhase'],'TALIB::HT_SINE':['outSine','outLeadSine'],'TALIB::HT_TRENDMODE':['outInteger']}[sid];minimum=33 if sid=='TALIB::MAMA'else 64
  elif kind=='STC_CERTIFIED':fields=['close'];outputs=['outReal'];minimum=68
  else:fields=['close'];outputs=['outReal'];minimum=15
  e=r.get('source_entry')or{};types=dict(zip(e.get('outputs',[]),e.get('output_types',[])));declared={x:'integer'if types.get(x)=='int'or sid=='TALIB::HT_TRENDMODE'else'float64'for x in outputs}
  records[sid]=dict(source_id=sid,source_version=rec['source_version'],accepted_route=r,source_fixed_project_reference=r['project_version'],effective_project_version='ARTIFICIAL_SUPPLIED_DECLARED_PREFIX_S03_V1:'+r['project_version'],kind=kind,fields=fields,outputs=outputs,declared_types=declared,minimum_prefix_bars=minimum,seed_policy='DECLARED_CONTEXT_SEED_NO_RESET',source_route_count=len(routes),not_full_parameter_family=True)
 runtime=json.loads((N/'B_阶段6统一调用_v11/technical_runtime_pins.json').read_text())
 for g in groups:
  for r in runtime['groups'][g]:add(r)
 named={'context_provider':N/'C_有限窗口135共享上下文_v39/component.py','technical_adapter':N/'B_阶段6统一调用_v11/technical_rows_adapter.py','HT_full':N/'A_HT证书与有理域修复_v19/full_state.py','HT_frozen':N/'A_HT证书与有理域修复_v19/frozen_dependencies.py','HT_domain':N/'A_HT证书与有理域修复_v19/phase_domain_v19.py','HT_metadata':N/'A_HT证书与有理域修复_v19/input_bindings.json','HT_arithmetic':N/'A_HT_MAMA完整状态_v17/public_review/arithmetic.py','STC_kernel':N/'A_STC有理目标与分支证书_v11/kernel.py','STC_export':N/'A_STC证书边界修复_v22/stc_export.py','STC_interval':N/'A_STC证书边界修复_v22/interval_export.py','RSI_reference':N/'C_RSI真实演算_v3/numeric_reference.py'}
 policy=json.loads((N/'C_RSI真实演算_v3/policy.json').read_text());rsi_policy={k:policy[k]for k in['C_reference_library','oracle_atol','oracle_rtol']};add(rsi_policy['C_reference_library'])
 # C39 imports its own pure clock module; closure is public-code-only.
 for r in json.loads((N/'C_有限窗口135共享上下文_v39/runtime_bindings.json').read_text())['closure']:add(r)
 for p in named.values():add(pin(p))
 data=dict(records=records,groups=groups,named={k:pin(v)for k,v in named.items()},public_code_pins=list(pins.values()),RSI_policy=rsi_policy,source_batch=batch,version='ARTIFICIAL_RECURSIVE77_SELECTED_PROFILES_V1',source_denominator=533,current_math527_no_increment=True,skipped6_no_data=True,REAL=False,forbidden_old_bodies=['dependency_windows.json','old REAL outputs/traces','paid/source parquet/zip/NPZ'])
 (H/'bindings.json').write_text(json.dumps(data,ensure_ascii=False,indent=2)+'\n');print('BOUND_S03',len(records),dict(collections.Counter(r['kind']for r in records.values())))
if __name__=='__main__':main()
