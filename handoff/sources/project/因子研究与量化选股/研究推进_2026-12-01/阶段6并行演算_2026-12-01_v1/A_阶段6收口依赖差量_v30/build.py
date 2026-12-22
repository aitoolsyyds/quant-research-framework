from pathlib import Path
from collections import Counter
import json,hashlib,csv,os
ROOT=Path('/Users/LOCAL_USER/Documents/项目/量化研究');R=ROOT/'因子研究与量化选股';P=R/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';M=R/'中控/新中控接手_2026-12-01';H=Path(__file__).resolve().parent
inputs=[]
def read(p,js=True):
 st=p.stat();b=p.read_bytes();assert (st.st_size,st.st_mtime_ns)==(p.stat().st_size,p.stat().st_mtime_ns)
 inputs.append(dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest(),mtime_ns=st.st_mtime_ns,role='CODE_OR_METADATA_ONLY'));return json.loads(b) if js else b.decode()
def save(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
batch=read(P/'A_统一引擎全范围接口审查_v21/batch_source_ids.json')['batches'];cov=read(M/'当前533计算验收覆盖_v52.json');base=read(P/'B_阶段6统一调用_v3/registry.json');current=read(P/'B_阶段6统一调用_v15/registry.json');dcontract=read(P/'D_月窗48共享上下文适配_v29/contract.json');dspec=read(P/'D_月窗48共享上下文适配_v29/specs.json')
receipts={}
for name in ['统一调用V3固定518与用途检查顺序中控验收_v1.json','统一接口V14四指标多时期人工调用中控验收_v1.json','首批真实多时期SMA六输出及恢复中控验收_v1.json','月窗48共享上下文人工调用中控验收_v1.json','八项已签计算统一接入合同中控采用_v1.json','剩余六项局部处置中控验收_v1.json']:
 receipts[name]=read(M/name)
code={}
for folder,names in {
 'B_阶段6统一调用_v15':['api.py','README.md','new8_dispatch.py','new8_real_dispatch.py','new8_guards.py','worker.py'],
 'B_阶段6统一调用_v14':['prepared_technical.py','README.md'],
 'B_阶段6统一调用_v13':['interruption_handoff.json','prepared_finance.py'],
 'B_阶段6统一调用_v7':['prepared_adapter.py','prepared_finance.py','prepared_cross.py'],
 'B_阶段6统一调用_v8_1':['real_contract.json'],
 'D_月窗48共享上下文适配_v29':['context.py','README.md']}.items():
 for name in names:code[folder+'/'+name]=read(P/folder/name,False)
cv={r['source_id']:r for r in cov['records']};ids=[sid for b in batch for sid in b['source_ids']];assert len(ids)==len(set(ids))==533 and set(ids)==set(cv)==set(current['records'])
accepted={sid for sid,r in cv.items() if r['status'].startswith('CONTROLLER_ACCEPTED')};held=set(cv)-accepted;fixed={sid for sid,r in base['records'].items() if r.get('routes')};assert len(accepted)==526 and len(held)==7 and len(fixed)==518 and fixed<=accepted
new8=accepted-fixed;assert len(new8)==8
ordinary={sid for sid,r in current['records'].items() if any(rt.get('kind')=='finance' and not rt.get('guard_kind') for rt in r.get('routes',[]))}
tech={sid for sid,r in current['records'].items() if any(current['groups'][rt['group']]['kind'] in ['technical17','technical_bulk'] and set((rt.get('source_entry')or{}).get('fields',['close']))<=set(['open','high','low','close','volume']) for rt in r.get('routes',[]))}
artsigned={'TALIB::SMA','TALIB::EMA','TALIB::WMA','TALIB::BBANDS'};real={'TALIB::SMA'}
assert artsigned<=tech
assert set(dspec['source_ids'])==set(batch[3]['source_ids']) and len(dspec['source_ids'])==48
nexts={
'S01_FINITE_SCALAR_ROLLING_OHLCV':'B复用现有technical finite上下文；先按角色/参数/多输出列出静态候选与四profile以外未验分支，补独立人工及获准REAL多时期输入调用；其余Qlib/Formulaic/nominal/量价组件单独按现核扩展，不能全称技术OHLC支持。',
'S02_CANDLE_THRESHOLD_CONFIRMATION':'复用共享OHLC/阈值历史及confirmation核，登记人工supplied适配和整数/边界fixture，再做授权REAL上下文；当前固定61不等任意supplied61。',
'S03_RECURSIVE_CERTIFIED_MULTI_OUTPUT':'先收回B新增HT/MAMA四项共享组件人工及固定REAL接入，再推广其他递归seed/prefix/多输出/证书；保留native与project版本、STC新端点helper及压力限制。',
'S04_MONTHLY_CALENDAR_WINDOWS':'采用已验D29人工48组件到B统一dispatch（不复制算法）；核source+project+inputbasis及High52单独日P入口，之后另获REAL时钟/质量/日历输入授权。',
'S05_DYNAMIC_FULL_POOL_CS':'扩展029之外的动态池DAG输入，排名参照池/输出资格分离、每依赖日全体成员和ties；MomRev/MomVol另用全池月度接口。不得用三只代表代横截面。',
'S06_FINANCIAL_ASOF_CONTEXT':'优先恢复Bv13普通117财务共享解码预算预检，不静默扩大cap；其余OSAP/多维asof组件按实际source核接入。先人工context独立验证，再按字段/单位/时间计划有限REAL。',
'S07_FINANCIAL_SIGNED_ROLE_OR_ENTITY':'在S06上显式接入已采用signed role/entity delta与predecode guard；7项有固定数学case但普通finance adapter因guard_kind排除，不能绕过。',
'S08_FINANCIAL_HISTORICAL_CS_OLS':'收回Bv15 D24双source人工接入及固定REAL批次，再推广多时期历史rank/cohort/OLS helper边界，不归入普通财务单公司比率。',
'S09_REFERENCE_DATE_RF_ROLE':'将FF3 bool日期mask、月RF/100/21、单项P_adj角色与源minobs合为可复用supplied声明；不用dailyRF替代，也不放开原本单ID delta。',
'S10_PENDING_SCOPE':'Age/FAM两项是已验具名native版本待统一接入，不再统称9 pending；Beta仍在v52数值pending另归中控最新任务；五财报+JKPage局部held照A29，绝不proxy或缩分母。'}
rows=[];groups=[]
for b in batch:
 groupids=set(b['source_ids']);grows=[]
 for sid in b['source_ids']:
  rr=current['records'][sid];routes=rr.get('routes',[]);kinds=sorted({rt.get('kind',current['groups'][rt['group']]['kind']) for rt in routes});lanes=[]
  if sid in tech:lanes.append('ARTIFICIAL_TECHNICAL_BARS_V2_STATIC_ELIGIBLE_PROFILE_RESTRICTIONS')
  if sid in ordinary:lanes.append('LEGACY_ARTIFICIAL_SCOPED_FINANCE_V1_SINGLE_GROUP_CODE_ELIGIBLE_NOT_117_VERIFIED')
  if sid in ['TALIB::SMA','TALIB::EMA']:lanes.append('LEGACY_ARTIFICIAL_SCOPED_CONTEXT_V1_EXACT_PROFILE')
  if sid=='FORMULAIC101:029':lanes.append('LEGACY_ARTIFICIAL_DYNAMIC_FULL_POOL_029_EXACT_PROFILE')
  if sid in new8:lanes.append('V15_NEW8_ARTIFICIAL_CODE_IMPLEMENTED_INDEPENDENT_ADOPTION_PENDING')
  r=dict(source_id=sid,shared_group=b['batch'],math_status_v52=cv[sid]['status'],math_scoped_case_accepted=sid in accepted,math_not_accepted=sid in held,fixed_case_union518_accepted=sid in fixed,new8_math_only_versus_fixed518=sid in new8,current_B_route_count=len(routes),current_B_route_kinds=kinds,route_code_is_not_acceptance=True,supplied_artificial_code_lanes=lanes,unified_supplied_artificial_independent_accepted_profile=sid in artsigned,standalone_D29_artificial_component_accepted=sid in set(batch[3]['source_ids']),unified_real_supplied_independent_accepted_profile=sid in real,arbitrary_real_context_accepted=False,route_identity=[{k:rt.get(k) for k in ['route_id','project_version','input_basis','parameters','variant_key','registered_seed_start','guard_kind','execution_state']} for rt in routes],next_required=nexts[b['batch']],evidence=[str(M/'当前533计算验收覆盖_v52.json'),str(P/'B_阶段6统一调用_v15/api.py')])
  rows.append(r);grows.append(r)
 groups.append(dict(shared_group=b['batch'],source_count=len(groupids),source_ids=b['source_ids'],math_accepted_ids=sorted(groupids&accepted),math_held_ids=sorted(groupids&held),fixed518_accepted_ids=sorted(groupids&fixed),new8_pending_unified_ids=sorted(groupids&new8),technical_artificial_static_candidate_ids=sorted(groupids&tech),ordinary_finance_static_candidate_ids=sorted(groupids&ordinary),unified_artificial_independently_accepted_ids=sorted(groupids&artsigned),standalone_D29_artificial_accepted_ids=sorted(groupids&set(batch[3]['source_ids'])),unified_REAL_supplied_independently_accepted_ids=sorted(groupids&real),counts=dict(math_accepted=len(groupids&accepted),math_held=len(groupids&held),fixed518=len(groupids&fixed),new8=len(groupids&new8),technical_code_candidates=len(groupids&tech),ordinary_finance_code_candidates=len(groupids&ordinary),unified_artificial_independent=len(groupids&artsigned),standalone_D29_artificial=len(groupids&set(batch[3]['source_ids'])),unified_REAL_independent=len(groupids&real)),next_required=nexts[b['batch']],all_history_or_all_parameter_family_accepted=False))
sets=dict(math_accepted526=sorted(accepted),math_not_accepted7=sorted(held),fixed518=sorted(fixed),new8=sorted(new8),technical_artificial_static_candidates=sorted(tech),ordinary_finance_static_candidates=sorted(ordinary),unified_artificial_four_independent_profiles=sorted(artsigned),unified_REAL_SMA30_fixed_two_period_profile=sorted(real),standalone_D29_artificial48=batch[3]['source_ids'])
save('exact_source_sets.json',sets);save('group_closeout_matrix.json',dict(groups=groups,scope_denominator=533,stage_complete=False,controller_signoff=None));save('source_closeout_matrix.json',dict(rows=rows,code_snapshot_is_not_new_execution_test=True,scope_denominator=533))
with (H/'source_closeout_matrix.csv').open('w',newline='') as f:
 cols=['source_id','shared_group','math_status_v52','fixed_case_union518_accepted','new8_math_only_versus_fixed518','unified_supplied_artificial_independent_accepted_profile','standalone_D29_artificial_component_accepted','unified_real_supplied_independent_accepted_profile','arbitrary_real_context_accepted','next_required'];w=csv.DictWriter(f,fieldnames=cols);w.writeheader();w.writerows({k:r[k] for k in cols} for r in rows)
summary=dict(status='METADATA_CLOSEOUT_GAP_RECONCILIATION_ONLY',scope533=533,math_accepted526=len(accepted),math_held7=sorted(held),fixed518=len(fixed),new8=sorted(new8),technical_artificial_code_candidates=len(tech),ordinary_finance_code_candidates=len(ordinary),unified_artificial_independent_profiles=4,standalone_D29_artificial48=48,unified_REAL_supplied_profiles=1,full_family_or_arbitrary_REAL_accepted=0,stage6_complete=False,new_math_coverage_increment=0,body_reads=0,effects=0)
save('summary.json',summary)
# No concurrent input edits silently accepted.
for e in inputs:
 p=Path(e['path']);assert (p.stat().st_size,p.stat().st_mtime_ns)==(e['bytes'],e['mtime_ns']),('concurrent metadata change',str(p))
save('input_manifest.json',dict(inputs=inputs,bytes_read=sum(e['bytes'] for e in inputs),allowed_content='metadata and public code only; no imports or execution of B/D kernels',all_stats_unchanged_after_build=True))
save('validation.json',dict(status='PASS_METADATA_SETS',checks=['10 disjoint groups exact533','v52 526+7 exact533','fixed518 subset accepted526','accepted526 minus fixed518 exact8','per-group accepted+held equals groupcount','4 independent artificial profiles and1 REAL exactSMA profile not generalized','D29 artificial48 separate fromB unified registration','input stat stability'],old_524_or9_pending_fields_not_adopted=True,new_factor_or_context_execution=False))
print(json.dumps(summary,ensure_ascii=False))
