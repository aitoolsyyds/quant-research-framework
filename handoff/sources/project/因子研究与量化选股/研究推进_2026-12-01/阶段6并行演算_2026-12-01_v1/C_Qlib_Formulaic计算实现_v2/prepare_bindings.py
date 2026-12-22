from pathlib import Path
import json,hashlib
H=Path(__file__).resolve().parent;P=H.parents[1]
sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def ref(p):p=Path(p);return {'path':str(p),'bytes':p.stat().st_size,'sha256':sha(p)}
v1=P/'阶段6计算正确性验收/C_薄计算调度实现_v1'
old=json.loads((v1/'binding_contract.json').read_text());scope=json.loads((H.parent/'C_Qlib_Formulaic接入设计_v1/scope_inventory_81.json').read_text())
ids={'QLIB::KMID':('KMID',{}),'QLIB::RANK':('RANK5',{'N':5}),'FORMULAIC101:012':('exact_source_AST',{}),'FORMULAIC101:101':('exact_source_AST',{}),'FORMULAIC101:033':('exact_source_AST',{})}
entries={}
for s in scope:
 if s['source_id']in ids:
  sid=s['source_id'];variant,params=ids[sid];roles={f.split('.')[1]:(f.split('.')[1] if sid.startswith('QLIB') else {'close':'C','open':'O','high':'H','low':'L','volume':'V'}[f.split('.')[1]])for f in s['required_fields']};entries[sid]={'role_bindings':{roles[f.split('.')[1]]:f for f in s['required_fields']},'source_version':s['source_version'],'variant':variant,'parameters':params,'project_version':sid.replace(':','_')+'_daily_native_v2' if sid!='FORMULAIC101:033' else 'PROJECT_FORMULAIC033_average_ties_over_Nvalid_v1','fields':s['required_fields'],'role':'+'.join(roles[f.split('.')[1]]for f in s['required_fields']),'input_frequency':'daily','score_frequency':'daily','window_unit':'input_session_slots','local_gates_preserved':s['local_gates'],'implementation_scope':'ARTIFICIAL_ONLY_PENDING_CONTROLLER'}
policy={'schema':'five-daily-adapters.2','entries':entries,'max_securities':12,'max_sessions':7,'memory_budget_MiB':128,'price_unit':'USD/fixed-snapshot split-adjusted share','volume_unit':'fixed-snapshot split-adjusted shares','frequency_rule':'Only input_frequency=daily AND score_frequency=daily executable in this batch. Weekly/monthly score sampling of daily outputs and weekly/monthly input recomputation are separate future contracts.','rsi_dispatcher_helpers':ref(v1/'dispatcher.py'),'stage5':{k:old[k]for k in ['reader','registry','approval','registry_version']},'native_ops':{},'real_RANK_route':'requires root artificial-entry acceptance binding these fixed files before bounded accepted REAL packet read; no new source data','formulaic033_rank':'PROJECT average-tie ordinal rank / valid denominator, not uniquely specified by paper; full eligible set explicitly bound; invalid retained'}
import qlib.data.ops as ops
policy['native_ops']=ref(ops.__file__)
(H/'policy.json').write_text(json.dumps(policy,ensure_ascii=False,indent=2)+'\n')
# exact533 destinations retained, source family prefix never executable fallback
import importlib.util
p=P/'阶段6计算正确性验收/A_全533候选分批规格修订_v2/read_specs.py';sp=importlib.util.spec_from_file_location('exact533',p);m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m)
(H/'bindings_533.json').write_text(json.dumps([{'source_id':s['source_id'],'state':'BOUND_FIVE_ARTIFICIAL_ONLY' if s['source_id']in entries else 'NOT_BOUND_IN_THIS_COMPONENT','owner':'C' if s['source_id'].startswith(('QLIB::','FORMULAIC101:'))else 'A_OR_D_SEE_CONTROLLER_PARTITION','inherited_local_gates':s['local_gates']}for s in m.effective_specs()],ensure_ascii=False,indent=2)+'\n')
print('policy5 / destinations533')
