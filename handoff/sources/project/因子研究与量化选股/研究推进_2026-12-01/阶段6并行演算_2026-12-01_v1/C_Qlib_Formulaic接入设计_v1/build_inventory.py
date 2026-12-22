from pathlib import Path
import sys,json,hashlib,importlib.util,inspect,re,datetime,collections
sys.dont_write_bytecode=True
H=Path(__file__).resolve().parent; P=H.parents[1];BOARD=P.parent
V2=P/'阶段6计算正确性验收/A_全533候选分批规格修订_v2'
s=importlib.util.spec_from_file_location('frozen_specs',V2/'read_specs.py');m=importlib.util.module_from_spec(s);s.loader.exec_module(m)
all_specs=m.effective_specs();selected=[x for x in all_specs if x['source_id'].startswith(('QLIB::','FORMULAIC101:'))];assert len(all_specs)==533 and len(selected)==81
bind={}
def record(p):
 p=Path(p);bind[str(p)]={'bytes':p.stat().st_size,'sha256':hashlib.sha256(p.read_bytes()).hexdigest()}
for p in [V2/'read_specs.py',V2/'spec_overlay.json',V2/'execution_registration_gate.json',P/'阶段6计算正确性验收/A_全533候选分批规格_v1/numerical_specs.json',P/'阶段6计算正确性验收/A_全533候选分批规格_v1/manifest.json']:record(p)
import qlib,qlib.data.ops as ops,qlib.contrib.data.loader as loader,qlib.data._libs.rolling as rolling
for mod in [ops,loader,rolling]:record(mod.__file__)
base=BOARD/'资料整理/全量因子指标目录_2026-12-01/literature/formulaic101'
for n in ['formulaic101_complete.json','operators.json','source_receipt.json']:record(base/n)
def walk(t):
 if isinstance(t,dict):
  yield t
  for v in t.values():yield from walk(v)
 elif isinstance(t,list):
  for v in t:yield from walk(v)
inventory=[]
for x in selected:
 sid=x['source_id'];isq=sid.startswith('QLIB');formula=x['exact_formula']
 if isq:
  operators=sorted(set(re.findall(r'([A-Za-z]+)\(', ' '.join(v['formula'] for v in formula))))
  inputs=sorted(set(re.findall(r'\$([a-z]+)', ' '.join(v['formula'] for v in formula))))
  cs=False;industry=False
 else:
  nodes=list(walk(formula['expression_tree']));operators=sorted(set(n['name'] for n in nodes if n.get('kind')=='call'));inputs=sorted(set(n['name'] for n in nodes if n.get('kind')=='input'));cs=bool(set(operators)&{'rank','scale','indneutralize'});industry='indneutralize'in operators or any('industry'in n or 'sector'in n for n in inputs)
 inventory.append({'source_id':sid,'source_version':x['source_version'],'exact_formula':formula,'parameters':x['parameters_and_guards'],'expanded_variant_count':len(formula) if isq else 1,'operators':operators,'symbolic_inputs':inputs,'required_fields':x['required_fields'],'cross_section_same_date_required':cs,'cross_section_dependency':'ALL_ELIGIBLE_NATIVE_CLASSES_PER_DEPENDENCY_DATE_BEFORE_CS_OP' if cs else 'NONE_PER_NATIVE_TIME_SERIES_OR_POINTWISE','industry_required':industry,'industry_or_entity_requirement':x['industry_or_entity_requirement'],'calendar_window':x['window'],'input_frequency':x['input_frequency'],'window_unit':x['window_unit'],'source_window_policy':x.get('source_window_policy'),'source_endpoint_policy':x.get('source_endpoint_policy'),'local_gates':x['local_gates'],'inherited_holds':x.get('inherited_local_holds'),'execution_registration_status':x['execution_registration_status'],'reusable':'QLIB_PINNED_NATIVE_OPERATORS_NEED_GUARDED_ARTIFICIAL_ADAPTER' if isq else 'PAPER_AST_AND_OPERATOR_CONTRACT_ONLY_NOT_EXECUTABLE_KERNEL','current_3ID_packet_support':'close-only subset after exact contract; not all fields or variants' if isq else 'close-only pointwise subset at most; no full-pool proof','new_data_budget':'metadata+artificial first; scoped real packet only after root authorization; see first_batch_contract_draft.json','source_evidence':x['source_evidence']})
(H/'scope_inventory_81.json').write_text(json.dumps(inventory,ensure_ascii=False,indent=2)+'\n')
excluded=[x for x in m.all1153_destinations() if x['source_id'].startswith(('QLIB::','FORMULAIC101:')) and x['source_id'] not in {s['source_id']for s in selected}]
(H/'outside_533_preserved.json').write_text(json.dumps(excluded,ensure_ascii=False,indent=2)+'\n')
# Actual source slices are evidence, not a new computational implementation.
lines=[]
for c in [loader.Alpha158DL,loader.Alpha360DL,ops.Rolling,ops.Rank,ops.Ref,ops.IdxMax,ops.IdxMin,ops.Std,ops.Quantile,ops.PairRolling,ops.Corr,ops.Slope,ops.Rsquare,ops.Resi]:
 src,line=inspect.getsourcelines(c);lines.append({'name':c.__name__,'path':inspect.getfile(c),'line':line,'source':''.join(src)})
(H/'source_component_evidence.json').write_text(json.dumps(lines,ensure_ascii=False,indent=2)+'\n')
summary={'status':'DESIGN_ONLY_PENDING_CONTROLLER_FREEZE_NO_REAL_VALUES','all_specs':533,'selected':81,'qlib':42,'formulaic':39,'expanded_qlib_variants':sum(v['expanded_variant_count']for v in inventory if v['source_id'].startswith('QLIB')),'formulaic_cross_section_ids':[v['source_id']for v in inventory if v['source_id'].startswith('FORMULAIC')and v['cross_section_same_date_required']],'formulaic_no_cs_ids':[v['source_id']for v in inventory if v['source_id'].startswith('FORMULAIC')and not v['cross_section_same_date_required']],'industry_required_ids':[v['source_id']for v in inventory if v['industry_required']],'outside_533_related_count':len(excluded),'qlib_version':qlib.__version__,'bindings':bind,'real_data_body_reads':0,'factor_values_real':0,'label_IC_backtest':0}
(H/'inventory_summary.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2)+'\n')
print(json.dumps({k:v for k,v in summary.items() if k!='bindings'},ensure_ascii=False))
