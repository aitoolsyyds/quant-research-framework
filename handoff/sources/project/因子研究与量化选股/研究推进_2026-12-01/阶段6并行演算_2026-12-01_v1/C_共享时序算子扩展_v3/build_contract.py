from pathlib import Path
import json,hashlib,importlib.util,sys
sys.dont_write_bytecode=True
H=Path(__file__).resolve().parent;P=H.parents[1]
def ref(p):p=Path(p);return {'path':str(p),'bytes':p.stat().st_size,'sha256':hashlib.sha256(p.read_bytes()).hexdigest()}
p=P/'阶段6计算正确性验收/A_全533候选分批规格修订_v2/read_specs.py';s=importlib.util.spec_from_file_location('specs',p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);specs=m.effective_specs()
selected=[];coverage=[]
for x in specs:
 if x['source_id'].startswith('QLIB::'):
  for i,v in enumerate(x['exact_formula']):
   row={'source_id':x['source_id'],'variant_key':v['source_family']+':'+v['column']+':'+str(i),'source_variant':v,'source_version':x['source_version'],'local_gates':x['local_gates'],'state':'CLOSE_ONLY_IMPLEMENTATION_PENDING_TESTS'if x['required_fields']==['stocks.close']else'WAIT_OTHER_INPUT_OR_ADAPTER'};coverage.append(row)
   if row['state'].startswith('CLOSE_ONLY'):selected.append(row)
formulaic=[x for x in specs if x['source_id']in ['FORMULAIC101:009','FORMULAIC101:024','FORMULAIC101:046','FORMULAIC101:049','FORMULAIC101:051']]
import qlib.data.ops as ops,qlib.data.base as base,qlib.data._libs.rolling as rolling
old=H.parent/'C_Qlib_Formulaic计算实现_v2'
c={'schema':'close-timeseries-source-contract.3','status':'FIXED_BEFORE_REAL_CALCULATION','input_frequency':'daily','score_frequency':'daily','source_ids':sorted(set(x['source_id']for x in selected)|set(x['source_id']for x in formulaic)),'qlib_variants':selected,'formulaic_specs':formulaic,'policy':{'qlib_rolling':'native rolling min_periods=1; index slots retained; Std ddof1, quantile linear, Rank average ties/pct','ref':'positive source periods only; source expressions current division preserved; no generic Ref0=current alias','regression':'native Cython rolling OLS retained; N finite pairs at original slot coordinates, N<2 undefined, Resi current missing undefined, Rsquare source std-isclose0 atol2e-5 mask; no recentering/math rewrite','zero':'source IEEE arithmetic/explicit1e-12 retained; no added safe_div. Stock nonpositive input invalid ->NaN with reason; source comparison NaN False branch retained and separately marked missing','formulaic':'PROJECT integer session lag; min/max and sum complete finite window; selected conditional branches evaluated lazily, unknown condition invalid; source constants preserved; no CS rank binding','chunk':'full bounded series replay with original positions each requested chunk; source state never reset; mathematical equivalence checked; not scalable storage engine','tolerance':{'atol':1e-12,'rtol':1e-10,'no_widen_on_failure':True},'scope':{'artificial_max_natives':12,'artificial_max_sessions':220,'REAL_fixed3_756_rows_per_native':'existing accepted close grid only, no new source','max_process_bytes':512*1024**2,'max_active_data_bytes':128*1024**2}},'dependencies':{'spec_reader':ref(p),'v2_dispatcher':ref(old/'dispatcher.py'),'v2_policy':ref(old/'policy.json'),'ops':ref(ops.__file__),'expression_base':ref(base.__file__),'regression_binary':ref(rolling.__file__),'regression_source':ref(Path(rolling.__file__).with_name('rolling.pyx'))},'actual_effective_spec_count':len(specs)}
(H/'contract.json').write_text(json.dumps(c,ensure_ascii=False,indent=2)+'\n');(H/'qlib_450_variant_coverage.json').write_text(json.dumps(coverage,ensure_ascii=False,indent=2)+'\n');assert len(coverage)==450
print('fixed',len(selected),'Qlib variants',len(set(x['source_id']for x in selected)),'families; Formulaic',len(formulaic))
