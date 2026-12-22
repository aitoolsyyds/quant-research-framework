"""Metadata only. Never reads producer values, traces or any data pages."""
from pathlib import Path
import importlib.util,json,hashlib
HERE=Path(__file__).resolve().parent
PAR=HERE.parent
ROOT=PAR.parents[1]
def load_module(name,path):
 s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
def pin(p):
 b=Path(p).read_bytes();return {'path':str(Path(p).resolve()),'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest()}
def put(n,x): (HERE/n).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
if __name__=='__main__':
 a=PAR/'A_统一引擎全范围接口审查_v21'
 batches=json.loads((a/'shared_extension_batches.json').read_text())['batches']
 b=next(x for x in batches if x['batch']=='S05_DYNAMIC_FULL_POOL_CS')
 ids=b['source_ids'];assert len(ids)==len(set(ids))==34
 routes=json.loads((a/'route_interface_matrix.json').read_text())
 specs_path=ROOT/'研究推进_2026-12-01/阶段6计算正确性验收/A_全533候选分批规格修订_v2/read_specs.py'
 sm=load_module('effective_metadata',specs_path);specs={s['source_id']:s for s in sm.effective_specs()}
 records=[];source_files={a/'shared_extension_batches.json',a/'route_interface_matrix.json',specs_path}
 for sid in ids:
  rr=[r for r in routes if r['source_id']==sid];assert len(rr)==1
  r=rr[0];s=specs[sid]
  refs=r['kernel_reuse_refs'];print(sid,str(refs)[:180],flush=True)
  records.append({'source_id':sid,'source_version':s['source_version'],'binding':{k:r[k] for k in ['project_version','input_basis','parameters','variant_key','execution_version','outputs','role_bindings','kernel_reuse_refs','adapter']},'exact_formula':s['exact_formula'],'source_input_frequency':s['input_frequency'],'scoring_frequency_applicability':s['scoring_frequency_applicability'],'source_window':s['window'],'source_window_unit':s['window_unit'],'source_missing_zero_branches':s['source_missing_zero_branches'],'source_clock':s['source_clock'],'source_endpoint_policy':s['source_endpoint_policy'],'source_window_policy':s['source_window_policy'],'required_fields':s['required_fields'],'source_numeric_guards':s['parameters_and_guards'],'scope':'ARTIFICIAL supplied context ONLY; raw mathematical result, not a score or REAL permission'})
 put('exact34_specs.json',records)
 put('metadata_bindings.json',{'inputs':[pin(p) for p in sorted(source_files)],'source_count':34,'a21_batch':b})
