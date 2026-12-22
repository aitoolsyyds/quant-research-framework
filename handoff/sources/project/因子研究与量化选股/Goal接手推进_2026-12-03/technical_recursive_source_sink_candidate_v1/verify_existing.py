"""Existing accepted recursive107 sink/recovery and original3 QA; never recursive production."""
from pathlib import Path
from itertools import groupby
from collections import Counter
from datetime import datetime
import ast,json,gzip,sys,hashlib,importlib.util,os,resource
from adapter import bind
from sink import SourceSink,pin,need,save
H=Path(__file__).resolve().parent;G=H.parent

def doc(path):return json.loads(Path(path).read_bytes())
def checked(ref):need(pin(ref['path'])==ref,'SOURCE_PIN_DRIFT');return Path(ref['path'])
def load(path,name):
 s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m

def main():
 plan=doc(H/'PLAN.json')
 for ref in plan['pins']+doc(H/'CODE_RELEASE.json')['pins']:checked(ref)
 source=doc(checked(plan['root_spool_integrity']));spool=checked(source['source']);req=doc(checked(plan['request']));catalog=doc(checked(req['component_catalog']));recursive=[s for s in catalog['sources']if s['group']not in ['S01','S02']];need(len(recursive)==77 and sum(len(s['components'])for s in recursive)==107,'FROZEN_RECURSIVE77_COMPONENT107_METADATA')
 ids={s['source_id']for s in recursive};expected={('2024-12-31','SHARADAR:109467',s['source_id'],component)for s in recursive for component in s['components']}
 original=load(G/'technical_27_2024_firstblock_qa_v1/qa.py','_recursive_sink_original_qa');oldplan,target,oracle,all_samples=original.static();samples={k:v for k,v in all_samples.items()if k[2]in ids};need(len(samples)==3 and {k[2]for k in samples}=={'TALIB::EMA','TALIB::RSI','TALIB::STC'},'ORIGINAL3_RECURSIVE_SAMPLES')
 entry,compact,base,core,c,catalog,checker,runtimeproof=original.metadata_dependencies();deps={tuple(r['key']):r['ordered_close_role_dependencies']for r in json.loads(checked(oracle['ordered_dependencies']).read_bytes())if tuple(r['key'])in samples};found=set();visitor,visitor_ast=original.original_visit(entry,samples,deps,oracle,checker,found)
 sourcepath=G.parent/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_技术77原生起点出处绑定修复_v131/adapter.py';node=next(n for n in ast.parse(sourcepath.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='run');namespace={};exec(compile(ast.Module(body=[node],type_ignores=[]),str(sourcepath),'exec'),namespace)
 sink=SourceSink(c,H/'stored_sources',expected);generated=bind(namespace['run'],sink);proof=generated._source_sink_proof;need(proof['inverse_ast_exact'],'C131_FULL_SCOPE_MATH_CLOSURE')
 original_wire={};original_raw={};states=Counter();source_keys=set();scope_hashes=set();cert_bindings={}
 def records():
  with gzip.open(spool,'rb')as stream:
   for line in stream:
    row=json.loads(line)
    if row['source_id']not in ids:continue
    key=tuple(row[k]for k in c.KEY);need(key in expected and key not in original_wire and c.fiscal.line(row)==line,'ORIGINAL107_CANONICAL_KEYS');original_wire[key]=line;original_raw[key]=c.raw_payload(row);scope_hashes.add(row['candidate_scope_sha256']);cert_bindings[key]=row.get('certificate_binding_sha256');core.validate_rows([row],catalog,{});visitor(row);states[row['status']]+=1;yield row
 for sid,rows in groupby(records(),lambda r:r['source_id']):
  batch=list(rows);sink(sid,'2024-12-31',batch);batch.clear()
 need(len(original_wire)==107 and found==set(samples)and len(scope_hashes)==1,'FULL107_ORIGINAL3_AND_UNCHANGED_SHARED_SCOPE_BINDING')
 manifest=sink.finish(dict(kind='EXISTING_ACCEPTED_ROWS_NOT_PRODUCTION',full_scope_sha256=next(iter(scope_hashes)),sources=77));m=doc(checked(manifest));seen=set();actual=hashlib.sha256();wanted=hashlib.sha256()
 for item in sorted(m['entries'],key=lambda r:r['source_id']):
  ready=doc(checked(item['ready']));checked(ready['spool'])
  with gzip.open(ready['spool']['path'],'rb')as stream:
   for line in stream:
    row=json.loads(line);key=tuple(row[k]for k in c.KEY);need(line==original_wire[key]and c.raw_payload(row)==original_raw[key]and row['candidate_scope_sha256']in scope_hashes and row.get('certificate_binding_sha256')==cert_bindings[key]and key not in seen,'FULL_WIRE_RAWBITS_SEED_SCOPE_CERT_IDENTITY_EQUAL');seen.add(key);actual.update(line)
 for key in sorted(original_wire):wanted.update(original_wire[key])
 need(seen==expected and actual.hexdigest()==wanted.hexdigest(),'FULL_SORTED_CANONICAL_UNION_EQUAL')
 negatives=[]
 def reject(name,fn):
  try:fn()
  except ValueError as error:negatives.append(dict(check=name,error=str(error)));return
  raise AssertionError('EXPECTED_REJECTION:'+name)
 # Negative paths use fresh own fixtures only, never source rows/files.
 partial=SourceSink(c,H/'negative_partial',expected);reject('incomplete_union_not_ready',partial.finish);need(not(partial.root/'SOURCE_SINK_READY.json').exists(),'NO_FAKE_FULL_READY')
 one=json.loads(next(iter(original_wire.values())));reject('wrong_source_rejected_before_write',lambda:partial('WRONG','2024-12-31',[one]));need(not list(partial.root.iterdir()),'NO_UNBOUND_SOURCE_FILES')
 sid=one['source_id'];group=[json.loads(line)for key,line in original_wire.items()if key[2]==sid];partial(sid,'2024-12-31',group);reject('duplicate_source_no_overwrite',lambda:partial(sid,'2024-12-31',group));reject('partial_still_not_full_ready',partial.finish)
 for ref in plan['pins']:checked(ref)
 result=dict(status='EXISTING_ACCEPTED_RECURSIVE107_SOURCE_SINK_FULL_WIRE_AND_ORIGINAL3_EQUAL_NOT_NEW_COMPUTE',native_pid=os.getpid(),manifest=manifest,sources=77,keys=107,states=dict(states),canonical=actual.hexdigest(),differences=0,original_samples=dict(checked=len(found),keys=sorted(map(list,found)),differences=0,original_visitor_ast=visitor_ast,tolerance=oracle['tolerance']),full_candidate_scope_sha256=next(iter(scope_hashes)),ast_proof=proof,negatives=negatives,runtime_plan_proof=runtimeproof,recursive_production_calls=0,factor_calls=0,producer0_claimed=False,formal_credit=0,peak_rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
 save(H/'RESULT.json',result);print(json.dumps(dict(status=result['status'],sources=77,keys=107,samples=len(found),differences=0,factor_calls=0,peak_rss=result['peak_rss'])))
if __name__=='__main__':main()
