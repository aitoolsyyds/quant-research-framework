"""Explicit future preparation/oracle/producer/check interfaces; no real CLI dispatch."""
from pathlib import Path
import ast,json,sys,importlib.util
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;PIPE=GOAL.parent/'本地自动流水线_2026-12-03';SOURCE=PIPE/'other39_cross26'
sys.path.insert(0,str(SOURCE));import common,prepare

def load(path,name):
 sp=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m);return m
def context(own):
 for ref in json.loads((HERE/'RELEASE.json').read_bytes())['pins']:common.read(ref,max(ref['bytes'],1))
 for ref in json.loads((own/'SCOPE_RELEASE.json').read_bytes())['pins']:common.read(ref,max(ref['bytes'],1))
 r=json.loads((own/'REQUEST.json').read_bytes());template=json.loads((GOAL/'cross26_first_production_v1/REQUEST.json').read_bytes());common.need(all(r[k]==template[k] for k in ['sources','source_bindings','code','endpoint_block']),'ORIGINAL_SOURCE_PARAMS_ROLES_UNCHANGED');common.need(r['caps']==dict(template['caps'],output_bytes=256*(1<<20)),'EXPLICIT_EXISTING256MIB_OUTPUT_POLICY_ONLY')
 binding=json.loads((own/'INPUT_BINDING.json').read_bytes());common.need(r['scope']['year'] in map(str,range(2011,2024)) and binding['namespace2_required'] is False,'ONLY_METADATA_BOUND_NS1_YEARS2011_2023');common.need(binding['request']==common.pin(own/'REQUEST.json') and binding['prespecified']==common.pin(own/'PRESPECIFIED_SAMPLES.json'),'OWN_EXACT_METADATA_PINS');return r,binding

def preparation_functions():
 """Same arithmetic/roles, three exact input framing edits, authors untouched."""
 raw=(SOURCE/'prepare.py').read_text();ns=vars(prepare).copy();changes=[]
 for name in ['geometry','prepare']:
  node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name==name);code=ast.get_source_segment(raw,node)
  replacements=([('wanted=(refstate==1).any(axis=0)|((outstate==1)&(axis%64==scope["bucket"])).any(axis=0)','wanted=(refstate==1).any(axis=0)|(outstate==1).any(axis=0)')] if name=='geometry' else [('upper=r["scope"]["last"]; lower=calendar[0]["period_id"]','upper=calendar[-1]["period_id"]; lower=calendar[0]["period_id"]'),('values=array("values","<f8",shape,0)','values=array("values","<f8",shape,np.nan)')])
  for old,new in replacements:common.need(code.count(old)==1,'EXACT_PREPARE_FRAME_SITE');code=code.replace(old,new);changes.append([name,old,new])
  exec(compile(code,str(SOURCE/'prepare.py')+':full_year_carrier_and_calendar_nan','exec'),ns)
 return ns,changes

def prepare_inputs(own,*,permit_real=False):
 r,b=context(own);common.need(permit_real is True,'ROOT_MUST_SUPERVISE_REAL_INPUT_PREPARATION');ns,changes=preparation_functions();out=own/'shared_market';ref=ns['prepare'](r,out,common.pin(own/'REQUEST.json'),permit_real=True)
 return dict(capsule=ref,input_framing_edits=changes,old2010_capsules_not_modified=True,effects=False)

def verify_prepared(own,launch_ref,exit_ref):
 import numpy as np
 r,b=context(own);launch=common.doc(launch_ref);exit=common.doc(exit_ref);common.need(exit['source']=='OWN_SUBPROCESS_WAIT' and exit['native_exit']==0 and exit['reason'] is None and exit['pid']==launch['pid'] and exit['identity']==launch['identity'] and exit['peak_sampled_rss']<=1<<30,'ACTUAL_PREPARE_WAIT_PID_AND_BUDGET');cpref=common.pin(own/'shared_market/INPUT_READY.json');cp=common.doc(cpref);common.need(cp['request']==b['request'] and cp['model']==r['input'] and cp['shape']==b['shape'] and cp['native_columns']==b['native_columns'],'PREPARED_FULL_YEAR_BINDING')
 planned={p['path']:p for row in b['readset'] for p in row['parts']};common.need({p['path']:p for p in cp['read_ledger']}==planned and len(cp['read_ledger'])==len(planned),'EXACT_ONCE_ALL64_YEAR_READ_LEDGER');arrays={}
 for ref in cp['files']:common.read(ref,ref['bytes']);arrays[Path(ref['path']).stem]=np.load(ref['path'],mmap_mode='r',allow_pickle=False)
 v,s,o=arrays['values'],arrays['states'],arrays['source_ordinals'];common.need(v.dtype==np.dtype('<f8') and s.dtype==np.dtype('u1') and o.dtype==np.dtype('<i8'),'ORIGINAL_TAPE_DTYPES');common.need(v.shape==s.shape==tuple(b['shape']) and o.shape==tuple(b['shape'][:2]) and np.isin(s,range(8)).all(),'PREPARED_SHAPE_STATES');observed=o>=0;common.need(np.array_equal((s!=0).all(axis=2),observed) and np.array_equal((s!=0).any(axis=2),observed),'ACTUAL_ROW_MEMBERSHIP_SEPARATE_FROM_VALUE');common.need(np.isfinite(v[s==1]).all() and np.isnan(v[s!=1]).all(),'NONVALID_NOT_ECONOMIC_ZERO');record=dict(status='YEAR_SHARED_INPUT_BINDING_ARRAY_QA_NOT_FACTOR_PASS',capsule=cpref,prepare_exit=exit_ref,keys=0,effects=False);common.save(own/'INPUT_QA.json',record);return record

def promote_expected(own,launch_ref,exit_ref):
 """Only after ROOT has run the unchanged independent builder, before compute."""
 r,b=context(own);launch=common.doc(launch_ref);exit=common.doc(exit_ref);common.need(exit['source']=='OWN_SUBPROCESS_WAIT' and exit['native_exit']==0 and exit['reason'] is None and exit['pid']==launch['pid'] and exit['identity']==launch['identity'] and exit['peak_sampled_rss']<=1<<30 and str(own/'build_expected.py') in launch['argv'],'ACTUAL_INDEPENDENT_BUILDER_WAIT_AND_ARGV');qa=common.doc(common.pin(own/'INPUT_QA.json'));common.need(qa['capsule']==common.pin(own/'shared_market/INPUT_READY.json'),'REAL_PREPARE_INPUT_QA_REQUIRED');candidate=common.doc(common.pin(own/'EXPECTED_CANDIDATE.json'));samples=common.doc(b['prespecified']);common.need(not (own/'production_output').exists(),'EXPECTED_MUST_PRECEDE_PRODUCTION');common.need(candidate['request']==b['request'] and candidate['sample_plan']==b['prespecified'] and candidate['input_capsule']==common.pin(own/'shared_market/INPUT_READY.json') and candidate['adapter']==common.pin(own/'build_expected.py'),'EXPECTED_SOURCE_INPUT_BINDING');common.need(candidate['sample_count']==len(candidate['values'])==samples['sample_count'] and {tuple(x['key']) for x in candidate['values']}=={tuple(x['key']) for x in samples['samples']},'ALL_PRESPECIFIED_CASES');common.need(candidate['production_operators_imported'] is False and candidate['production_factor_results_opened'] is False,'INDEPENDENT_ORACLE_PROVENANCE')
 import numpy as np
 roster=prepare.npz(r['input']['reference_mask']);calendar=common.doc(r['input']['calendar'])['calendar'];dates={x['period_id']:i for i,x in enumerate(calendar)};counts={str(day):(int((state==1).sum()),int((state==2).sum())) for day,state in zip(roster['dates'],roster['state'],strict=True)};cp=common.doc(common.pin(own/'shared_market/INPUT_READY.json'));native_rows={int(roster['native'][c]):i for i,c in enumerate(cp['native_columns'])};files={Path(x['path']).stem:x for x in cp['files']};states=np.load(files['states']['path'],mmap_mode='r',allow_pickle=False);ordinals=np.load(files['source_ordinals']['path'],mmap_mode='r',allow_pickle=False)
 for row in candidate['values']:
  common.need(row['state'] in ['HELD','SOURCE_NULL'] and row['raw'] is row['exact'] is None,'FINITE_REQUIRES_ORIGINAL_INDEPENDENT_RAW_VALUE_QA');common.need((row['state']=='HELD')==bool(row['held_reasons']),'ORIGINAL_STATE_PRIORITY')
  for witness in row['reference_reads']:common.need(witness['bound'] is True and (witness['eligible'],witness['unknown'])==counts[witness['observation']],'EXACT_FULL21052_REFERENCE_WITNESS')
  for leaf in row['leaf_reads']:
   i=native_rows[leaf['native']];j=dates[leaf['observation']];k=common.FIELDS.index(leaf['field']);common.need(int(states[i,j,k])==leaf['shared_state'] and int(ordinals[i,j])==leaf['source_row_id'],'INDEPENDENT_LEAF_STATE_ORDINAL_WITNESS')
 candidate=candidate|dict(independent_launch=launch_ref,independent_exit=exit_ref,input_qa=common.pin(own/'INPUT_QA.json'))
 return common.save(own/'GOLD_READY.json',candidate)

def compute(own):
 r,b=context(own);common.doc(common.pin(own/'GOLD_READY.json'));m=load(SOURCE/'run.py','_future_year_original_cross26');m.CAPS=dict(m.CAPS,output_bytes=r['caps']['output_bytes']);return m.compute(r,b['request'],own/'shared_market',own/'production_output')

def check_stream(own,compute_exit_ref):
 r,b=context(own);exit=common.doc(compute_exit_ref);ready=common.doc(common.pin(own/'production_output/RESULT_READY.json'));common.need(exit['source']=='OWN_SUBPROCESS_WAIT' and exit['native_exit']==0 and exit['reason'] is None and exit['pid']==ready['native_pid'],'REAL_COMPUTE_ZERO_AND_READY_PID');sys.path.insert(0,str(GOAL/'cross26_check_stream_v3'));from stream_trace import stream_trace
 helper=load(GOAL/'cross26_check_stream_v3/check_entry.py','_original_stream_function_loader');m=load(SOURCE/'check.py','_original_year_cross26_checker');code=helper.source_function((SOURCE/'check.py').read_text());ns=vars(m)|dict(CAPS=dict(m.CAPS,output_bytes=r['caps']['output_bytes']),STREAM_TRACE=lambda ref,cap:stream_trace(ref,cap,m.read));exec(compile(code,str(SOURCE/'check.py')+':original_stream_projection_only','exec'),ns);return ns['compare'](b['request'],common.pin(own/'GOLD_READY.json'),own/'production_output',own/'CHECK_RECEIPT.json')


def bind_same_year_capsule(source_scope,target_scope):
 """After real input QA, reuse one immutable year cube across output buckets; no quotes recomputed."""
 import os
 a,ab=context(source_scope);b,bb=context(target_scope);common.need(a['scope']['year']==b['scope']['year'] and ab['shape']==bb['shape'] and ab['native_columns']==bb['native_columns'],'SAME_FULL_YEAR_CARRIER');qa=common.doc(common.pin(source_scope/'INPUT_QA.json'));oldref=common.pin(source_scope/'shared_market/INPUT_READY.json');old=common.doc(oldref);common.need(qa['capsule']==oldref,'ADOPTED_ORIGINAL_YEAR_INPUT_QA')
 for name in ['calendar','reference_mask','output_mask','node_proofs']:common.need(all(a['input'][name][k]==b['input'][name][k] for k in ['sha256','bytes']),'IDENTICAL_YEAR_INPUT_CONTENT')
 common.need(a['input']['quote_buckets']==b['input']['quote_buckets'],'IDENTICAL_PHYSICAL_SOURCE_ROLE_MANIFEST');out=target_scope/'shared_market';common.need(not out.exists(),'EXCLUSIVE_REUSE_DESTINATION');out.mkdir();files=[]
 for ref in old['files']:
  common.read(ref,ref['bytes']);source=Path(ref['path']);target=out/source.name;os.link(source,target);files.append(dict(ref,path=str(target)));common.need(source.stat().st_ino==target.stat().st_ino,'IMMUTABLE_YEAR_INPUT_HARDLINK')
 capsule=common.save(out/'INPUT_READY.json',old|dict(request=bb['request'],model=b['input'],files=files,year_input_reuse=dict(source_capsule=oldref,source_qa=common.pin(source_scope/'INPUT_QA.json'),no_new_prepare=True,no_new_quote_reads=True)))
 common.save(target_scope/'INPUT_QA.json',dict(status='SAME_YEAR_IMMUTABLE_INPUT_QA_REUSE_NOT_NEW_NATIVE_PREPARE',capsule=capsule,source_input_qa=common.pin(source_scope/'INPUT_QA.json'),source_capsule=oldref,old_ledger_preserved=True,new_quote_reads=0,effects=False));return capsule
