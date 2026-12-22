"""Exact 2022/44 binding of original native kernel and unchanged sample comparator."""
from pathlib import Path
import json,sys,hashlib,ast,os
HERE=Path(__file__).resolve().parent;BASE=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股');PIPE=BASE/'本地自动流水线_2026-12-03';ANNUAL=PIPE/'technical_adapter/price265_full_native_adapter_v1';WIRE=PIPE/'tech265_capacity_checkpoint_wire_v2'
def digest(x):return hashlib.sha256(json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()).hexdigest()
def pin(p):
 raw=p.read_bytes();return dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
def verify():
 release=json.loads((HERE/'PRODUCTION_RELEASE.json').read_text())
 for ref in release['pins']:
  assert pin(Path(ref['path']))==ref,'2022_PRODUCTION_RELEASE_DRIFT'
 return release
def basis(native):
 verify();sys.path.insert(0,str(ANNUAL));sys.path.insert(0,str(WIRE));import annual,entry;from wire_book import WireBook
 scope=json.loads((HERE/'SCOPE_READY.json').read_text());target=json.loads((HERE/'TARGETS.json').read_text());spec=json.loads((HERE/'PRESPECIFIED_READY.json').read_text());oracle=json.loads((HERE/'EXPECTED_READY.json').read_text());ad=json.loads((BASE/'中控/新中控接手_2026-12-01/PRICE265首次真实验收方法与输入采用_v1.json').read_text())
 assert type(native) is int and str(native) in target['targets'] and native%64==44;days=target['targets'][str(native)];targets={native:days}
 base=annual.PRODUCER.frozen_base();batch=base.module(pin(base.BASE),'_2022_original_batch_scope');complete,=[r for r in scope['input_controls'] if Path(r['path']).name=='INPUT_COMPLETE.json']
 req=dict(stage='calculation_correctness_only',efficacy_authorized=False,mode='prepared_real',year='2022',bucket=44,sources=265,components=316,component_keys=316*len(days),task_id=f'tech265.44.2022.{native}',family='PRICE265',snapshot='B54_REAL_D74_C89_2022_44_GOAL_V1',code=dict(batch=pin(base.BASE),codec=pin(base.CODEC)),component_catalog=pin(batch.PLAN),calendar=scope['calendar'],native_index=scope['native_index'],input_complete=complete,parts=scope['parts'],target_sha256=digest({str(native):days}),endpoint_block=4,chunk_days=4,stc_profile=annual.PRODUCER.STC_PROFILE,production_profile=annual.PRODUCER.REAL_PROFILE,reference_only_profile=annual.PRODUCER.REFERENCE,prepared_encoded_cap=scope['prepared_bytes'],arrow_cap=128<<20,codec_cap=32<<20,rss_cap=1<<30,output_cap=256<<20,disk_reserve=8<<30,threads=2,input_manifest_sha256=digest([pin(HERE/'SCOPE_READY.json'),pin(HERE/'TARGETS.json'),pin(HERE/'PRESPECIFIED_READY.json'),pin(HERE/'EXPECTED_READY.json'),complete,*scope['parts']]))
 spec=spec|dict(appointments={a['observation_session']:a for a in target['appointments']})
 return annual,entry,WireBook,base,req,spec,oracle,targets

def compute(native):
 annual,entry,book,base,req,spec,oracle,targets=basis(native);out=HERE/'runs'/str(native);folder=out/str(native);before={str(p):pin(p) for p in folder.glob('block_*/COMMIT.json')};total=(len(targets[native])+3)//4
 if (folder/'source_frame').exists():
  forbidden={r['path'] for r in req['parts']}
  def no_prepared_reopen(event,args):
   if event=='open' and isinstance(args[0],(str,bytes,os.PathLike)) and os.fsdecode(args[0]) in forbidden:raise PermissionError('Existing native continuation cannot reopen prepared parts')
  sys.addaudithook(no_prepared_reopen)
 out.parent.mkdir(exist_ok=True);annual.Book=book;result=annual.run(req,out,appointments=list(spec['appointments'].values()),targets=targets,stop_after=None if total-len(before)<=12 else 12)
 for path,ref in before.items():assert pin(Path(path))==ref,'PRIOR_ACCEPTED_BLOCK_DRIFT'
 return result

def check(native,*,allow_empty=False):
 annual,entry,book,base,req,spec,oracle,targets=basis(native);out=HERE/'runs'/str(native);stc=oracle['stc_expected_rows'];samples=[r for r in oracle['expected_rows']+stc if r['key'][1]==f'SHARADAR:{native}' and r['key'][0] in targets[native]];wanted=len(samples);assert wanted>0 or allow_empty,'SMOKE_NATIVE_MUST_HAVE_FROZEN_SAMPLES'
 source=Path(entry.__file__);raw=source.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='check_product');code=ast.get_source_segment(raw,node);old='    wanted=16 if len(targets)==1 else 56';assert code.count(old)==1;code=code.replace(old,'    wanted=EXPECTED_FROZEN_SUBSET_COUNT')
 ref=PIPE/'validation/price265_2010_44/stc_supplement/stc_reference.py';import importlib.util;sp=importlib.util.spec_from_file_location('_2022_original_stc_checker',ref);checker=importlib.util.module_from_spec(sp);sp.loader.exec_module(checker)
 ns=vars(entry)|dict(Book=book,EXPECTED_FROZEN_SUBSET_COUNT=wanted);exec(compile(code,str(source)+':exact2022_prespecified_count','exec'),ns);counts=ns['check_product'](base,req,spec,oracle,stc,checker,targets,out)
 r=dict(status='2022_SINGLE_NATIVE_STRUCTURE_AND_FROZEN_SAMPLES_PASSED',native=native,counts=counts,ready=pin(out/'READY.json'),expected=pin(HERE/'EXPECTED_READY.json'),checker_source=pin(source),adaptation='Only original fixed16/56 sample count replaced with exact frozen subset count;comparison and full-grid checks unchanged',all_keys_independent_arithmetic=False,full_history_complete=False,efficacy_authorized=False,effects=False)
 with (HERE/f'CHECK_{native}.json').open('x') as f:json.dump(r,f,ensure_ascii=False,indent=2)
 return r
