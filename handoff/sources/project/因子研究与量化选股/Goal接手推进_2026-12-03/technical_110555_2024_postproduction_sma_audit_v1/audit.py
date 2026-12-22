"""Five additional postproduction SMA30 checks; original GOLD0 and production remain immutable."""
from pathlib import Path
from datetime import datetime
from collections import Counter
from types import ModuleType
from hashlib import sha256
import json,sys,os,ast,importlib.util
H=Path(__file__).resolve().parent;G=H.parent;ROOT=G.parent;PIPE=ROOT/'本地自动流水线_2026-12-03';OWN=G/'technical_ns2_production_candidate_v3/scopes/bucket_27/2024/ns1';EXEC=G/'technical_110555_2024_execution_v1';ORIG=PIPE/'validation/price265_2010_44';NATIVE=110555

def doc(p):return json.loads(Path(p).read_bytes())
def pin(p):
 p=Path(p);assert p.resolve()==p and 'dependency_windows'not in p.name;raw=p.read_bytes();return dict(path=str(p),bytes=len(raw),sha256=sha256(raw).hexdigest())
def checked(ref):assert pin(ref['path'])==ref,'PIN_DRIFT';return Path(ref['path'])
def load(path,name):
 s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m
def save(path,j):
 with Path(path).open('x')as f:json.dump(j,f,ensure_ascii=False,indent=2);f.write('\n')
 return pin(path)
def admission():
 for ref in doc(H/'CODE_RELEASE.json')['pins']:checked(ref)
 selection=doc(H/'SAMPLE_SELECTION.json')
 for ref in selection['pins']:checked(ref)
 term=doc(EXEC/'TERMINAL.json');assert term['native']==NATIVE and term['keys']==79632 and term['original_numeric_samples']==0 and len(term['phases'])==6
 sys.path.insert(0,str(PIPE/'scheduler_v2'));proc=load(PIPE/'scheduler_v2/processes.py','_extra_sma_original_processes')
 for phase in term['phases']+[term['check_phase']]:
  l=doc(checked(phase['launch']));e=doc(checked(phase['exit']));assert e['source']=='OWN_SUBPROCESS_WAIT'and type(e['native_exit'])is int and e['native_exit']==0 and e['reason']is None and e['pid']==l['pid']and e['identity']==l['identity']and l['rss_cap']==1<<30 and e['peak_sampled_rss']<=1<<30
  actual=proc.process_identity(e['pid']);assert actual is None or list(actual)!=e['identity'],'WAIT_ORIGINAL_PRODUCER_OR_CHECK_STILL_LIVE'
 assert selection['source_spec']['parameters']=={'optInTimePeriod':30}and selection['original_numeric_sample_count']==0 and selection['postproduction']is True and len(selection['samples'])==5
 return selection

def expected():
 selection=admission();out=H/'expected';out.mkdir();sys.path.insert(0,str(ORIG));import oracle;import plan as p
 p.HERE=out;p.YEAR='2024';p.BUCKET=27;p.END='2024-12-31';p.OPENED=set();p.LEDGER=[]
 meta=doc(OWN/'SCOPE_READY.json');req=doc(OWN/'requests/110555.json');assert meta['calendar']==req['calendar']and meta['native_index']==req['native_index']and meta['parts']==selection['input_parts']==req['parts'];p.BODY_CAP=meta['prepared_bytes']+meta['qual_npz']['bytes']
 clocks=p.calendar(meta);dates=list(clocks);positions={d:i for i,d in enumerate(dates)};index=p.document(meta['native_index']);assert index['observations']['110555']==selection['input_native_mapping']
 core=oracle.load_public(oracle.B129,oracle.B129_SHA,'_extra_sma_independent_original_literals');frame=oracle.load_public(oracle.C89,oracle.C89_SHA,'_extra_sma_independent_original_frame_hash');oracle.pa.set_cpu_count(2);oracle.pa.set_io_thread_count(2)
 coords=selection['samples'];plan=dict(coordinates=coords,indexed_first_physical_by_target={'110555':selection['indexed_first_day']})
 p.store(out/'QUOTE_READ_STARTED.json',dict(status='POSTPRODUCTION_EXTRA_ROOT_AUDIT_QUOTE_READ',selection=pin(H/'SAMPLE_SELECTION.json'),pid=os.getpid(),original_GOLD0_unchanged=True,producer_output_value_reads=0,quote_parts=meta['parts']))
 frames,audited=oracle.read_selected(meta,plan,index,clocks,frame);ad=doc(ROOT/'中控/新中控接手_2026-12-01/PRICE265首次真实验收方法与输入采用_v1.json');rows=[];leaves=[]
 for c in coords:
  day=c['day'];assert dates[positions[day]-29:positions[day]+1]==c['window_dates'];cutoff=datetime.fromisoformat(c['appointment']['score_at']);z=oracle.derive('TALIB::SMA',NATIVE,day,selection['indexed_first_day'],dates,positions,frames[NATIVE],clocks,cutoff,core);deps=z.pop('dependencies');assert len(deps)==30 and [r[0]for r in deps]==c['window_dates'];key=c['key'];hashed=p.digest(deps);leaves.append(dict(key=key,sha256=hashed,ordered_close_role_dependencies=deps));rows.append(dict(key=key,reason_labels=['POSTPRODUCTION_EXTRA_ROOT_AUDIT',c['selection_label']],signal_available_at=cutoff.isoformat(),qualification_asof_at=clocks[day].isoformat(),actual_available_at=None,actual_published_at=None,ordered_dependency_sha256=hashed,dependency_count=30,seed_boundary_is_ipo=False,profile=ad['method_profiles']['finite_sources'],**z))
 assert oracle.TOLERANCE==selection['original_tolerance'];dependency=p.store(out/'ordered_dependencies.json',leaves);read=p.store(out/'read_ledger.json',dict(events=p.LEDGER,frame_verification=audited,producer_output_opens=0,raw_archive_opens=0,math='original independent Fraction-from-float SMA30',threads=2,peak_rss=p.peak_rss()))
 ready=dict(status='FROZEN_POSTPRODUCTION_EXTRA_SMA_EXPECTATIONS_NOT_ORIGINAL_GOLD',postproduction=True,before_production=False,selection=pin(H/'SAMPLE_SELECTION.json'),expected_rows=rows,stc_expected_rows=[],ordered_dependencies=dependency,read_ledger=read,tolerance=selection['original_tolerance'],original_GOLD0_unchanged=True,counts=dict(Counter(r['state']for r in rows)),all_keys_independent_arithmetic=False,formal_credit=0,efficacy_authorized=False)
 return p.store(out/'EXTRA_EXPECTED.json',ready)

def compare():
 selection=admission();extra=doc(H/'expected/EXTRA_EXPECTED.json');assert extra['selection']==pin(H/'SAMPLE_SELECTION.json')and extra['before_production']is False and extra['postproduction']is True;checked(extra['ordered_dependencies']);checked(extra['read_ledger']);assert{tuple(r['key'])for r in extra['expected_rows']}=={tuple(c['key'])for c in selection['samples']}
 sys.path.insert(0,str(G/'technical_ns2_production_candidate_v3'));prod=load(G/'technical_ns2_production_candidate_v3/production.py','_extra_sma_original_production_reader_binding');adapter=prod.binding(OWN);annual,entry,book,base,req,spec,old_gold,targets=adapter.basis(NATIVE);assert req==doc(OWN/'requests/110555.json')and old_gold['tolerance']==extra['tolerance']and not[r for r in old_gold['expected_rows']+old_gold['stc_expected_rows']if r['key'][1]=='SHARADAR:110555']
 source=Path(entry.__file__);raw=source.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='check_product');original=ast.get_source_segment(raw,node);site='    wanted=16 if len(targets)==1 else 56';assert original.count(site)==1;changed=original.replace(site,'    wanted=EXTRA_FIXED_SAMPLE_COUNT');assert ast.dump(ast.parse(changed.replace('    wanted=EXTRA_FIXED_SAMPLE_COUNT',site)))==ast.dump(ast.parse(original))
 checker=load(ORIG/'stc_supplement/stc_reference.py','_extra_sma_unchanged_original_stc_visitor');ns=vars(entry)|dict(Book=book,EXTRA_FIXED_SAMPLE_COUNT=5);exec(compile(changed,str(source)+':postproduction_five_extra_samples_only','exec'),ns);counts=ns['check_product'](base,req,spec,extra,[],checker,targets,OWN/'runs/110555');assert counts['structure']['checked']==79632 and counts['structure']['differences']==0 and counts['numeric']==dict(mode='prespecified_sample',checked=5,expected=5,differences=0)
 admission();result=dict(status='POSTPRODUCTION_FIVE_EXTRA_SMA_ORIGINAL_COMPARATOR_PASSED_NOT_ORIGINAL_GOLD',native=NATIVE,year='2024',pid=os.getpid(),selection=pin(H/'SAMPLE_SELECTION.json'),extra_expected=pin(H/'expected/EXTRA_EXPECTED.json'),counts=counts,numeric_label_correction='The original comparator field says prespecified_sample; these5 were fixed after production and before audit value reads, not original GOLD',original_numeric_sample_count=0,additional_postproduction_samples=5,additional_finite_arithmetic_cases=sum(r['state']=='FINITE'for r in extra['expected_rows']),original_GOLD0_unchanged=True,all_keys_independent_arithmetic=False,tolerance=extra['tolerance'],checker_source=pin(source),private_change='only original16/56 count to exact5; all original grid/clock/dependency/metadata/raw comparator assertions remain',factor_production_calls=0,formal_credit=0,efficacy_authorized=False)
 save(H/'EXTRA_QA_RESULT.json',result);return result
