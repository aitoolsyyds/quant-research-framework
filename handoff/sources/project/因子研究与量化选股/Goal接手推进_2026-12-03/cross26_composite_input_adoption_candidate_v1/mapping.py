"""Read-only versioned source mapping: no input, oracle, factor or ledger dispatch."""
from pathlib import Path
import importlib.util,json,sys,ast
H=Path(__file__).resolve().parent;G=H.parent;Q=G/'cross26_2013_2023_input_queue_candidate_v1';NEW=G/'cross26_2021_2023_input_queue_candidate_v1';REC=G/'cross26_2020_input_recovery_candidate_v1'
def load(p,n):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
C=load(G/'cross26_2013_2023_expected_queue_candidate_v1/controller.py','_original_expected_input_metadata_adoption_only');pin,checked,need=C.pin,C.checked,C.need

def doc(p):return json.loads(Path(p).read_text())
def controls():
 for r in doc(H/'RELEASE.json')['pins']:checked(r)
 need((Q/'FAILED.json').exists(),'ORIGINAL_QUEUE_FAILURE_MUST_REMAIN_VISIBLE')

def receipt_functions(entry):
 ns=dict(E=entry,Path=Path,G=G);tree=ast.parse((Q/'run.py').read_text())
 for name in ['native','file_stamp','accepted_input']:
  f=next(n for n in tree.body if isinstance(n,ast.FunctionDef)and n.name==name);exec(compile(ast.Module(body=[f],type_ignores=[]),str(Q/'run.py')+':composite_readback_only','exec'),ns)
 return ns

def admitted2020():
 root=doc(REC/'ROOT_INPUT_ACCEPTANCE.json');r,b=C.E.verify_metadata('2020');cpref=pin(REC/'shared_market/INPUT_READY.json');cp=doc(cpref['path']);qa=doc(REC/'INPUT_QA.json');need(root['status']=='ROOT_ISOLATED2020_INPUT_ARRAYS_NATIVE0_ACCEPTED_NOT_FACTOR' and root['capsule']==cpref and root['input_qa']==pin(REC/'INPUT_QA.json') and root['files']==cp['files'] and root['shape']==cp['shape']==b['shape']==[2737,504,5] and root['source_containers']==len(cp['read_ledger'])==731 and qa['capsule']==cpref and cp['request']==pin(C.own('2020')/'REQUEST.json') and cp['model']==r['input'] and cp['native_columns']==b['native_columns'],'EXACT_ROOT2020_ISOLATED_INPUT_MAPPING')
 d=REC/'native/cross26.2020.bucket00.input.recovery';n={}
 for kind,pid in [('prepare',90044),('input_qa',95087)]:
  l=doc(d/(kind+'.launch.json'));e=doc(d/(kind+'.exit.json'));need(e['source']=='OWN_SUBPROCESS_WAIT' and e['native_exit']==0 and e['reason']is None and e['pid']==l['pid']==pid and e['identity']==l['identity'] and l['rss_cap']==1<<30 and e['peak_sampled_rss']<=1<<30 and l['argv']==[str(C.PY),'-B','-u',str(REC/'recover.py'),kind,'cross26.2020.bucket00.input.recovery'],'EXACT_NEW2020_NATIVE_OWNER');n[kind]=dict(launch=pin(d/(kind+'.launch.json')),exit=pin(d/(kind+'.exit.json')))
 need(qa['prepare_exit']==n['prepare']['exit'],'NEW2020_QA_NATIVE_SOURCE');buffers=[C.ns['file_stamp'](ref)for ref in cp['files']]
 return dict(year='2020',kind='ROOT_ADOPTED_ISOLATED_INPUT_ORIGINAL_METADATA_REUSED',request=pin(C.own('2020')/'REQUEST.json'),capsule=cpref,input_qa=pin(REC/'INPUT_QA.json'),root_adoption=pin(REC/'ROOT_INPUT_ACCEPTANCE.json'),native=n,buffers=buffers,expected_consumer_redirect_required=True,old_partial_source_used=False,buffer_payload_rehashed=False,raw_quote_reads=0)

def admission(year):
 controls();need(year in tuple(map(str,range(2013,2024))),'FIXED_COMPOSITE_YEARS')
 if int(year)<=2019:
  receipt=Q/'years'/year/'ACCEPTED_INPUT.json';now=C.accepted_input(year);need(doc(receipt)==now,'ORIGINAL_PASSED_INPUT_UNCHANGED');return dict(year=year,kind='EXACT_OLD_SUCCESSFUL_INPUT_OWNER_NOT_OLD_QUEUE_SUCCESS',receipt=pin(receipt),source=now,old_queue_failure_preserved=pin(Q/'FAILED.json'))
 if year=='2020':return admitted2020()
 e=load(NEW/'entry.py','_new_input_entry_'+year);path=NEW/'years'/year/'ACCEPTED_INPUT.json'
 if not path.exists():return dict(year=year,status='PENDING_NEW_NATIVE_INPUT_NO_FAKE_HASH',future_receipt_path=str(path),native_owner=str(NEW/'years'/year))
 now=receipt_functions(e)['accepted_input'](year);need(now==doc(path),'NEW_YEAR_ACTUAL_NATIVE_METADATA_QA');return dict(year=year,kind='EXACT_NEW3_INPUT_OWNER',receipt=pin(path),source=now)
if __name__=='__main__':
 assert len(sys.argv)==2;print(json.dumps(admission(sys.argv[1]),ensure_ascii=False))
