"""Private metadata/sample binding of accepted original recursive compute and storage."""
from pathlib import Path
import ast,importlib.util,json,shutil
H=Path(__file__).resolve().parent;G=H.parent;HERE=H;GOAL=G;OLD=G/'technical_recursive_block248_three_dates_v1';FINITE=G/'technical_finite209_remaining_queue_v3'
def load(p,n):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);__import__('sys').modules[n]=m;s.loader.exec_module(m);return m
module=load
O=load(OLD/'recover.py','_original_recursive_three_date');pin,checked,doc,save=O.pin,O.checked,O.doc,O.save

def control():
 for r in doc(H/'RELEASE.json')['pins']:checked(r)
 return doc(H/'PLAN.json')

def annual_guard(p):
 master=doc(H/'PLAN.json');roots=[H,FINITE,OLD,G/'technical_block248_composite_assembly_v1',G/'technical_recursive_20240102_preparation_v1',G/'technical_finite_remaining_queue_v1',G/'technical_finite188_20240103_candidate_v1',G/'technical_finite_date_queue_v1',G/'technical_finite_first8_preparation_v1']
 files={str(f.resolve()):f.stat().st_size for root in roots for f in root.rglob('*')if f.is_file()and'__pycache__'not in f.parts}
 for r in master['adopted_payloads']:files[r['path']]=Path(r['path']).stat().st_size
 total=sum(files.values());assert total<=256<<20 and shutil.disk_usage(H).free>=p['disk_reserve'],'SHARED_ANNUAL_FINITE_RECURSIVE256MIB';return total

def preflight(scope):
 master=control();p=doc(Path(scope)/'PLAN.json');assert p in master['blocks'] and 1<=len(p['days'])<=4 and p['days']==sorted(p['days'],reverse=True) and p['keys']==107*len(p['days']) and len(p['sources'])==77
 for r in p['source_pins']:checked(r)
 root=doc(FINITE/'ROOT_ALL62_FINITE_ACCEPTANCE.json');assert (root['keys'],root['days'],root['scopes'])==(51414,246,62)
 annual_guard(p);return p

def selection(kind,p):
 r=doc(H/'ROOT_SELECTION.json');assert r['status']=='ROOT_RECURSIVE77_BOUNDED_PILOT_SELECTED' and r['release']==pin(H/'RELEASE.json')and r['plan']==pin(H/'PLAN.json')and kind in r['phases']and p['id']in r['allowed_blocks'],'EXACT_SELECTED_VERSION_PHASE_SCOPE'

def bound(scope):
 scope=Path(scope);raw=(OLD/'recover.py').read_text();ns=vars(O)|dict(H=scope,TASK=doc(scope/'PLAN.json')['task'],guard=annual_guard,selection=selection);proof={}
 for name in ['compute','storage']:
  fn=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name==name);source=ast.get_source_segment(raw,fn);text=source;edits=[]
  def edit(old,new):
   nonlocal text
   assert text.count(old)==1,('EXACT_RECURSIVE_SITE',name,old,text.count(old));text=text.replace(old,new);edits.append((old,new))
  if name=='compute':
   edit('keys=321','keys=p["keys"]');edit('THREE_DATES_RECURSIVE321_CANONICAL_SINK_COMPLETE_PENDING_COLD_STORAGE_NOT_FULL_BLOCK','RECURSIVE_BLOCK_CANONICAL_SINK_PENDING_COLD_NOT_FULL265')
  else:
   edit('len(expected)==321 and len(groups)==231','len(expected)==p["keys"] and len(groups)==77*len(p["days"])');edit('keys=321','keys=p["keys"]');edit('original_numeric_samples=0','original_numeric_samples=len(found)')
   edit('THREE_DATES_RECURSIVE321_COLD_GROUP_STRUCTURE_VERIFIED_ZERO_ORIGINAL_GOLD_NOT_FULL_BLOCK','RECURSIVE_BLOCK_COLD_STRUCTURE_AND_ORIGINAL_GOLD_NOT_FULL265')
   edit('cold=WireBook(c);cold_reader=Reader(compact);seen=set();states=Counter()',"oracle=doc(checked(p['oracle']));samples={tuple(x['key']):x for x in oracle['expected_rows']+oracle['stc_expected_rows']if x['key'][0]in p['days']and x['key'][1]=='SHARADAR:109467'and x['key'][2]in p['sources']};assert sorted(map(list,samples))==p['original_gold_keys'];deps={tuple(x['key']):x['ordered_close_role_dependencies']for x in doc(checked(oracle['ordered_dependencies']))if tuple(x['key'])in samples};found=set();visit_sample,_=qa.original_visit(entry,samples,deps,oracle,checker,found);cold=WireBook(c);cold_reader=Reader(compact);seen=set();states=Counter()")
   edit("core.validate_rows([row],catalog,{});assert row['origin']","core.validate_rows([row],catalog,{});visit_sample(row);assert row['origin']")
   edit('assert seen==expected and window.arrow_bytes+','assert found==set(samples)\n assert seen==expected and window.arrow_bytes+')
  reverse=text
  for old,new in reversed(edits):assert reverse.count(new)==1;reverse=reverse.replace(new,old)
  assert ast.dump(ast.parse(reverse),include_attributes=False)==ast.dump(ast.parse(source),include_attributes=False)
  names=['base.runtime','rt[3].cache_rows','annual.PRODUCER.clip','annual.MATCH.candidate.endpoint_scope','annual.MATCH.candidate.using_reuse','pool.require_scope','bind','run','SourceSink','sink.finish','c.encode','book.pack','reader','cold_reader']
  calls=lambda s:[ast.dump(n,include_attributes=False)for n in ast.walk(ast.parse(s))if isinstance(n,ast.Call)and ast.unparse(n.func)in names]
  assert calls(source)==calls(text),'ORIGINAL_NUMERICAL_SINK_BOOK_CALLS_UNCHANGED';exec(compile(text,str(OLD/'recover.py')+':counts_and_original_sample_visitor','exec'),ns);proof[name]=dict(reverse_AST_exact=True,numerical_sink_book_calls_exact=True,edits=len(edits))
 return ns,proof
