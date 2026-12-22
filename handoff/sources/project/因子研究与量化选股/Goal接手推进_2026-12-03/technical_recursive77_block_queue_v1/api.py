"""Original full77 producer bound to new block layout owner and exact stopped-source evidence."""
from pathlib import Path
from types import FunctionType
import sys,importlib.util,json
H=Path(__file__).resolve().parent;G=H.parent;R=G/'technical_recursive77_recovery_queue_v3';L=G/'technical_recursive77_block_layout_v1';AUDIT=G/'technical_recursive77_block240_source_audit_v1'
def load(path,name):
 s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m
sys.path.insert(0,str(R));A=load(R/'api.py','_block_queue_original_light_api');pin,checked,doc,save=A.pin,A.checked,A.doc,A.save

def index():return A.index()
def scope(path,require_root=True):
 path=Path(path);block=next(x for x in[path,*path.parents]if x.name in {r['id']for r in index()['scopes']});row=next(r for r in index()['scopes']if r['id']==block.name);ref=doc(block/'PLAN_REF.json');assert ref==row['source_scope_plan'];p=doc(checked(ref));assert A.canonical(p)==row['full_record_canonical_sha256']
 if require_root:control()
 return p,row

def view(path,require_root=True):
 p,row=scope(path,require_root);path=Path(path)
 if path.parent.name=='days':
  day=path.name;assert day in p['days'];q=p|dict(days=[day],keys=107,original_gold_keys=[k for k in p['original_gold_keys']if k[0]==day],task=p['task']+'.'+day.replace('-',''));assert doc(path/'DAY_VIEW.json')==dict(frozen_block_plan=row['source_scope_plan'],day=day,task=q['task'],keys=107,original_gold_keys=q['original_gold_keys'],original_full_seed_history=True);return q,row
 return p,row

def control():
 for ref in doc(H/'RELEASE.json')['pins']:checked(ref)
 plan=doc(H/'EXECUTION_SCOPE.json');root=doc(L/'ROOT_LAYOUT_PILOT_ACCEPTANCE.json');assert root['status']=='ROOT_ACCEPTED_TWO_FRAGMENT_LOSSLESS_LAYOUT_AND_SEPARATE_PROCESS_COLD_RESTORE_ONLY'and root['keys']==749 and plan['root_layout']==pin(L/'ROOT_LAYOUT_PILOT_ACCEPTANCE.json')and plan['source_index']==pin(R/'SCOPE_INDEX.json')and plan['partial_source_audit']==pin(AUDIT/'AUDIT_RESULT.json');return plan

def budget(p):
 old=A.budget(p);return A.A.BudgetMetadata(p['id'],old.master_pin,old.roots+(H,L,AUDIT,G/'technical_recursive77_block_layout_cold_v1'),old.adopted_payloads,old.output_cap,old.disk_reserve)
def annual_guard(p):return A.A.stat_budget(budget(p))
def selection(kind,p):
 control();assert kind in['compute','storage']and p['id']in control()['allowed_blocks']
def preflight(path,require_root=True):
 p,row=scope(path,require_root)
 for ref in p['source_pins']:checked(ref)
 annual_guard(p);return p

def bound(path,require_root=True):
 full,row=scope(path,require_root);p,_=view(path,require_root);inspection=doc(AUDIT/'AUDIT_RESULT.json');assert inspection['sources']==69 and inspection['keys']==94 and inspection['old_native_reason']is None and inspection['interruption_kind']=='ROOT_INTENTIONAL_STOP_NOT_ORIGINAL_RESOURCE_FAILURE'
 # Original code/private source-boundary adapter retained. New Dec18 inspection cannot alias old Dec24.
 fn=FunctionType(A.bound.__code__,A.bound.__globals__|dict(budget=budget,selection=selection,inspection=lambda:inspection,scope=lambda *a,**k:(full,row)),A.bound.__name__,A.bound.__defaults__,A.bound.__closure__)
 ns,proof=fn(path,False);ns['TASK']=p['task'];count=sum(g['keys'][0][0]in p['days']for g in inspection['groups']);proof['recovery'].update(inherited_sources=count,partial_source_audit=pin(AUDIT/'AUDIT_RESULT.json'),layout='ORIGINAL_7TABLES_BLOCK_YEAR_BOOK_CHAIN_V1');return ns,proof

def initial_chain():
 r=doc(L/'RESULT.json');assert r['keys']==749 and r['not_two_full265_blocks']and r['formula_calls']==0
 return [b['commit']for b in r['blocks']]

def iter_rows(reader,c,commit,folder,book,window):
 """Original Reader loop with an observation yield; original end checks still execute."""
 import ast,inspect,textwrap
 original=type(reader).__call__;fn=ast.parse(textwrap.dedent(inspect.getsource(original))).body[0];sites=[n for n in ast.walk(fn)if isinstance(n,ast.For)and isinstance(n.target,ast.Name)and n.target.id=='row'and isinstance(n.iter,ast.Call)and ast.unparse(n.iter.func)=='c.decode'];assert len(sites)==1;sites[0].body.append(ast.Expr(value=ast.Yield(value=ast.Name(id='row',ctx=ast.Load()))));ast.fix_missing_locations(fn);ns=original.__globals__.copy();exec(compile(ast.Module(body=[fn],type_ignores=[]),original.__code__.co_filename+':observation_yield_only','exec'),ns);yield from ns[original.__name__](reader,c,commit,folder,book,window,absorb=False)


def total_bytes(p):
 snapshot=budget(p);files={}
 for root in snapshot.roots:
  for f in root.rglob('*'):
   if '__pycache__'in f.parts:continue
   try:
    if f.is_file():files[str(f.resolve())]=f.stat().st_size
   except FileNotFoundError:
    assert f.is_relative_to(H),'IMMUTABLE_OLD_SOURCE_DISAPPEARED'
 for path,n,sha in snapshot.adopted_payloads:
  size=path.stat().st_size;assert size==n;files[str(path)]=size
 return sum(files.values())
# Explicit aliases required by unchanged original capacity/test helpers.
V1=A.V1
FINITE=A.B.FINITE
O=A.B.O
