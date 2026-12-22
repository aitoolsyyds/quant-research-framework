"""Original factory/input/arrayQA dispatch only, fixed2013..2023, no quotes/factor framework."""
from pathlib import Path
import importlib.util,sys,json,os,time,hashlib
H=Path(__file__).absolute().parent;G=H.parent;P=G/'cross26_remaining_years_preparation_v1';YEARS=tuple(str(y)for y in range(2013,2024))

def need(ok,why):
 if not ok:raise ValueError(why)

def pin(p):
 p=Path(p);h=hashlib.sha256()
 with p.open('rb')as f:
  for b in iter(lambda:f.read(2<<20),b''):h.update(b)
 return dict(path=str(p),bytes=p.stat().st_size,sha256=h.hexdigest())

def doc(p):return json.loads(Path(p).read_text())
def checked(r):p=Path(r['path']);need(p.name!='dependency_windows.json'and pin(p)==r,'EXACT_SOURCE_PIN');return p

def load(p,name):
 s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m

def task(year):need(year in YEARS,'ONLY_SUPPORTED2013_2023');return f'cross26.{year}.bucket00.input'
def owner(year):task(year);return P/year/'bucket_00'
def native_root(year):task(year);return H/'years'/year

def atomic(p,data):
 p.parent.mkdir(parents=True,exist_ok=True);temp=p.with_name(p.name+f'.{os.getpid()}.{time.time_ns()}.tmp')
 with temp.open('xb')as f:f.write((json.dumps(data,ensure_ascii=False,indent=2)+'\n').encode());f.flush();os.fsync(f.fileno())
 try:os.link(temp,p)
 finally:temp.unlink()
 fd=os.open(p.parent,os.O_RDONLY)
 try:os.fsync(fd)
 finally:os.close(fd)
 return pin(p)

def geometry(year):
 task(year);row=next(r for r in doc(P/'YEAR_GEOMETRY.json')['years']if r['year']==year)
 need(row['gaps']==[]and row['namespace2_natives']==[]and row['candidate_axis']==21052 and row['shape']==[row['carrier_union_natives'],row['calendar_sessions'],5]and row['derived_budget_formula_bytes']<=256<<20,'ORIGINAL_INDEPENDENT_YEAR_GEOMETRY_BUDGET')
 return row

def verify_metadata(year):
 row=geometry(year);m=load(P/'entry.py','_original_year_input_context_'+year);r,b=m.context(owner(year));cal=m.common.doc(r['input']['calendar'])['calendar'];dates=[x['period_id']for x in cal]
 need(r['scope']['year']==year and r['scope']['bucket']==0 and r['scope']['candidates']==21052 and b['shape']==row['shape']and b['derived_budget_formula_bytes']==row['derived_budget_formula_bytes'] and b['reference_candidate_axis']==21052 and b['all64_outputs_in_carrier']is True and b['namespace2_required']is False,'SCOPE_SHAPE_REFERENCE_SOURCE')
 need(dates[0]==row['input_first']and dates[-1]==row['input_last']and len(dates)==row['calendar_sessions']and cal[-1]['input_ready_at']==row['last_input_ready_at']and dates.index(r['scope']['first'])==250 and max(s['full_slots']for s in r['sources'])==251,'FULL_WINDOW_AND_YEAR_SPECIFIC_TERMINAL')
 need(r['caps']['rss_bytes']==1<<30 and r['caps']['threads']==2 and r['caps']['output_bytes']==256<<20 and r['caps']['derived_bytes']==256<<20 and r['caps']['bucket_buffer_bytes']==128<<20 and all(s['encoded_bytes']<=r['caps']['bucket_buffer_bytes']for s in b['readset']),'ORIGINAL_RESOURCE_CAPS_NO_RAISE')
 return r,b

def dispatch(year,kind,actual_task):
 need(actual_task==task(year)and kind in {'metadata','prepare','input_qa'},'INPUT_ONLY_DECLARED_YEAR_PHASE')
 for ref in doc(H/'RELEASE.json')['pins']:checked(ref)
 if kind=='metadata':
  geometry(year);need(not owner(year).exists(),'NO_METADATA_OVERWRITE');sys.path.insert(0,str(P));factory=load(P/'scope_factory.py','_original_scope_factory_'+year);return dict(owner=str(factory.materialize_scope(year,0,owner(year))),input_pass=False)
 verify_metadata(year);m=load(P/'entry.py','_original_input_entry_'+year)
 if kind=='prepare':return m.prepare_inputs(owner(year),permit_real=True)
 d=native_root(year)/'native'/task(year);return m.verify_prepared(owner(year),m.common.pin(d/'prepare.launch.json'),m.common.pin(d/'prepare.exit.json'))
