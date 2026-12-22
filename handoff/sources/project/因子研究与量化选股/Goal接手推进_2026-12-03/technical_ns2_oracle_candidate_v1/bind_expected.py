"""Private scope binding of the existing independent main; no producer imports."""
from pathlib import Path
from types import ModuleType,FunctionType,SimpleNamespace
import ast,sys,json,hashlib,os
import reader
H=Path(__file__).resolve().parent

def checked(ref):
 p=Path(ref['path']);raw=p.read_bytes();assert len(raw)==ref['bytes']and hashlib.sha256(raw).hexdigest()==ref['sha256'];return p

def independent_modules(own):
 refs=json.loads((H/'SOURCE_PINS.json').read_text());planpath=checked(refs['original_plan']);p=ModuleType('_independent_ns2_plan');p.__file__=str(planpath);exec(compile(planpath.read_text(),str(planpath),'exec'),vars(p))
 p.HERE=own
 oraclepath=checked(refs['original_oracle']);tree=ast.parse(oraclepath.read_text());imports=[n for n in tree.body if isinstance(n,ast.Import)and len(n.names)==1 and n.names[0].name=='plan'and n.names[0].asname=='p'];assert len(imports)==1;tree.body.remove(imports[0])
 oracle=ModuleType('_independent_ns2_oracle_math');oracle.__file__=str(oraclepath);oracle.p=p;exec(compile(ast.fix_missing_locations(tree),str(oraclepath),'exec'),vars(oracle))
 # Numerical derive code and mathglobals are unchanged except typed dependency
 # locator leaf. Its valid_close/window_result/STC references remain original.
 def leaf(n,d,observed,clocks,cutoff,core):return reader.independent_leaf(p,n,d,observed,clocks,cutoff,core)
 original=oracle.derive;oracle.derive=FunctionType(original.__code__,dict(original.__globals__,leaf=leaf),original.__name__,original.__defaults__,original.__closure__);oracle.derive.__kwdefaults__=original.__kwdefaults__
 oracle.read_selected=lambda meta,plan,index,clocks,frame:reader.read_selected(p,reader.Binding.real(p,meta),meta,plan,index,clocks,frame)
 return p,oracle

def bound(own):
 refs=json.loads((H/'SOURCE_PINS.json').read_text());path=checked(refs['existing_expected']);spec=ModuleType('_private_expected_scope');spec.__file__=str(path);exec(compile(path.read_text(),str(path),'exec'),vars(spec))
 scope=json.loads((own/'SCOPE_READY.json').read_text());spec.HERE=own;spec.YEAR=scope['year'];spec.BUCKET=scope['bucket'];spec._ns2_independent_modules=independent_modules
 raw=path.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='main');code=ast.get_source_segment(raw,node)
 substitutions=[("p.YEAR='2012';p.BUCKET=44;p.END='2012-12-31'","p.YEAR=YEAR;p.BUCKET=BUCKET;p.END=YEAR+'-12-31'"),("year='2012',bucket=44","year=YEAR,bucket=BUCKET"),("status='FROZEN_INDEPENDENT_PRICE_EXPECTED_2012_BUCKET44'","status=f'FROZEN_INDEPENDENT_PRICE_EXPECTED_{YEAR}_BUCKET{BUCKET}'")]
 if scope['mode']=='ns2':substitutions.append(("sys.path.insert(0,str(ORIG));import oracle;import plan as p","p,oracle=_ns2_independent_modules(HERE)"))
 else:assert scope['mode']=='ns1'
 for old,new in substitutions:assert code.count(old)==1,(old,code.count(old));code=code.replace(old,new)
 exec(compile(code,str(path)+':scope_and_ns2_input_reader_only','exec'),vars(spec));spec.PATCHES=substitutions
 return spec

def main(own):
 scope=json.loads((own/'SCOPE_READY.json').read_text());assert scope['bucket']in[27,30]and scope['year']in['2024','2025']and scope['mode']in['ns1','ns2']
 assert scope['prespecified']['path']==str(own/'PRESPECIFIED_READY.json')
 m=bound(own);m.main()
 # This receipt states sample provenance, not final factor acceptance.
 ready=json.loads((own/'EXPECTED_READY.json').read_text());pre=json.loads((own/'PRESPECIFIED_READY.json').read_text())
 assert len(ready['expected_rows'])+len(ready['stc_expected_rows'])==pre['sample_cases']
 with(own/'NAMESPACE_EXPECTED_RECEIPT.json').open('x')as f:json.dump(dict(native_pid=os.getpid(),namespace_mode=scope['mode'],source_original_cases=pre['sample_cases']-pre['root_supplement_cases'],root_supplement_cases=pre['root_supplement_cases'],numeric_case_denominator=pre['sample_cases'],structural_components=316,not_independently_arithmetic_components=312,all_keys_independent_arithmetic=False,formal_credit=0),f,ensure_ascii=False,indent=2)
