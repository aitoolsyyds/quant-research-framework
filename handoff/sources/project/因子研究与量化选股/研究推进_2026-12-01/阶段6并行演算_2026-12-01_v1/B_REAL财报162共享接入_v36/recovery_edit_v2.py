from pathlib import Path
H=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/B_REAL财报162共享接入_v36')
p=H/'bridge.py';s=p.read_text().replace('FIXED202012_V1','FIXED202012_V2');a=s.index('def pub(');z=s.index('def pj(',a)
s=s[:a]+'''CACHE_INDEX_PATH=H/'public_metadata_checkpoint/index.json'
CACHE_INDEX={x['original_path']:x for x in json.loads(CACHE_INDEX_PATH.read_text())}if CACHE_INDEX_PATH.exists()else{}
def pub(p,pin=None):
 p=Path(p)
 if p not in ALLOW_PUBLIC:raise ValueError('UNDECLARED_PUBLIC_INPUT_BEFORE_READ:'+str(p))
 if p not in PUBLIC:
  if p.suffix not in ['.json','.py']or p.name in ['dependency_windows.json','raw_results.json','artificial_results.json']:raise ValueError('PUBLIC_CODE_CONTRACT_ONLY')
  entry=CACHE_INDEX.get(str(p))
  if entry:
   if (p.stat().st_size,p.stat().st_mtime_ns)!=(entry['bytes'],entry['original_mtime_ns']):raise ValueError('PUBLIC_SOURCE_STAT_DRIFT')
   local=Path(entry['local_path'])
   if not local.is_relative_to(H/'public_metadata_checkpoint'):raise ValueError('PUBLIC_CHECKPOINT_ROOT')
   raw=local.read_bytes()
   if len(raw)!=entry['bytes']or hashlib.sha256(raw).hexdigest()!=entry['sha256']:raise ValueError('PUBLIC_CHECKPOINT_HASH_DRIFT')
  else:raw=p.read_bytes()
  PUBLIC[p]=raw;PUBLIC_READS.append(dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest(),read_basis='OWN_PUBLIC_CHECKPOINT'if entry else'ORIGINAL_PUBLIC'))
  if sum(x['bytes']for x in PUBLIC_READS)>META_CAP:raise ValueError('PUBLIC_METADATA_CAP')
 raw=PUBLIC[p]
 if pin and(len(raw)!=pin['bytes']or hashlib.sha256(raw).hexdigest()!=pin['sha256']):raise ValueError('PUBLIC_PIN_DRIFT:'+str(p))
 return raw
''' +s[z:]
s=s.replace('m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m',"m=importlib.util.module_from_spec(s);sys.modules[name]=m;exec(compile(pub(p),str(p),'exec'),m.__dict__);return m")
s=s.replace("base=module('_B36_D31_PURE',D31/'fiscal_context.py');base.SPEC=SPECS", "base=module('_B36_D31_PURE',D31/'fiscal_context.py');base.SPEC=SPECS;base._B36_public_bytes=pub")
old="ast.fix_missing_locations(fn);exec(compile(ast.Module(body=[fn],type_ignores=[]),str(D31/'fiscal_context.py')+':PUBLIC_CHECK_ONCE_LOADER', 'exec'),base.__dict__)"
new="""
 class LoaderBytes(ast.NodeTransformer):
  def visit_Expr(self,node):
   if isinstance(node.value,ast.Call)and isinstance(node.value.func,ast.Attribute)and node.value.func.attr=='exec_module':
    return ast.parse(\"exec(compile(_B36_public_bytes(p),str(p),'exec'),m.__dict__)\").body[0]
   return self.generic_visit(node)
 fn=LoaderBytes().visit(fn)
 ast.fix_missing_locations(fn);exec(compile(ast.Module(body=[fn],type_ignores=[]),str(D31/'fiscal_context.py')+':PUBLIC_CHECK_ONCE_LOADER', 'exec'),base.__dict__)"""
assert old in s;s=s.replace(old,new)
# Exactly the accepted B21/B26 dependency distinction: group context fields vs per-role required fields.
a=s.index('def preflight(')
s=s[:a]+'''def effective_fields(spec):
 context=(spec.get('source_entry')or{}).get('numeric_fields',['assets'])
 role_fields={f.split('.',1)[1]for role in spec.get('role_bindings',[])for f in role.get('effective_fields',role.get('actual_fields',[]))if f.startswith('fundamentals.')and f.split('.',1)[1]in context}
 return sorted(role_fields)if role_fields else list(context)

'''+s[a:]
s=s.replace("fields=(s.get('source_entry')or{}).get('numeric_fields',['assets'])", "fields=effective_fields(s)")
compile(s,str(p),'exec');p.write_text(s)
# Preserve old test evidence; candidate test writes a new product under V18 whole-root accounting.
p=H/'test_public.py';s=p.read_text();s=s.replace("ck('exact162_sources',len(b.SPECS)==162)","""wrong=copy.deepcopy(meta);wrong['field_contracts']['cashneq']['consumer_scale_power10']=6
r=b.calculate(b.request('OSAP:2026.10:GPlag',sid,'ARTIFICIAL'),ctx(),wrong);ck('GPlag_role_subset_not_group_union',r['state']=='FINITE'and F(r['raw_exact'])==1)
ck('GPlag_approved_effective_fields',set(b.effective_fields(b.SPECS['OSAP:2026.10:GPlag']))=={'assets','cor','revenue'})
ck('exact162_sources',len(b.SPECS)==162)""")
s=s.replace("(H/'public_tests.json').write_text(json.dumps(result,ensure_ascii=False,indent=2));print", "p=b.N/'B_阶段6统一调用_v18/output_handling.py';sp=__import__('importlib.util',fromlist=['x']).spec_from_file_location('_B36_public_sink',p);mm=__import__('importlib.util',fromlist=['x']).module_from_spec(sp);sp.loader.exec_module(mm);mm.OutputRoot(H,64*1024**2).write_json('public_tests_v2.json',result);print")
compile(s,str(H/'test_public_v2.py'),'exec');(H/'test_public_v2.py').write_text(s)
# Active recovery runner: no weaker checks; compares exact role fields while retaining full context storage union.
s=(H/'run_real_candidate_v2.py').read_text();s=s.replace("put('public_metadata_checkpoint/index.json',metadata_index)","\n if not(H/'public_metadata_checkpoint/index.json').exists():put('public_metadata_checkpoint/index.json',metadata_index)")
s=s.replace("need=(spec.get('source_entry')or{}).get('numeric_fields',['assets'])", "need=b.effective_fields(spec)")
s=s.replace("need=(spec.get('source_entry')or{}).get('numeric_fields',['assets']);missing", "need=b.effective_fields(spec);missing")
s=s.replace("H/'test_public.py',H/'public_tests.json'", "H/'test_public_v2.py',H/'public_tests_v2.json'")
s=s.replace("H/'run_real.py'", "H/'run_real_candidate_v2.py'")
s=s.replace("role_bindings=spec.get('role_bindings',spec.get('accepted_role_bindings'))", "role_bindings=spec.get('role_bindings',spec.get('accepted_role_bindings')),context_storage_fields=(spec.get('source_entry')or{}).get('numeric_fields',['assets'])")
compile(s,str(H/'run_real_candidate_v2.py'),'exec');(H/'run_real_candidate_v2.py').write_text(s)
(H/'single_process_candidate.py').write_text("""from pathlib import Path
import runpy,sys
H=Path(__file__).resolve().parent
sys.path.insert(0,str(H))
runpy.run_path(str(H/'test_public_v2.py'),run_name='__main__')
runpy.run_path(str(H/'run_real_candidate_v2.py'),run_name='__main__')
""")
print('COMPILED_RECOVERY_ONLY; NO_PRIVATE_READ')
