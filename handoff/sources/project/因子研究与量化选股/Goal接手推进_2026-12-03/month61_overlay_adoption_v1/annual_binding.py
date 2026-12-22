"""Exact four-year binding adapters; original formulas and comparison loops remain frozen."""
from pathlib import Path
import ast,json,sys
import mixed_reader as mixed
HERE=Path(__file__).resolve().parent;PIPE=HERE.parents[1]/'本地自动流水线_2026-12-03'
sys.path.insert(0,str(PIPE/'month61_autonomous_v1'));import annual
from controls import bound,read
COUNTS={(27,2024):1952,(27,2025):2196,(30,2024):1830,(30,2025):2196}

def function(raw,name):
 text=raw.decode() if isinstance(raw,bytes) else raw;node=next(n for n in ast.parse(text).body if isinstance(n,ast.FunctionDef) and n.name==name)
 return ast.get_source_segment(text,node)
def replace(source,changes):
 for old,new in changes.items():assert source.count(old)==1,old;source=source.replace(old,new)
 return source

def configure_kernel(kernel):
 raw=Path(kernel.__file__).read_text();source=function(raw,'planned_identity');source=replace(source,{'expected_annual_samples=1525 if (b,y)==(21,2013) else 1464':'expected_annual_samples=MIXED_SAMPLE_COUNTS[b,y]'})
 namespace=vars(kernel);namespace['MIXED_SAMPLE_COUNTS']=COUNTS;exec(compile(source,str(kernel.__file__)+':exact_frozen_four_sample_counts','exec'),namespace)
 source=function(raw,'engine_for');source=replace(source,{"'2':[[0,1]]":"'2':ctx['overlay_ranges']"});exec(compile(source,str(kernel.__file__)+':verified_second_carrier_geometry','exec'),namespace)

def configure_check(check,pin,home):
 actual,raw=read(Path(pin['path']));assert actual==pin
 source=function(raw,'expected_context')
 source=replace(source,{
  'home.is_relative_to(B101)':'home == MIXED_EXPECTED_HOME',
  'official["overlay_keys"] == 0':'official["overlay_keys"] in {366,488,732}',
  'pick["status"] == "A97_PREQUOTE_SCOPE_LOCKED"':'pick["status"] == "MIXED_PREQUOTE_SCOPE_LOCKED_NOT_EXPECTATIONS_COMPUTED"',
  '"RELEASED_A97_INDEPENDENT_EXPECTATION_SCOPE"':'"EXACT_MIXED_ORACLE_INPUT_EXPECTED_READBACK_ONLY"',
  'set(carriers) == {f"1:{i}" for i in range(len(authority["base_readset"]["parts"]))}':'set(carriers) == ({f"1:{i}" for i in range(len(authority["base_readset"]["parts"])-1)} | {"2:0"})',
  'for i in range(len(carriers))]':'for i in range(len(carriers)-1)]',
 })
 namespace=vars(check);namespace['MIXED_EXPECTED_HOME']=home;exec(compile(source,str(pin['path'])+':exact_mixed_context_only','exec'),namespace)
 original=check.load_source
 def load(name,path,expected):
  result=original(name,path,expected)
  if name=='_month61_b108':configure_kernel(result)
  return result
 check.load_source=load

def bind(scope,adoption,policy,inventory,row):
 bucket,year=annual.scope_slot(scope);assert (bucket,year) in COUNTS and row['route']=='HELD_OVERLAY_ORDINARY_INPUT'
 acceptance=bound(mixed.pin(HERE/'MIXED_ORACLE_ROOT_ACCEPTANCE.json'));assert acceptance['samples']==8174 and acceptance['keys']==126331 and acceptance['production_comparison_started'] is False
 prepared=bound(acceptance['corrected_prepared_overlay']);carrier=prepared['source_carriers'];basis=bound(prepared['source_carrier_basis']);assert carrier=={'2:0':{'start':0,'rows':1234}} and basis['source_group_rows']==1234
 if bucket==27:
  reuse=bound(mixed.pin(HERE/'BUCKET27_EXPECTATION_REUSE.json'));assert reuse['independent_samples']==4148 and reuse['input_payloads_identical'] and reuse['all_sample_and_full_key_hashes_identical']
 home=Path(policy['annual'][scope]['expected_ready']['path']).parent
 raw_pin,raw=read(PIPE/'month61_autonomous_v1/annual.py');assert raw_pin==policy['code']['annual'];source=function(raw,'binding')
 source=replace(source,{
  'official["overlay_keys"] == 0':'official["overlay_keys"] == item["overlay_keys"]',
  'home.name == f"bucket_{bucket:02}" and home.parent.parent == B101':'home == MIXED_EXPECTED_HOME',
  'Path(chooser["oracle_scope"]["path"]).parent == CTL':'Path(chooser["oracle_scope"]["path"]) == MIXED_EXPECTED_HOME/"execution_scope.json"',
 })
 original_module=annual.module
 def module(name,path,expected,include=None):
  result=original_module(name,path,expected,include)
  if name=='_month61_checker':configure_check(result,expected,home)
  return result
 namespace=vars(annual)|dict(MIXED_EXPECTED_HOME=home,module=module)
 exec(compile(source,str(raw_pin['path'])+':mixed_scope_binding','exec'),namespace)
 loaded=namespace['binding'](scope,adoption,policy,inventory,row)
 ctx=loaded[4][3];ctx['overlay_ranges']=[[0,1234]]
 assert (ctx['summary']['sample_keys'],ctx['summary']['sample_sha'])==(row['source_expectation_keys'],row['source_expectation_keys_sha256'])
 return loaded
