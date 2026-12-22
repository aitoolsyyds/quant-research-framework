"""Evidence-bound single-class predicate adapter; original rules and clocks retained."""
from pathlib import Path
from types import ModuleType
from datetime import date
import ast,hashlib,importlib.util,json,sys
H=Path(__file__).resolve().parent;G=H.parent;B=G.parent
D65=B/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/D_资格节点边界与压缩预算修复_v65'
E=G/'reference_pool_CHNR_official_bridge_v2'
HANDOFF=B/'本地自动流水线_2026-12-03/history2_full_period_batch_v1/FIRST_WAVE_HANDOFF.json'
FULL=HANDOFF.parent/'FULL_PERIOD_PLAN.json'
Q=B/'本地自动流水线_2026-12-03/history2_rolling_batches_v1/qualification_owned'
NATIVE=119247;OLD_BRANCH="elif category.startswith('ADR'):";NEW_BRANCH="elif category.startswith('ADR') and not direct_common_evidence(r, day):"
def pin(p):
 p=Path(p).resolve();h=hashlib.sha256()
 with p.open('rb')as f:
  for b in iter(lambda:f.read(1048576),b''):h.update(b)
 return dict(path=str(p),bytes=p.stat().st_size,sha256=h.hexdigest())
def doc(p):return json.loads(Path(p).read_text())
def checked(ref):
 actual=pin(ref['path']);assert all(actual[k]==ref[k]for k in ['path','bytes','sha256']),('SOURCE_DRIFT',ref['path']);return Path(ref['path'])
def save(p,x):
 with Path(p).open('x')as f:json.dump(x,f,ensure_ascii=False,indent=2,allow_nan=False);f.write('\n')
def load(name,p):
 s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m

def admission():
 source=doc(H/'SOURCE_PINS.json')
 for ref in source['pins']:checked(ref)
 root=doc(checked(source['root_acceptance']))
 assert root['status']=='ROOT_CONDITIONAL_NATIVE_SECURITY_CLASS_EVIDENCE_ACCEPTED_FOR_ISOLATED_QUALIFICATION_CANDIDATE'
 assert(root['native'],root['security_class'],root['interval_start'],root['interval_end'])==(NATIVE,'DIRECT_COMMON_SHARE','2004-01-30','2026-01-02')
 assert root['old_masks_modified']is False and root['formal_credit']==0
 release=doc(E/'RELEASE.json')
 for ref in release['files']:checked(ref)
 return dict(native=NATIVE,ticker='CHNR',master_line=3862,security_class='DIRECT_COMMON_SHARE',start=root['interval_start'],end=root['interval_end'],root=source['root_acceptance'],official_release=pin(E/'RELEASE.json'),context_version='CHNR_DIRECT_COMMON_WARMUP20040130_TERMINAL20260102_CANDIDATE_V1')

def assemble(raw,evidence):
 assert raw.count(OLD_BRANCH)==1 and NEW_BRANCH not in raw
 tree=ast.parse(raw);assert sum(isinstance(n,ast.FunctionDef)and n.name=='classify_v2'for n in tree.body)==1
 assert evidence['native']==NATIVE and evidence['ticker']=='CHNR'and evidence['master_line']==3862
 assert(evidence['start'],evidence['end'],evidence['security_class'])==('2004-01-30','2026-01-02','DIRECT_COMMON_SHARE')
 # The source category is not rewritten. Only the foreign-certificate unknown
 # guard consumes this separate accepted type fact; every later branch runs.
 helper=f'''\ndef direct_common_evidence(r, day):
    from datetime import date
    if not isinstance(day,str) or date.fromisoformat(day).isoformat()!=day:
        raise ValueError('NONCANONICAL_TYPE_EVIDENCE_DATE')
    return (str(r['permaticker']) == {str(NATIVE)!r} and r['ticker'] == 'CHNR'
            and r.get('_source_line') == 3862
            and {evidence['start']!r} <= day <= {evidence['end']!r})
'''
 adapted=raw.replace(OLD_BRANCH,NEW_BRANCH)+helper
 compile(adapted,'<isolated CHNR type evidence predicate>','exec')
 return adapted

def clock_function(q):
 # Extract the four unchanged assignments from the pinned original for_node.
 tree=ast.parse((D65/'qualification.py').read_text());cls=next(n for n in tree.body if isinstance(n,ast.ClassDef)and n.name=='Qualification');f=next(n for n in cls.body if isinstance(n,ast.FunctionDef)and n.name=='for_node');wanted=['asof','known','cutoff','reason'];body=[]
 for name in wanted:
  ns=[n for n in f.body if isinstance(n,ast.Assign)and len(n.targets)==1 and isinstance(n.targets[0],ast.Name)and n.targets[0].id==name];assert len(ns)==1;body.append(ns[0])
 fn=ast.FunctionDef(name='original_clock_reason',args=ast.arguments(posonlyargs=[],args=[ast.arg(arg='node'),ast.arg(arg='consumer_asof')],kwonlyargs=[],kw_defaults=[],defaults=[]),body=body+[ast.Return(ast.Name(id='reason',ctx=ast.Load()))],decorator_list=[])
 mod=ast.fix_missing_locations(ast.Module(body=[fn],type_ignores=[]));namespace={'aware':q.aware};exec(compile(mod,'<D65 unchanged clock assignments>','exec'),namespace)
 return namespace['original_clock_reason'],ast.dump(mod,include_attributes=False)

def setup(nodes):
 evidence=admission();q=load('_chnr_frozen_D65_qualification',D65/'qualification.py');previous=sys.modules.get('qualification');sys.modules['qualification']=q
 try:m=load('_chnr_frozen_D65_materialize',D65/'materialize.py')
 finally:
  if previous is None:sys.modules.pop('qualification',None)
  else:sys.modules['qualification']=previous
 hand=doc(HANDOFF);refs=hand['d65_future_prepared_inputs'];values={k:checked(v).read_bytes()for k,v in refs.items()};full=doc(FULL);ref,=[r for r in full['pins']['controls']if r['path'].endswith('/scope/prepared_readset.json')];readset=doc(checked(ref));assert readset['files_once']==refs and readset['original_qualification_source_opens']==0
 paths={Path(x['path']).name:x for x in readset['engine_source_reference_only']};inflate=doc(D65/'inflate_receipt.json');assert inflate['source_pin']==refs['compressed_prepared_intervals']and inflate['crc_and_isize_verified_by_zlib']and inflate['gzip_members_verified']==1
 payload=json.loads(m.inflate_prepared(values['compressed_prepared_intervals'],inflate['inflated_exact_bytes']));canonical=json.loads(values['canonical_v2_1']);raw=values['predicate'].decode();adapted=assemble(raw,evidence)
 def bind(code):return q.bind_engine(values['engine'],code,refs['canonical_v2_1']['path'],canonical,payload,values['calendar'],paths)
 original=bind(raw);candidate=bind(adapted);assert original.master==candidate.master and len(original.master)==21052
 row,=[r for r in original.master if int(r['permaticker'])==NATIVE];assert row['_source_line']==3862 and row['ticker']=='CHNR'and row['category']=='ADR Common Stock'
 providers=[q.Qualification(back,origin='REAL',source_pins=paths,trusted_nodes=nodes)for back in [original,candidate]]
 clock,clock_ast=clock_function(q)
 return dict(evidence=evidence,q=q,original=original,candidate=candidate,providers=providers,clock=clock,clock_ast=clock_ast,original_predicate_sha=hashlib.sha256(raw.encode()).hexdigest(),adapted_predicate=adapted)

def evaluate(ctx,node,consumer_asof=None):
 for provider in ctx['providers']:
  assert dict(provider._nodes[node['key']])==node,'TRUSTED_NODE_CHANGED'
  assert provider._validate_plan_node(node)==node
 reason=ctx['clock'](node,consumer_asof)
 rows=[]
 for backend in [ctx['original'],ctx['candidate']]:
  # Original documented security_ids selector; full source constructor and
  # namespace validation remain intact, not a shortened REAL provider.
  frame=backend.query_at(node['date_key'],security_ids=['SHARADAR:119247']);assert len(frame)==1
  rows.append(json.loads(frame.to_json(orient='records'))[0])
 a,b=rows;allowed={'eligible','eligibility_unknown','eligibility_reason','paired_subset_eligible'}
 assert set(a)==set(b)and all(a[k]==b[k]for k in a.keys()-allowed),'UNRELATED_SOURCE_FIELD_CHANGED'
 state=lambda r:1 if r['eligible']else 2 if r['eligibility_unknown']else 0
 within=ctx['evidence']['start']<=node['date_key']<=ctx['evidence']['end']
 if not within:assert a==b,'OUTSIDE_EVIDENCE_CHANGED'
 return dict(node=node,old_state=state(a),new_state=state(b),old=a,new=b,clock_reason=reason,roster_consumable=reason is None,type_evidence=ctx['evidence']if within else None)
