"""Compare distinct target sets through adopted full037 nodes, plus original checker."""
from pathlib import Path
from collections import Counter
from datetime import datetime
from fractions import Fraction
from hashlib import sha256
import ast,gzip,json,os,struct,sys
import binding
cache=binding.cache;HERE=binding.HERE;BASELINE=binding.BASELINE

def doc(p):return json.loads(Path(p).read_bytes())
def write(p,x):
 with Path(p).open('x')as f:json.dump(x,f,ensure_ascii=False,indent=2);f.write('\n')
 return cache.pin(p)
def derived_rows(base,rows,names):
 # Complete node rank dictionaries cover all original pool members, not bucket04 outputs only.
 state=cache.unpack(base['full_state']);assert set(state)=={'op','ctx'}and tuple(state['op'])==cache.OP_FIELDS and tuple(state['ctx'])==cache.CTX_FIELDS,'EXACT_ADOPTED_STATE_SCHEMA';op=state['op'];ctx=state['ctx'];labels=cache.LABELS;times={t for label,t in op['ranks']if label in labels};assert len(times)==1;t=times.pop();assert all((label,t)in op['ranks']and(label,t)in op['traces']for label in labels)
 held=sorted(set(reason for label in labels for reason in op['traces'][label,t][0]));clocks=[op['traces'][label,t][2]for label in labels if op['traces'][label,t][2]is not None];clock=max(clocks).isoformat()if clocks else None
 nodeids=sorted({op['traces'][label,t][1]for label in labels});root=rows[0]['trace'];assert root['parent_node_ids']==nodeids and root['leaf_ranges']=={}and root['count_locators']==[]
 files=doc(BASELINE/'baseline/RESULT.json')['node_files'];last=[doc(r['path'])for r in files if cache.unpack(doc(r['path'])['key'])['label']==labels[1]];assert len(last)==1;first_nulls=cache.unpack(last[0]['after'])['ctx']['known_nulls']
 expected=[]
 for i,native in enumerate(names):
  who=f'SHARADAR:{native}';a,b=(op['ranks'][label,t].get(who)for label in labels);raw=None if a is None or b is None else a+b;status='HELD'if held else'SOURCE_NULL'if raw is None else'FINITE'
  row=rows[0]|dict(native=native,state=status,raw=float(raw)if status=='FINITE'else None,exact=str(raw)if status=='FINITE'and isinstance(raw,Fraction)else None,latest_input_at=clock,reasons=held or sorted(first_nulls if i==0 else set())if status!='FINITE'else[])
  expected.append(row)
 return expected

def checker_code(source):
 tree=ast.parse(source);fn=next(n for n in tree.body if isinstance(n,ast.FunctionDef)and n.name=='compare');changes=[]
 # Preserve original full request and gold; project only this explicit partial output/samples.
 for n in list(fn.body):
  if isinstance(n,ast.Assign)and any(isinstance(x,ast.Name)and x.id=='sample'for x in n.targets):
   # Projection after original unique/nonempty assertion below.
   pass
  if isinstance(n,ast.Expr)and 'unique_expected_samples'in ast.unparse(n):fn.body.insert(fn.body.index(n)+1,ast.parse("sample={k:v for k,v in sample.items()if k[0]==PARTIAL_DAY and k[2]=='FORMULAIC101:037'}").body[0]);changes.append('original_gold_projection_after_uniqueness')
  if isinstance(n,ast.Assign)and any(isinstance(x,ast.Name)and x.id=='grid'for x in n.targets):fn.body.insert(fn.body.index(n)+1,ast.parse("grid={k for k in grid if k[0]==PARTIAL_DAY and k[2]=='FORMULAIC101:037'}").body[0]);changes.append('explicit_partial_grid')
 for n in ast.walk(fn):
  if isinstance(n,ast.Compare)and ast.unparse(n)=="result['sources'] == 26":n.comparators=[ast.Constant(1)];changes.append('honest_single_source_result')
  if isinstance(n,ast.keyword)and n.arg=='complete'and isinstance(n.value,ast.Constant)and n.value.value is True:n.value=ast.Constant(False);changes.append('partial_not_full_scope')
  if isinstance(n,ast.keyword)and n.arg=='status'and isinstance(n.value,ast.Constant)and n.value.value=='passed':n.value=ast.Constant('ORIGINAL_ASSERTIONS_PASSED_PARTIAL_SINGLE037_DAY_NOT_FULL26');changes.append('partial_status')
 assert len(changes)==5 and len(set(changes))==5,changes;ast.fix_missing_locations(fn)
 return compile(ast.Module(body=[fn],type_ignores=[]),'<original_single037_partial_projection>','exec'),changes

def original_partial_checker(plan,rows,trace_nodes):
 pipeline=HERE.parent.parent/'本地自动流水线_2026-12-03/other39_cross26';sys.path.insert(0,str(pipeline));original=binding.load(pipeline/'check.py','_original_crossbucket037_check');source=(pipeline/'check.py').read_text();code,changes=checker_code(source)
 out=HERE/'coldhit/original_partial';out.mkdir();part=out/'part.jsonl.gz';trace=out/'ranks.json.gz';part.write_bytes(gzip.compress(b''.join(original.wire(r)+b'\n'for r in rows),mtime=0));trace.write_bytes(gzip.compress(original.wire(trace_nodes),mtime=0));keys=[original.result_key(r)for r in rows];assert keys==sorted(keys)and len(keys)==len({tuple(k)for k in keys});digest=sha256(b''.join(original.wire(k)+b'\n'for k in keys)).hexdigest()
 ready=dict(request=plan['request'],sources=1,origin='REAL',states=dict(Counter(r['state']for r in rows)),files=[cache.pin(part),cache.pin(trace)],key_sha256=digest,keys=len(keys),effects=False,status='PARTIAL_SINGLE037_DAY_ONLY_NOT_FULL26',native_pid=os.getpid());write(out/'RESULT_READY.json',ready)
 ns=vars(original)|dict(PARTIAL_DAY=plan['day']);exec(code,ns);receipt=ns['compare'](plan['request'],plan['gold'],out,out/'CHECK_RECEIPT.json');report=doc(receipt['path']);assert report['complete']is False and report['independent_samples']==1 and report['full_keys']==len(rows)and report['differences']==0
 return dict(checker=cache.pin(pipeline/'check.py'),changes=changes,receipt=receipt,partial_ready=cache.pin(out/'RESULT_READY.json'),finite_arithmetic_cases=0)

def compare(payload,base,plan,contract):
 assert cache.semantic(contract)==cache.semantic(doc(BASELINE/'baseline/RESULT.json')['contract']),'SEMANTIC_FULL_SOURCE_INPUT_POOL_CLOCK_CONTRACT'
 assert payload['full_state']==base['full_state'],'COMPLETE_NODE_OP_CTX_STATE_DAG_DIFFERENCE'
 oldnames=[r['native']for r in base['rows']];assert oldnames==plan['baseline_output_names']and oldnames!=plan['output_names']and not set(oldnames)&set(plan['output_names'])
 # Validate derivation first against all39 originally adopted rows, then project full node maps to bucket05.
 assert derived_rows(base,base['rows'],oldnames)==base['rows'],'NODE_DERIVATION_MUST_REPRODUCE_ADOPTED_ROWS'
 expected=derived_rows(base,base['rows'],plan['output_names']);assert payload['rows']==expected,'ALL_NEW_TARGET_ROWS_METADATA_STATES_CLOCK_TRACE_OR_EXACT_VALUE_DIFFERENCE'
 assert payload['finite_rawbits']==[None if r['raw']is None else struct.pack('>d',r['raw']).hex()for r in expected]
 typed=cache.unpack(payload['full_state']);partial=original_partial_checker(plan,payload['rows'],typed['ctx']['trace_nodes'])
 return write(HERE/'coldhit/CROSS_BUCKET_COMPARISON.json',dict(status='CROSS_BUCKET_COMPLETE037_NODE_STATE_AND_DISTINCT_TARGET_ROWS_PASSED_DIAGNOSTIC_ONLY',full_node_state_dag_exact=True,old_output_keys=len(oldnames),new_output_keys=len(expected),original_prespecified_samples=1,finite_arithmetic_cases=0,original_partial_checker=partial,full_reference_pool_confirmed=False,production_adopted=False,formal_credit=0))
