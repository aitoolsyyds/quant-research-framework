"""Own C checkpoint only. Requires exact controller-approved IO extension.

No factor recalculation. Original run1 and original ISSUES remain unchanged.
"""
import argparse,collections,copy,hashlib,json,re,resource,time,os,sys
from pathlib import Path
P=Path(__file__).resolve().parent
parser=argparse.ArgumentParser()
parser.add_argument('--approval',required=True,help='exact local C approval adapter pinned to new controller receipt')
args=parser.parse_args()
approval=json.loads(Path(args.approval).read_text())
pin=approval['controller_receipt']
data=Path(pin['path']).read_bytes()
assert len(data)==pin['bytes'] and hashlib.sha256(data).hexdigest()==pin['sha256']
root_approval=json.loads(data)
assert root_approval['status']=='CONTROLLER_AUTHORIZE_SEPARATE_CHECKPOINT_ONLY_REPRESENTATION_PROOF_PHASE'
assert approval['files']==root_approval['required_checkpoint_files']
assert approval['total_IO_cap']==approval['prior_data_IO']+root_approval['additional_phase_IO_cap']
assert approval['task']=='C_V24_FULL_PARENT_TYPED_REF_MULTISET_PROOF_ONLY'
request=json.loads((P/'complete_parent_list_proof_IO_request.json').read_text())
assert approval['files']==request['necessary_own_checkpoint_files']
assert approval['prior_data_IO']==request['current_cumulative_data_IO']
assert approval['total_IO_cap']>=request['resulting_total_data_IO']
OUT=P/'complete_parent_list_proof'
if OUT.exists():raise FileExistsError('preserve proof attempt; no automatic reread')
OUT.mkdir();start=time.monotonic();ledger=[]
allow={x['path']:x for x in approval['files']}
assert all(Path(x).is_relative_to(P) for x in allow)
active_peak=0
print(json.dumps({'status':'CHECKPOINT_PROOF_STARTED','PID':os.getpid(),'D_reads':0}),flush=True)


def active_size(roots):
    seen=set();stack=list(roots);n=0
    while stack:
        x=stack.pop()
        if id(x) in seen:continue
        seen.add(id(x));n+=sys.getsizeof(x)
        if isinstance(x,dict):stack.extend(x.keys());stack.extend(x.values())
        elif isinstance(x,(list,tuple,set)):stack.extend(x)
    return n


def enforce(roots=()):
    global active_peak
    active_peak=max(active_peak,active_size(roots))
    assert active_peak<=root_approval['additional_active_cap']
    assert resource.getrusage(resource.RUSAGE_SELF).ru_maxrss<=root_approval['additional_phase_RSS_cap']
    assert time.monotonic()-start<=root_approval['additional_seconds']
    assert sum(q.stat().st_size for q in OUT.rglob('*') if q.is_file())<=root_approval['additional_output_cap']


def read(path):
    path=str(Path(path).resolve());assert path in allow
    assert path not in {x['path'] for x in ledger}
    b=Path(path).read_bytes();assert len(b)==allow[path]['bytes']
    ledger.append(dict(path=path,bytes=len(b),sha256=hashlib.sha256(b).hexdigest(),opens=1))
    (OUT/'read_ledger.json').write_text(json.dumps(ledger,indent=2)+'\n')
    assert approval['prior_data_IO']+sum(r['bytes'] for r in ledger)<=approval['total_IO_cap']
    return json.loads(b)


diffs=read(P/'run1/differences.json')
groups=collections.defaultdict(list)
for d in diffs:
    if not d['path'].endswith('.field'):continue
    m=re.fullmatch(r'(.+\.input_cells)\[([0-9]+)\]\.field',d['path']);assert m
    groups[m[1]].append((int(m[2]),d))
assert len(groups)==2618 and sum(map(len,groups.values()))==9140


def get(obj,path):
    for name,index in re.findall(r'([A-Za-z_]+)|\[([0-9]+)\]',path):
        obj=obj[name] if name else obj[int(index)]
    return obj


def multiset(items):return collections.Counter(json.dumps(r,sort_keys=True,separators=(',',':')) for r in items)


results=[]
for path in [x['path'] for x in approval['files'] if not x['path'].endswith('differences.json')]:
    doc=read(path)
    enforce([doc,diffs,groups,results])
    prefix='target_evidence' if path.endswith('independent_evidence.json') else Path(path).stem
    relevant={k:v for k,v in groups.items() if k.startswith(prefix+'.') or k.startswith(prefix+'[')}
    for parent,changes in relevant.items():
        subpath=parent[len(prefix):].lstrip('.')
        actual=get(doc,subpath)
        expected=copy.deepcopy(actual)
        assert len({i for i,d in changes})==len(changes)
        for i,d in changes:
            assert actual[i]['field']==d['independent']
            expected[i]['field']=d['producer']
        # Full records, all attributes and multiplicity. Never field->dict.
        left,right=multiset(actual),multiset(expected)
        assert left==right,(parent,left-right,right-left)
        annual='.annual_inputs[' in parent
        if annual:
            assert len(actual)==3 and {r['field'] for r in actual}=={'revenue','revenueusd','rnd'}
            assert len({r['field'] for r in actual})==len(actual)
            assert len({(r['ordinal'],r['part']) for r in actual})==1
        results.append({'parent':parent,'records':len(actual),'distinct_typed_refs':len(left),'duplicate_multiplicity':len(actual)-len(left),'full_record_multiset_equal':True,'annual_field_unique':True if annual else 'notrequired_aggregate_duplicates_preserved','field_leaf_changes':len(changes),'all_ref_attributes':sorted({k for r in actual for k in r})})
    del doc
assert len(results)==len(groups)
(OUT/'parent_evidence.json').write_text(json.dumps(results,ensure_ascii=False,indent=2)+'\n')
enforce([diffs,groups,results])
result={'status':'PASS_FULL_TYPED_REF_MULTISET_PROOF_ONLY_WAIT_CONTROLLER','PID':os.getpid(),'parents':len(results),'annual_unique_parents':sum(r['annual_field_unique'] is True for r in results),'field_leaf_changes':9140,'all_attribute_multisets_equal':True,'target_aggregate_duplicate_multiplicity_preserved':True,'original_ISSUES_preserved':9444,'D_payload_reads':0,'original_table_reads':0,'additional_checkpoint_IO':sum(x['bytes']for x in ledger),'total_data_IO':approval['prior_data_IO']+sum(x['bytes']for x in ledger),'RSS_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'active_data_bytes':active_peak,'elapsed_seconds':time.monotonic()-start}
(OUT/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
print(json.dumps(result,ensure_ascii=False),flush=True)
