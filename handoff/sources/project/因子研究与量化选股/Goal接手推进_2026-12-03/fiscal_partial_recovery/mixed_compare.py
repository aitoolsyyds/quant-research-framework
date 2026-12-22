"""Frozen numerical comparison with explicit original/new bucket descriptors."""
from pathlib import Path
import ast,json,gzip,sys
from collections import Counter
HERE=Path(__file__).resolve().parent;PIPE=HERE.parents[1]/'本地自动流水线_2026-12-03'
sys.path.insert(0,str(PIPE/'adapters'))
import check_fiscal as original

def validate_manifest(commits,period,allowed_roots):
    original.require(set(commits)==set(range(64)),'mixed month requires64 buckets')
    result={}
    roots={Path(p).resolve() for p in allowed_roots}
    for bucket,ref in commits.items():
        path=Path(ref['path'])
        original.require(path.resolve()==path and path.name=='commit.json' and path.parent.name==f'bucket={bucket:02d}' and path.parent.parent in roots,'mixed bucket outside declared original/new month')
        commit=json.loads(original.checked(ref))
        original.require(commit['bucket']==bucket and commit['period']==period and commit['origin']=='REAL' and commit['status']=='COLUMNAR_BUCKET_ROUNDTRIP_VERIFIED','mixed commit scope')
        result[bucket]=commit
    return result

def compare(policy,period,plan,expected_ready,commits,allowed_roots):
    _,partition,schema,wire=original.comparator(policy)
    controlled=validate_manifest(commits,period,allowed_roots)
    proof=original.read_ref(expected_ready)['months'][period]
    def key(row):return tuple(row[k] for k in ('source_id','security_id','period_id','signal_available_at'))
    rows=[json.loads(s) for s in gzip.decompress(original.checked(proof['expected_rows'])).splitlines()]
    expected={key(r):r for r in rows}
    original.require(len(rows)==len(expected)==proof['keys']==2916,'mixed independent sample')
    source=original.metadata(original.CORE,policy['adapter_controls']['fiscal_comparator'])[1]
    tree=ast.parse(source);start=next(i for i,n in enumerate(tree.body) if isinstance(n,ast.FunctionDef) and n.name=='diff');end=next(i for i,n in enumerate(tree.body[start:],start) if isinstance(n,ast.Assign) and isinstance(n.targets[0],ast.Name) and n.targets[0].id=='out')
    body=tree.body[start:end];hits=[]
    for node in ast.walk(ast.Module(body=body,type_ignores=[])):
        if isinstance(node,ast.Assign) and len(node.targets)==1 and isinstance(node.targets[0],ast.Name) and node.targets[0].id=='commit':
            hits.append(node);node.value=ast.Call(func=ast.Name(id='load_committed_bucket',ctx=ast.Load()),args=[ast.Name(id='bucket',ctx=ast.Load())],keywords=[])
    original.require(len(hits)==1,'exact frozen commit lookup replacement')
    code=compile(ast.fix_missing_locations(ast.Module(body=body,type_ignores=[])),str(original.CORE)+':explicit_bucket_lookup','exec')
    env=vars(original)|dict(period=period,expected=expected,plan=plan,schema=schema,wire=wire,Partition=partition,key=key,sources=set(wire),natives=set(plan['targets']),seen=set(),compared=set(),states=Counter(),differences=Counter(),examples=[],exact=0,tolerant=0,version_occurrences=0,load_committed_bucket=lambda b:controlled[b])
    exec(code,env);result=env['result']
    original.require(result['difference_count']==0 and result['keys']==plan['total_keys'] and result['independent_cases']==2916,'mixed independent comparison failed')
    return result
