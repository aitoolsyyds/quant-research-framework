"""Thin scope adapter over frozen annual.run; no CLI starts computation."""
from pathlib import Path
from hashlib import sha256
import json,sys
from prepare import HERE,ANNUAL,WIRE,require,checked,pin,digest,projected_binding,wire

def validate_source(source,original,capacity_binding):
    native=source['native'];days=original['native_schedule'][str(native)]['days']
    require(source['dates']==days and source['keys']==316*len(days),'EXACT_PLAN_PROJECTION')
    require(source['expected_binding']==projected_binding(capacity_binding,native,days),'EXPLICIT_SOURCE_BINDING_PROJECTION')
    expected=(ANNUAL/'capacity_122988_2010') if native==122988 else HERE/'runs'/str(native)
    require(Path(source['output_root'])==expected and expected.resolve()==expected,'EXACT_NATIVE_OUTPUT_ROOT')

def load_plan():
    plan=json.loads((HERE/'PLAN.json').read_bytes())
    for ref in plan['code_pins']:checked(ref)
    original=json.loads(checked(plan['annual_plan']).read_bytes())
    require(set(plan['source_map'])==set(original['native_schedule']) and len(plan['jobs'])==43,'EXACT_44_MEMBERSHIP')
    capacity=plan['source_map']['122988']
    for ref in capacity['preserved_metadata_pins']:checked(ref)
    binding=json.loads((Path(capacity['output_root'])/'SCOPE.json').read_bytes())
    for source in plan['source_map'].values():validate_source(source,original,binding)
    require(sum(s['keys'] for s in plan['source_map'].values())==3208032,'EXACT_ALL44_KEYS')
    require({s['native'] for s in plan['jobs']}=={int(n) for n in plan['source_map']}-{122988},'EXACT43_NEW_JOBS')
    return plan,original

def compute_one_native(native,max_new=12):
    """Execution interface for a later supervised native task, never invoked in preparation."""
    plan,original=load_plan();source=plan['source_map'][str(native)]
    require(type(native) is int and native!=122988 and type(max_new) is int and 1<=max_new<=12,'NEW_NATIVE_ONLY_BOUNDED_QUOTA')
    sys.path.insert(0,str(ANNUAL));sys.path.insert(0,str(WIRE))
    import entry,annual
    from wire_book import WireBook
    base,req,spec,scope,oracle_pin,oracle,stc,stc_pins,checker,targets=entry.basis()
    require(targets[native]==source['dates'],'ORIGINAL_RUNTIME_TARGET_PROJECTION')
    require(req['input_manifest_sha256']==source['expected_binding']['input'],'ORIGINAL_RUNTIME_INPUT')
    budget=source['budget'];req=req|dict(target_sha256=source['expected_binding']['schedule'],chunk_days=4,output_cap=budget['output_bytes'],rss_cap=budget['rss_bytes'],disk_reserve=budget['disk_reserve_bytes'])
    out=Path(source['output_root']);out.parent.mkdir(exist_ok=True);folder=out/str(native)
    before={p.parent.name:pin(p) for p in folder.glob('block_*/COMMIT.json')}
    blocks=(len(source['dates'])+3)//4
    require(len(before)<=blocks,'BLOCK_COUNT_BOUND')
    if before:require((folder/'source_frame/BOUNDARY.json').is_file(),'COMMITTED_SOURCE_BEFORE_BLOCKS')
    if (folder/'source_frame').exists():
        import os
        forbidden={ref['path'] for ref in req['parts']}
        def no_raw_reopen(event,args):
            if event=='open' and isinstance(args[0],(str,bytes,os.PathLike)) and os.fsdecode(args[0]) in forbidden:
                raise PermissionError('Persisted native continuation forbids prepared-part reopen')
        sys.addaudithook(no_raw_reopen)
    old_book=annual.Book;annual.Book=WireBook
    try:
        # Leaving stop_after unset for the last <=12 blocks lets the original kernel publish READY.
        quota=None if blocks-len(before)<=max_new else max_new
        value=annual.run(req,out,appointments=list(spec['appointments'].values()),targets={native:targets[native]},stop_after=quota)
    finally:annual.Book=old_book
    for ref in before.values():checked(ref)
    return value

def source_ready_inventory():
    """Metadata aggregation only; deliberately not the 56-case numerical checker."""
    plan,_=load_plan();records=[]
    for source in plan['source_map'].values():
        root=Path(source['output_root']);native=source['native']
        ready_path=root/str(native)/'READY.json'
        require(ready_path.is_file(),'MISSING_NATIVE_READY:'+str(native))
        value=json.loads(ready_path.read_bytes())
        require(value['binding']==source['expected_binding'] and value['keys']==source['keys'],'NATIVE_READY_SOURCE_BINDING')
        expected=list(reversed(range(0,len(source['dates']),4)))
        require(len(value['blocks'])==len(expected),'EXACT_NATIVE_BLOCK_COUNT')
        for offset,ref in zip(expected,value['blocks'],strict=True):
            commit=json.loads(checked(ref).read_bytes())
            require(Path(ref['path'])==root/str(native)/f'block_{offset:03}'/'COMMIT.json','DECLARED_BLOCK_PATH')
            require(commit['binding']==source['expected_binding'] and commit['native']==native and commit['dates']==source['dates'][offset:offset+4],'EXACT_BLOCK_BINDING_DATE_PROJECTION')
        records.append(dict(native=native,ready=pin(ready_path),binding=source['expected_binding'],keys=value['keys']))
    return dict(status='ALL44_SOURCE_METADATA_ONLY_NOT_NUMERIC_ACCEPTANCE',sources=records,keys=sum(r['keys'] for r in records),aggregate_checker_verified=False,formal_credit=0)
if __name__=='__main__':
    require(sys.argv[1:] == ['preflight'],'ONLY_METADATA_PREFLIGHT_CLI')
    plan,_=load_plan();print(json.dumps(dict(status='44_SOURCE_BINDING_PROJECTIONS_VERIFIED_NOT_EXECUTED',new_jobs=len(plan['jobs']),total_keys=plan['total_keys'],aggregate_checker_status=plan['aggregate_checker_status'])))
