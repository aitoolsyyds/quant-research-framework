"""Bounded append-only parts/checkpoints. No source glob or full pandas keys."""
from pathlib import Path
from collections import Counter
from datetime import datetime,timezone
import uuid,json,os
import numpy as np
import pyarrow as pa,pyarrow.parquet as pq
import pyarrow.compute as pc
import pyarrow.dataset as ds
from legacy import atomic_json,read_json,digest,canonical_hash,VERSION,G1
from source import ByteSource,BudgetError,RawCacheMiss
from bounded_kernel import clean,validate_rules
import key_qc

def ref(root,p):
    p=Path(p);s=p.stat();return {'path':str(p.relative_to(root)),'bytes':s.st_size,'mtime_ns':s.st_mtime_ns,'sha256':digest(p)}
def checked(root,r,deep=False):
    p=(Path(root)/r['path']).resolve()
    if not p.is_relative_to(Path(root).resolve()):raise RuntimeError('path outside release root')
    s=p.stat()
    if s.st_size!=r['bytes'] or ('mtime_ns' in r and s.st_mtime_ns!=r['mtime_ns']):raise RuntimeError('committed file stat changed')
    if 'mtime_ns' not in r and digest(p)!=r['sha256']:raise RuntimeError('legacy G1 binding changed')
    if deep and digest(p)!=r['sha256']:raise RuntimeError('committed file digest changed')
    return p

def initialize(root,spec):
    root=Path(root);root.mkdir(parents=True,exist_ok=True);p=root/'spec.json'
    if p.exists():
        if canonical_hash(read_json(p))!=canonical_hash(spec):raise RuntimeError('spec change requires new release')
    else:atomic_json(p,spec)
    if not (root/'catalog.json').exists():
        previous=read_json(G1/'production/catalog.json');tables={t:{'status':('EXTERNAL_G1_COMPLETE' if v['status']=='COMPLETE' else 'NOT_BUILT'),'family':v['classification'],'external_G1_state':str(G1/'production'/v['state_path']) if v['status']=='COMPLETE' else None,'schema_ref':'frozen G1catalog303 + independentlyapproveddomainconfigs only'} for t,v in previous['tables'].items()};tables[spec['table']].update(status='NOT_BUILT',schema_ref='spec.json112fieldDcontract',state='state.json')
        atomic_json(root/'catalog.json',{'version':VERSION,'status':'PARTIAL','spec_hash':canonical_hash(spec),'tables':tables,'other_modules':'NOT_ADOPTED_UNTIL_CONTROLLER_SIGNOFF','logical_families':'numericfacts/structuredevents/reference;no newsbody;no default crosslibraryjoin'})

def state_for(root,spec):
    p=Path(root)/'state.json'
    if p.exists():
        state=read_json(p)
        if state['spec_hash']!=canonical_hash(spec):raise RuntimeError('checkpoint spec changed')
        return state
    return {'version':VERSION,'table':spec['table'],'status':'BUILDING','spec_hash':canonical_hash(spec),'committed_parts':[],'committed_rows':0,'next_source_rg':0,'next_source_offset':0,'ingested_at':datetime.now(timezone.utc).isoformat(),'full_source_rows':spec['source_rows']}

def publish_state(root,state):
    atomic_json(Path(root)/'state.json',state);c=read_json(Path(root)/'catalog.json');c['tables'][state['table']]['status']=state['status'];c['tables'][state['table']]['committed_rows']=state['committed_rows'];atomic_json(Path(root)/'catalog.json',c)

def whitelist(root,purpose='complete_facts'):
    root=Path(root);spec=read_json(root/'spec.json');state=read_json(root/'state.json');catalog=read_json(root/'catalog.json')
    if state['spec_hash']!=canonical_hash(spec):raise RuntimeError('spec drift')
    if purpose=='complete_facts':
        if state['status']!='COMPLETE' or catalog['tables'][spec['table']]['status']!='COMPLETE':raise RuntimeError('PARTIAL table not open as complete facts')
    elif purpose!='committed_partial_data_qa':raise ValueError('unknown/unapproved read purpose')
    for p in state['committed_parts']:
        for k in ['facts','quality','errors','keys','qc']:checked(root,p[k])
    return spec,state

def write_part(root,spec,facts,quality,errors,qcs,keys,ranges):
    folder=Path(root)/'attempts'/uuid.uuid4().hex;folder.mkdir(parents=True)
    ft=pa.concat_tables(facts);qt=pa.concat_tables(quality);et=pa.concat_tables(errors);kt=pa.concat_tables(keys)
    for name,table in [('facts',ft),('quality',qt),('errors',et),('keys',kt)]:pq.write_table(table,folder/(name+'.parquet'),compression='zstd',row_group_size=8192)
    qc={}
    for counts in qcs:
        for f,cs in counts.items():qc.setdefault(f,Counter()).update(cs)
    atomic_json(folder/'qc.json',{f:dict(c) for f,c in qc.items()})
    for name in ['facts','quality','errors','keys']:
        with (folder/(name+'.parquet')).open('rb') as f:os.fsync(f.fileno())
    receipt={'part_id':folder.name,'rows':len(ft),'facts_arrow_bytes':ft.nbytes,'source_ranges':ranges,'ordinal_min':int(ft['parquet_physical_ordinal'][0].as_py()),'ordinal_max':int(ft['parquet_physical_ordinal'][-1].as_py()),**{k:ref(root,folder/(k+('.json' if k=='qc' else '.parquet'))) for k in ['facts','quality','errors','keys','qc']}}
    atomic_json(folder/'receipt.json',receipt);return receipt

def fixed_contract_hash(spec):
    return canonical_hash({k:v for k,v in spec.items() if k not in ['authorized_groups','authorized_scope','run_authorization']})
def validate_run_scope(root,spec,authorization):
    if authorization.get('status')!='CONTROLLER_APPROVED_RUN_SCOPE':raise PermissionError('explicit controller runscope required')
    if authorization.get('data_contract_sha256')!=fixed_contract_hash(spec) or authorization.get('source_file_id')!=spec['source_file_id']:raise RuntimeError('authorization not bound to fixed datacontract/source')
    groups=authorization.get('allowed_source_groups')
    if not isinstance(groups,list) or not groups or any(type(g)is not int or not 0<=g<spec['source_row_groups'] for g in groups) or groups!=sorted(set(groups)):raise ValueError('invalid authorizedgroups')
    identity=canonical_hash(authorization);path=Path(root)/'run_scopes'/(identity+'.json')
    if path.exists():
        if read_json(path)!=authorization:raise RuntimeError('runscope immutablebindingchanged')
    else:atomic_json(path,authorization)
    return identity,groups

def append_scope(root,spec,source,lookup,*,run_scope=None,qc_memory_limit_bytes=128*1024**2,qc_spill_limit_bytes=512*1024**2,target_part_bytes=64*1024**2,max_part_bytes=80*1024**2,max_groups_per_part=8,fault=None,witness=None):
    if spec['table']!='fundamentals':raise PermissionError('domain executor not adopted for this table;config only')
    validate_rules(spec);initialize(root,spec);state=state_for(root,spec)
    scope_id='initial_scope';groups=list(spec['authorized_groups'])
    if run_scope is not None:
        scope_id,groups=validate_run_scope(root,spec,run_scope)
        if scope_id in state.get('completed_scope_ids',[]):whitelist(root,'committed_partial_data_qa');return state
        if state.get('active_scope_id')!=scope_id:
            next_rg=state['next_source_rg'];next_offset=state['next_source_offset']
            if next_rg>=spec['source_row_groups']:raise PermissionError('source alreadycomplete;no further scope')
            if next_offset>=spec['row_group_counts'][next_rg]:next_rg+=1;next_offset=0
            if groups!=list(range(next_rg,next_rg+len(groups))):raise PermissionError('newgeneration mustcontinuouslyextendcheckpoint,notrescan completedRG')
            state['active_scope_id']=scope_id;state['authorized_scope_complete']=False;publish_state(root,state)
    elif state.get('active_scope_id') not in [None,'initial_scope'] and not state.get('authorized_scope_complete'):
        raise PermissionError('active extension requires its explicit runscope on retry')
    elif state.get('authorized_scope_complete'):
        whitelist(root,'committed_partial_data_qa');return state
    db=key_qc.connect(Path(root)/'fingerprint_spill',qc_memory_limit_bytes,qc_spill_limit_bytes);pending=[[],[],[],[],[],[]];pending_bytes=0;max_pending=0
    def commit():
        nonlocal pending,pending_bytes,max_pending,state
        if not pending[0]:return
        receipt=write_part(root,spec,*pending[:5],pending[5])
        if receipt['facts_arrow_bytes']>max_part_bytes:raise BudgetError('part exceeds configured bound')
        if fault=='before_commit':raise RuntimeError('INJECTED_BEFORE_COMMIT')
        state['committed_parts'].append(receipt);state['committed_rows']+=receipt['rows'];last=receipt['source_ranges'][-1];state['next_source_rg']=last['rg'];state['next_source_offset']=last['offset']+last['rows'];publish_state(root,state)
        pending=[[],[],[],[],[],[]];pending_bytes=0
        if fault=='after_first_commit' and len(state['committed_parts'])==1:raise RuntimeError('INJECTED_AFTER_CHECKPOINT')
    try:
        for rg in groups:
            if rg<state['next_source_rg']:continue
            start=state['next_source_offset'] if rg==state['next_source_rg'] else 0
            if start>=spec['row_group_counts'][rg]:continue
            prefix=sum(spec['row_group_counts'][:rg])
            for group,offset,raw in source.iter_group(spec,rg,allowed_groups=set(groups),start_offset=start):
                facts,quality,errors,qc,keyinput=clean(raw,spec,group,offset,prefix+offset,lookup);keys=key_qc.fingerprint(keyinput,db)
                if facts.nbytes>max_part_bytes:raise BudgetError('single normalized batch exceeds part budget')
                if pending_bytes+facts.nbytes>target_part_bytes or len({r['rg'] for r in pending[5]}|{group})>max_groups_per_part:commit()
                if witness:witness(raw,facts,quality,spec,group,offset,prefix+offset,source)
                for bucket,item in zip(pending[:5],[facts,quality,errors,qc,keys]):bucket.append(item)
                pending[5].append({'rg':group,'offset':offset,'rows':len(raw),'ordinal_start':prefix+offset});pending_bytes+=facts.nbytes;max_pending=max(max_pending,pending_bytes)
                if pending_bytes>=target_part_bytes:commit()
        commit()
    finally:db.close()
    flags,report=key_qc.check(root,spec,state['committed_parts'],state['committed_rows'],memory_limit_bytes=qc_memory_limit_bytes,spill_limit_bytes=qc_spill_limit_bytes);state['global_key_flags']=ref(root,flags);state['global_key_qc']=ref(root,report);state['status']='COMPLETE' if state['committed_rows']==spec['source_rows'] else 'PARTIAL';state['authorized_scope_complete']=True;state['completed_scope_ids']=sorted(set(state.get('completed_scope_ids',[]))|{scope_id});state['active_scope_id']=scope_id;state['target_part_bytes']=target_part_bytes;state['max_part_bytes']=max_part_bytes;state['max_pending_facts_bytes']=max_pending;state['source_session']=source.stats();state['scope']='all committedparts only;fullsource not certified until complete';publish_state(root,state);return state

VIRTUAL_TYPES={'published_at':pa.timestamp('us','UTC'),'available_at':pa.timestamp('us','UTC'),'assumed_available_at':pa.timestamp('us','UTC'),'availability_model_id':pa.string(),'csv_logical_ordinal':pa.int64(),'source_snapshot_id':pa.string(),'source_file_id':pa.string(),'source_path':pa.string(),'source_table':pa.string(),'cleaning_version':pa.string()}
def iter_facts(root,table,fields,*,purpose='complete_facts',filters=None,max_batch_rows=2048,max_batch_bytes=16*1024**2,max_total_rows=None,max_total_bytes=None,as_of=None,availability_policy='verified_only'):
    root=Path(root)
    for v in [max_batch_rows,max_batch_bytes,max_total_rows,max_total_bytes]:
        if isinstance(v,bool) or not isinstance(v,int) or v<=0:raise ValueError('explicit positive row/byte limits required')
    if not isinstance(fields,(list,tuple)) or not fields or len(set(fields))!=len(fields):raise ValueError('explicit unique nonempty fields required')
    if as_of is not None:raise RuntimeError('NO_REGISTERED_TIME_MAPPING: actual NULL, no guessedmodel or silentjoin')
    if availability_policy!='verified_only':raise RuntimeError('unregistered assumed time model')
    catalog=read_json(root/'catalog.json')
    if table not in catalog['tables']:raise RuntimeError('table not adopted')
    if catalog['tables'][table]['status']=='EXTERNAL_G1_COMPLETE':
        from storage import committed_parts as g1_committed
        root=G1/'production';spec,state,_=g1_committed(root,table,True)
    else:
        spec,state=whitelist(root,purpose)
        if table!=spec['table']:raise RuntimeError('table not adopted by this release')
    sample=pq.read_schema(checked(root,state['committed_parts'][0]['facts']));physical=set(sample.names);unknown=set(fields)-physical-set(VIRTUAL_TYPES)
    if unknown:raise ValueError('unknown columns: '+str(unknown))
    expression=None
    for name,op,value in filters or []:
        if name not in physical:raise ValueError('filter must reference same-table physical field')
        if pa.types.is_decimal(sample.field(name).type) and isinstance(value,float):raise ValueError('float decimal predicate prohibited')
        f=ds.field(name)
        if op=='=':e=f==value
        elif op=='>=':e=f>=value
        elif op=='<=':e=f<=value
        elif op=='>':e=f>value
        elif op=='<':e=f<value
        else:raise ValueError('unsupported predicate')
        expression=e if expression is None else expression&e
    total_rows=total_bytes=0
    for part in state['committed_parts']:
        path=checked(root,part['facts']);needed=sorted((set(fields)&physical)|{'parquet_physical_ordinal','row_issue_mask'})
        scanner=ds.dataset(path,format='parquet').scanner(columns=needed,filter=expression,batch_size=max_batch_rows,use_threads=False,batch_readahead=1,fragment_readahead=1)
        for batch in scanner.to_batches():
            tablebatch=pa.Table.from_batches([batch]);n=len(tablebatch)
            if not n:continue
            if state.get('global_key_flags'):
                ords=tablebatch['parquet_physical_ordinal'];flagpath=checked(root,state['global_key_flags']);flags=ds.dataset(flagpath,format='parquet').scanner(columns=['parquet_physical_ordinal','key_issue_mask'],filter=ds.field('parquet_physical_ordinal').isin(ords.combine_chunks()),batch_size=max_batch_rows,use_threads=False,batch_readahead=1,fragment_readahead=1).to_table();
                if len(flags)>len(ords):raise BudgetError('keyflagmatch exceededcurrentbatchsize')
                matched_flag_rows=len(flags);idx=pc.index_in(ords,value_set=flags['parquet_physical_ordinal']);extra=pc.fill_null(pc.take(flags['key_issue_mask'],idx),0);tablebatch=tablebatch.set_column(tablebatch.schema.get_field_index('row_issue_mask'),'row_issue_mask',pc.bit_wise_or(tablebatch['row_issue_mask'],extra))
            constants={'source_snapshot_id':spec['source_snapshot_id'],'source_file_id':spec['source_file_id'],'source_path':spec['source_path'],'source_table':spec['table'],'cleaning_version':spec.get('version',VERSION)}
            for f in fields:
                if f in VIRTUAL_TYPES:tablebatch=tablebatch.append_column(f,pa.array([constants[f]]*n,type=VIRTUAL_TYPES[f]) if f in constants else pa.nulls(n,VIRTUAL_TYPES[f]))
            selected=tablebatch.select(fields);size=selected.get_total_buffer_size()
            if size>max_batch_bytes:raise BudgetError('output batch byte cap exceeded;request narrower projection/batch')
            if total_rows+n>max_total_rows or total_bytes+size>max_total_bytes:raise BudgetError('explicit total materialization budget exceeded;never silentlytruncate')
            total_rows+=n;total_bytes+=size
            yield selected.replace_schema_metadata({b'status':state['status'].encode(),b'purpose':purpose.encode(),b'global_table_complete':str(state['status']=='COMPLETE').encode(),b'published_time':b'NULL_UNKNOWN',b'query_plan':b'single table whitelist parts/columns/predicates;no globaljoin',b'key_flag_rows_materialized':str(matched_flag_rows if state.get('global_key_flags') else 0).encode()})

def materialize_facts(root,table,fields,*,max_rows,max_bytes,**kwargs):
    batches=list(iter_facts(root,table,fields,max_total_rows=max_rows,max_total_bytes=max_bytes,**kwargs))
    return pa.concat_tables(batches) if batches else pa.table({f:pa.array([]) for f in fields})

def resolve_raw(root,ordinals,fields,*,source_session):
    spec=read_json(Path(root)/'spec.json')
    if len(ordinals)>1000:raise BudgetError('raw point lookup capped at1000;no implicitlarge materialization')
    _,state=whitelist(root,'committed_partial_data_qa');allowed=state['committed_rows']
    if any(type(i)is not int or i<0 or i>=allowed for i in ordinals):raise PermissionError('rawrequest beyond authorized sourceRGscope')
    return source_session.raw_cached(spec,ordinals,fields)
