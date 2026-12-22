"""Derived append orchestration only; all storage/QC/cache helpers frozen reuse."""
from pathlib import Path
from common import *
from bounded_store import initialize as frozen_initialize,state_for,publish_state,whitelist,write_part,ref,validate_run_scope
from source import BudgetError
from bounded_kernel import validate_rules
from domain_clean import clean
import key_qc

def initialize(root,spec):
    root=Path(root);root.mkdir(parents=True,exist_ok=True)
    if not (root/'catalog.json').exists():atomic_json(root/'catalog.json',{'version':VERSION,'tables':{spec['table']:{'status':'NOT_BUILT','state':'state.json'}},'role':'single_table_commit_gate;globalregistryreferencesonly'})
    frozen_initialize(root,spec)

def append_scope(root,spec,source,lookup,*,run_scope=None,qc_memory_limit_bytes=128*1024**2,qc_spill_limit_bytes=512*1024**2,target_part_bytes=64*1024**2,max_part_bytes=80*1024**2,max_groups_per_part=8,fault=None,witness=None):
    if spec['table'] not in TABLES:raise PermissionError('table outside current eight-table adapter')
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
