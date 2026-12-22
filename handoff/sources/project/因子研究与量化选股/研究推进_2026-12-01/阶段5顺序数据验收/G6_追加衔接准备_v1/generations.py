"""Small immutable metadata generations; quality and canonical data stay referenced."""
from common_next import *
from bounded_store import whitelist,checked as checked_relative
from datetime import datetime,timezone

def freeze_seed(prior_path,table,out):
    if table not in TABLES:raise ValueError('G6-only')
    out=Path(out)
    if out.exists():raise RuntimeError('seed immutable;choose new generation')
    prior=read_json(prior_path);e=prior['tables'][table]
    isgen=prior.get('kind')=='G6_COMPOSED_QUALITY_GENERATION'
    state_binding=e['live_state'] if isgen else e['parent_state'];spec_binding=e['live_spec'] if isgen else e['parent_spec']
    checked(state_binding);checked(spec_binding);state=read_json(state_binding['path']);spec=read_json(spec_binding['path'])
    if isgen:parts=e['parts']
    else:
        base={p['part_id']:p for p in state['committed_parts']};parts=[];root=Path(state_binding['path']).parent
        for p in e['parts']:
            b=base[p['parent_part_id']];assert (root/b['facts']['path']).resolve()==Path(p['facts']['path']).resolve() and b['facts']['sha256']==p['facts']['sha256']
            parts.append({'part_id':p['parent_part_id'],'base_receipt':b,'facts':p['facts'],'quality':p['quality'],'errors':p['errors'],'qc':p['qc'],'row_masks':p['row_masks'],'quality_origin':'LEGACY_PREFIX_ZERO_CORRECTION'})
    assert len(parts)==len(state['committed_parts'])
    out.mkdir(parents=True);atomic_json(out/'state.snapshot.json',state);atomic_json(out/'spec.snapshot.json',spec)
    seed={'table':table,'prior':binding(prior_path),'source_contract_hash':fixed_contract_hash(spec),'source_file_id':spec['source_file_id'],'state_snapshot':binding(out/'state.snapshot.json'),'spec_snapshot':binding(out/'spec.snapshot.json'),'base_receipts':state['committed_parts'],'parts':parts,'rows':state['committed_rows'],'no_facts_or_quality_copied':True}
    atomic_json(out/'seed.json',seed);return out/'seed.json'

def prove_prefix(seed,newstate):
    n=len(seed['base_receipts'])
    if newstate['committed_parts'][:n]!=seed['base_receipts']:raise RuntimeError('old part prefix differs;cannot rebind quality')
    if newstate['committed_rows']<seed['rows']:raise RuntimeError('state shrank')
    if len({p['part_id'] for p in newstate['committed_parts']})!=len(newstate['committed_parts']):raise RuntimeError('repeated part id')
    return n

def register_generation(seed_path,table_root,out,run_scope,kernel_path):
    seed=read_json(seed_path);checked(seed['state_snapshot']);checked(seed['spec_snapshot']);checked(seed['prior']);table=seed['table'];root=Path(table_root);out=Path(out)
    spec,state=whitelist(root,'committed_partial_data_qa');n=prove_prefix(seed,state)
    if spec['source_file_id']!=seed['source_file_id'] or fixed_contract_hash(spec)!=seed['source_contract_hash']:raise RuntimeError('data contract changed')
    if run_scope.get('status')!='CONTROLLER_APPROVED_RUN_SCOPE' or run_scope.get('data_contract_sha256')!=seed['source_contract_hash'] or run_scope.get('source_file_id')!=seed['source_file_id']:raise PermissionError('explicit bound runscope required')
    if canonical_hash(run_scope) not in state.get('completed_scope_ids',[]):raise RuntimeError('run scope not completed')
    if not state.get('authorized_scope_complete'):raise RuntimeError('run not finalized')
    parts=list(seed['parts'])
    for b in state['committed_parts'][n:]:
        def bind(k):return binding(checked_relative(root,b[k]))
        parts.append({'part_id':b['part_id'],'base_receipt':b,'facts':bind('facts'),'quality':bind('quality'),'errors':bind('errors'),'qc':bind('qc'),'row_masks':None,'quality_origin':'NEW_G6_ZERO_SAFE_PART'})
    if out.exists():raise RuntimeError('generation immutable')
    out.mkdir(parents=True);atomic_json(out/'state.snapshot.json',state);atomic_json(out/'spec.snapshot.json',spec)
    e={'live_state':binding(root/'state.json'),'live_spec':binding(root/'spec.json'),'state_snapshot':binding(out/'state.snapshot.json'),'spec_snapshot':binding(out/'spec.snapshot.json'),'table_root':str(root.resolve()),'parts':parts,'status':state['status'],'rows':state['committed_rows'],'legacy_overlay_part_ids':[p['part_id'] for p in parts if p['row_masks']]}
    manifest={'kind':'G6_COMPOSED_QUALITY_GENERATION','version':VERSION,'at_utc':datetime.now(timezone.utc).isoformat(),'generation_id':run_scope['generation'],'seed':binding(seed_path),'tables':{table:e},'prefix_proof':{'old_parts_unchanged':n,'old_rows':seed['rows'],'new_parts':len(parts)-n,'new_rows':state['committed_rows']-seed['rows']},'new_kernel':binding(kernel_path),'run_scope':run_scope,'facts_copied':0,'quality_rebuilt':0,'source_RG_reads_registration':0,'controller_signoff':None}
    atomic_json(out/'generation.json',manifest);return out/'generation.json'

def compose_generations(paths,out,generation_id):
    """Optional metadata-only registry for independently advanced G6 tables."""
    tables={};inputs=[]
    for path in paths:
        g=read_json(path)
        if g.get('kind')!='G6_COMPOSED_QUALITY_GENERATION':raise ValueError('not G6generation')
        for t,e in g['tables'].items():
            if t in tables:raise ValueError('duplicate table;no implicit latest-wins')
            checked(e['live_state']);checked(e['live_spec']);tables[t]=e
        inputs.append(binding(path))
    out=Path(out)
    if out.exists() or not tables:raise RuntimeError('new immutable nonempty registry required')
    atomic_json(out,{'kind':'G6_COMPOSED_QUALITY_GENERATION','version':VERSION,'generation_id':generation_id,'tables':tables,'table_generation_inputs':inputs,'facts_copied':0,'quality_rebuilt':0,'controller_signoff':None});return out
