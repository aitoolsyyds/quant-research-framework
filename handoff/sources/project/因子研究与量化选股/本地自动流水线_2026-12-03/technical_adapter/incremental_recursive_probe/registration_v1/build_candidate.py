"""Compile one additive candidate against A's existing ledger without opening that ledger."""
from copy import deepcopy
import json
from pathlib import Path
import re
import sys

from entry import (AUTHORITY,FAMILY,HERE,PARENT,PIPELINE,PROJECT,PYTHON,STATE,TASK,compute_argv,
                   document,encoded,load_compare,pin,pinned,require)

A=PIPELINE/'runtime_multifamily_v1'
BINDING_SHA='ec51375789e344557bd12cccc967768b39e5a73a8e57f957821a727cdd12e240'


def write(path,value):
    raw=encoded(value)
    with path.open('xb') as w:
        w.write(raw)
    return pin(path,raw)


def without_duplicate(refs):
    found={}
    for item in refs:
        path=item['path']
        require(found.setdefault(path,item)==item,'DUPLICATE_PIN_DRIFT')
    return list(found.values())


def main():
    binding,bpin=document(A/'binding.json')
    require(bpin['sha256']==BINDING_SHA and binding['active_state_dir']==str(STATE),'EXACT_A_BINDING')
    oldcfg,cpin=document(A/'config.json',expected=binding['config'])
    oldreg,rpin=document(A/'registry.json',expected=binding['registry'])
    require(oldreg['state_dir']==str(STATE),'ONLY_EXISTING_SCHEDULER_STATE')
    match=load_compare()
    plan,ppin=document(match.PLAN)
    _,mpin=document(PARENT/'delivery_manifest.json')
    require(match.binding()[-1]==plan and mpin['sha256']=='09f0c58642c75c960b9fcf90e49d89e5d1a5ceb6f0a2171da1cb20ae82f67a59',
            'MATCHED_CANDIDATE_AND_PLAN_PINS')
    authority=dict(status='APPROVED_PRICE265_SINGLE_MATCHED_INCREMENTAL_PROBE',
                   plan=ppin,code=mpin,output=str(match.AFTER),effects=False)
    authority_pin=pin(AUTHORITY,encoded(authority))
    template=write(HERE/'controller_release_template.json',authority)
    require(template['sha256']==authority_pin['sha256'],'EXACT_PROSPECTIVE_AUTHORITY_BYTES')
    limits=dict(rss_bytes=1<<30,threads=2,output_bytes=64<<20,timeout_seconds=900)
    production='price265_validation_production'
    comparison='price265_validation_comparison'
    cfg=deepcopy(oldcfg)
    for name,lane in ((production,'production'),(comparison,'comparison')):
        cfg['resource_limits']['classes'][name]=dict(lane=lane,**{k:v for k,v in limits.items() if k!='timeout_seconds'})
    command=compute_argv(authority_pin['sha256'],match.AFTER)
    readback=command[:4]+['check',*command[5:]]
    inputs=without_duplicate([authority_pin,ppin,mpin,plan['prior_expected'],*plan['stc'].values(),
                              *plan['scope'].values(),*[v for k,v in plan['baseline'].items()
                              if k in ('ready','report','metrics','ordered_subset')]])
    row=dict(id=TASK,family=FAMILY,type='program_validation',full_history_completion_credit=False,dependencies=[],
             command=command,check_command=readback,cwd=str(PROJECT.parent),inputs=inputs,outputs=[str(match.AFTER)],
             resume_policy='fresh_only',resource_class=production,check_resource_class=comparison,
             timeout_seconds=limits['timeout_seconds'],max_attempts=1)
    cfg['tasks'].append(row)
    reg=deepcopy(oldreg)
    reg['output_roots'].append(str(PARENT))
    scripts=[Path(command[3]),PARENT/'compare.py',
             PIPELINE/'technical_adapter/price_capacity_probe/probe.py',
             PIPELINE/'technical_adapter/incremental_recursive_candidate/candidate.py',
             PIPELINE/'technical_adapter/price_production_adopted_stc/boundary.py',
             PIPELINE/'technical_adapter/price_production_adopted_stc/registration.py',
             PIPELINE/'technical_adapter/price_production_adopted_stc/readback.py',
             PIPELINE/'technical_adapter/price_production_adopted/production.py',
             PIPELINE/'technical_adapter/price_production_adopted/mask_plan.py',
             Path(plan['stc']['checker']['path'])]
    code=[pin(PYTHON,PYTHON.read_bytes()),*[pinned(p,128<<10)[1] for p in scripts]]
    for role,argv,schema in (('compute',command,'declared_outputs_v1'),
                             ('check',readback,'validator_receipt_v1')):
        reg['entries'].append(dict(role=role,argv_prefix=argv[:4],tail_regex=[re.escape(x) for x in argv[4:]],
                                   output_args=[3],output_schema=schema,cwd=row['cwd'],pins=code,
                                   limits=limits,checkpoint_safe=False))
    new_c=write(HERE/'config_candidate.json',cfg)
    new_r=write(HERE/'registry_candidate.json',reg)
    sys.path.insert(0,str(PIPELINE/'scheduler_v2'))
    from contracts import check_pin,load_plan
    a,old_limits,old_nodes,old_versions=load_plan(Path(cpin['path']),Path(rpin['path']),verify_inputs=False)
    b,new_limits,new_nodes,new_versions=load_plan(Path(new_c['path']),Path(new_r['path']),verify_inputs=False)
    require(a==b==STATE and len(old_nodes)==10 and set(new_nodes)==set(old_nodes)|{TASK}
            and all(old_nodes[k]==new_nodes[k] for k in old_nodes)
            and (old_limits['production_slots'],old_limits['comparison_slots'])==(1,1)
            and (new_limits['production_slots'],new_limits['comparison_slots'])==(1,1)
            and new_limits['min_free_disk_bytes']==old_limits['min_free_disk_bytes']==8<<30
            and all(old_limits[k]==new_limits[k] for k in old_limits if k!='classes')
            and old_versions['scope_sha256']==new_versions['scope_sha256'],'SAME_RUNTIME_PLAN_IDENTITIES')
    for ref in inputs:
        if ref!=authority_pin:
            check_pin(ref)
    ordered=list(old_nodes)
    mom=binding['dispatch']['inserted_task']
    after=binding['dispatch']['after']
    ordered.remove(mom)
    ordered.insert(ordered.index(after)+1,mom)
    ordered.append(TASK)
    proof=dict(status='ADDITIVE_MULTIFAMILY_PLAN_CANDIDATE_ONLY',writes_to_state=False,state_dir=str(STATE),
               existing_task_identities={k:v['identity'] for k,v in old_nodes.items()},
               new_task_identity=new_nodes[TASK]['identity'],deferred_input=authority_pin,
               order_preserving_A_dispatch_then_validation=ordered,real_formulas=0,quotes_read=0)
    write(HERE/'candidate_binding.json',dict(config=new_c,registry=new_r,base_A=bpin,scope=plan['scope'],
                                          task=row,proof=proof))
    print(json.dumps(proof,ensure_ascii=False),flush=True)


if __name__=='__main__':
    main()
