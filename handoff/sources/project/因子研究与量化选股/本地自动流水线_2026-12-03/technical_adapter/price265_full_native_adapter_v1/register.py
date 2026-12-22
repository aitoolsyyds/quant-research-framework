"""Compile only: capacity append for A and a parked whole-bucket task fragment."""
from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path
import re
import sys

from entry import HERE,PIPELINE,PROFILE,PROJECT,STATE,need,pin


def encode(x):
    return (json.dumps(x,sort_keys=True,ensure_ascii=False,separators=(',',':'),allow_nan=False)+'\n').encode()


def put(path,obj):
    raw=encode(obj)
    with path.open('xb') as f:
        f.write(raw)
    return pin(path,raw)


def load(ref):
    p=Path(ref['path'])
    raw=p.read_bytes()
    need(pin(p,raw)==ref,'FROZEN_A_BASE_PIN')
    return json.loads(raw)


def template(selection,plan,cap,seconds):
    task,family,out,auth=PROFILE[selection]
    py=PROJECT.parent/'.venv-qlib/bin/python'
    exe=HERE/'entry.py'
    code=[pin(HERE/name) for name in ('annual.py','compact.py','entry.py')]
    authority=dict(status='APPROVED_PRICE265_ANNUAL_ADAPTER_RUN',selection=selection,
                   plan=plan,output=str(out),code=code,output_cap=cap,effects=False)
    deferred=pin(auth,encode(authority))
    template_ref=put(HERE/f'{selection}_controller_template.json',authority)
    need(template_ref['sha256']==deferred['sha256'],'EXACT_PROSPECTIVE_AUTHORITY_BYTES')
    commands=[[str(py),'-B','-u',str(exe),role,selection,str(auth),deferred['sha256'],str(out)]
              for role in ('compute','check')]
    limits=dict(output_bytes=cap,rss_bytes=1<<30,threads=2,timeout_seconds=seconds)
    classes={f'{task}_{lane}':dict(lane=lane,**{k:v for k,v in limits.items() if k!='timeout_seconds'})
             for lane in ('production','comparison')}
    entry_pins=[pin(py),*code,
       pin(HERE.parent/'incremental_recursive_candidate_v2/compare.py'),
       pin(HERE.parent/'incremental_recursive_candidate_v2/candidate.py'),
       pin(HERE.parent/'price_capacity_probe/probe.py'),
       pin(HERE.parent/'price_production_adopted/production.py'),
       pin(HERE.parent/'price_production_adopted_stc/readback.py')]
    entries=[dict(role=role,argv_prefix=argv[:4],tail_regex=[re.escape(s) for s in argv[4:]],output_args=[4],
                  cwd=str(PROJECT.parent),pins=entry_pins,limits=limits,
                  checkpoint_safe=role=='compute',output_schema=schema)
             for role,argv,schema in zip(('compute','check'),commands,('declared_outputs_v1','validator_receipt_v1'),strict=True)]
    p=load(plan)
    pins=[deferred,plan,p['original_expectation'],*p['stc'].values(),*p['base_scope'].values()]
    node=dict(id=task,family=family,dependencies=[],command=commands[0],check_command=commands[1],
         cwd=str(PROJECT.parent),inputs=pins,outputs=[str(out)],resume_policy='checkpoint',
         resource_class=f'{task}_production',check_resource_class=f'{task}_comparison',
         timeout_seconds=seconds,max_attempts=1)
    if selection=='capacity':
        node|=dict(type='program_validation',full_history_completion_credit=False)
    return dict(tasks_append=[node],classes_append=classes,output_roots_append=[str(HERE)],
                policy_entries_append=entries,deferred_inputs=[deferred],approval_template=template_ref)


def main():
    a=PIPELINE/'runtime_multifamily_v1/program_validation_gc_candidate/binding.json'
    ba=pin(a)
    need(ba['sha256']=='21b68aa75d19c7a5f36108ee91f3bb94264025f4304eaec8b642eb00c2116b5a','PINNED_A_GC_PROFILE')
    root=load(ba)
    config=load(root['config'])
    registry=load(root['registry'])
    plan=pin(HERE/'ANNUAL_PLAN.json')
    capacity=template('capacity',plan,256<<20,21600)
    full=template('full',plan,64<<20,86400)
    c,r=deepcopy(config),deepcopy(registry)
    c['tasks'].extend(capacity['tasks_append'])
    c['resource_limits']['classes'].update(capacity['classes_append'])
    r['entries'].extend(capacity['policy_entries_append'])
    r['output_roots'].extend(capacity['output_roots_append'])
    cf=put(HERE/'capacity_config_candidate.json',c)
    rf=put(HERE/'capacity_registry_candidate.json',r)
    sys.path.insert(0,str(PIPELINE/'scheduler_v2'))
    from contracts import load_plan
    s,l,old,v=load_plan(Path(root['config']['path']),Path(root['registry']['path']),verify_inputs=False)
    s1,l1,new,v1=load_plan(Path(cf['path']),Path(rf['path']),verify_inputs=False)
    ident=PROFILE['capacity'][0]
    need(s==s1==STATE and set(new)==set(old)|{ident} and len(old)==11
         and all(old[k]==new[k] for k in old) and v['scope_sha256']==v1['scope_sha256']
         and (l['production_slots'],l['comparison_slots'],l['memory_budget_bytes'],l['min_free_disk_bytes'])
         ==(1,1,9<<30,8<<30) and all(l[k]==l1[k] for k in l if k!='classes'),
         'EXISTING_SINGLE_LEDGER_AND_COMPILED_NODES_UNCHANGED')
    delta=put(HERE/'registration_candidate.json',dict(base_A_GC=ba,base_config=root['config'],base_registry=root['registry'],
        state_dir=str(STATE),capacity_append=capacity,full_44_native_parked=full,
        candidate_capacity_config=cf,candidate_capacity_registry=rf,compiled_old_nodes=len(old),
        old_identities={k:x['identity'] for k,x in old.items()},new_capacity_identity=new[ident]['identity'],
        whole_annual_enabled=False,capacity_execution_enabled=False,real_opened=0,effects=False))
    print(json.dumps(delta),flush=True)


if __name__=='__main__':
    main()
