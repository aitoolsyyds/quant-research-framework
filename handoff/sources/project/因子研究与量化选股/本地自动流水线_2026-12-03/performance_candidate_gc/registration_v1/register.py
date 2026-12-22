"""Emit the additive scheduler fragment and isolated synthetic replay config."""
from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path
import re
import sys

from worker import (CANDIDATE, CHECK_CAP, DISK_RESERVE, FAKE, FAKE_ID, FAKE_OUT, FAMILY,
                    GIB, HERE, MIB, OUT, OUTPUT_CAP, OWNER, PROJECT, REAL_ID, SCOPE, SCOPE_SHA,
                    STAGE, control, need, write)

BASE=PROJECT/'runtime_multifamily_v1'
BASE_CONFIG_SHA='9d40282b34ae24c03411910729f2a566c8f63d496d0b6c2989acd486e7580994'
BASE_REGISTRY_SHA='8f70939e00b6b648000cb61d9eb4e199232129f0a9d33c894f1eed0646936085'
BASE_BINDING_SHA='ec51375789e344557bd12cccc967768b39e5a73a8e57f957821a727cdd12e240'
UPSTREAM=CANDIDATE/'delivery_manifest.json'
UPSTREAM_SHA='de314ff8724b29d622108721692a570982b26fc739774262c10305445b037e20'
COMPUTE='program_validation_gc_compute_v1'
CHECK='program_validation_gc_check_v1'
TIMEOUT=3600
PILOT='fiscal162.201104.201105'
SCHEDULER=PROJECT/'scheduler_v2'
PYTHON=PROJECT.parents[1]/'.venv-qlib/bin/python'


def pin(path):
    raw=path.read_bytes()
    return dict(path=str(path),bytes=len(raw),sha256=sha256(raw).hexdigest())


def stage():
    return dict(schema_version=1,stage=STAGE,efficacy_authorized=False)


def registration(mode,wrapper_inputs):
    real=mode=='real'
    out, task=(OUT,REAL_ID) if real else (FAKE_OUT,FAKE_ID)
    compute=dict(lane='production',rss_bytes=4*GIB if real else GIB,threads=2,output_bytes=OUTPUT_CAP)
    check=dict(lane='comparison',rss_bytes=CHECK_CAP if real else GIB,threads=2,output_bytes=2*MIB)
    prefix=[str(PYTHON),'-B','-u',str(HERE/'worker.py')]
    tail=[mode,str(SCOPE),SCOPE_SHA,str(out)]
    src=[HERE/'worker.py',CANDIDATE/'benchmark.py',CANDIDATE/'gc_scope.py',
         SCHEDULER/'processes.py',SCHEDULER/'contracts.py']
    src.append(CANDIDATE/('real_workload.py' if real else 'fixture.py'))
    if real:
        src += [PROJECT/'adapters'/name for name in ('entry.py','check_fiscal.py','inventory.py')]
    pins=[pin(path) for path in [PYTHON,*src]]
    entries=[dict(role=phase,argv_prefix=prefix,
        tail_regex=[re.escape(arg) for arg in [phase,*tail]],pins=pins,checkpoint_safe=False,
        cwd=str(HERE),limits={k:resource[k] for k in ('rss_bytes','threads','output_bytes')} | {'timeout_seconds':TIMEOUT},
        output_args=[4] if phase=='compute' else [],
        output_schema='declared_outputs_v1' if phase=='compute' else 'validator_receipt_v1')
        for phase,resource in (('compute',compute),('check',check))]
    row=dict(id=task,family=FAMILY,work_kind='program_validation',formal_factor_completion_weight=0,
        dependencies=[PILOT] if real else [],command=[*prefix,'compute',*tail],check_command=[*prefix,'check',*tail],
        cwd=str(HERE),inputs=wrapper_inputs,outputs=[str(out)],resume_policy='fresh_only',
        resource_class=COMPUTE,check_resource_class=CHECK,timeout_seconds=TIMEOUT,max_attempts=1)
    return row,entries,{COMPUTE:compute,CHECK:check}


def main():
    scope,scope_pin=control(SCOPE)
    upstream,upstream_pin=control(UPSTREAM)
    need(scope_pin['sha256']==SCOPE_SHA and upstream_pin['sha256']==UPSTREAM_SHA
         and upstream['real_scope']==scope_pin and scope['full_keys']==14256 and scope['independent_samples']==324,
         'FROZEN_BENCHMARK_DELIVERY')
    src=[scope['policy'],scope['ready'],scope['compute_exit'],scope['check_receipt'],
         *(r['commit'] for r in scope['scope'])]
    row,entries,classes=registration('real',[scope_pin,upstream_pin,*src])
    config,config_pin=control(BASE/'config.json')
    registry,registry_pin=control(BASE/'registry.json')
    binding,binding_pin=control(BASE/'binding.json')
    need((config_pin['sha256'],registry_pin['sha256'],binding_pin['sha256'])==
         (BASE_CONFIG_SHA,BASE_REGISTRY_SHA,BASE_BINDING_SHA)
         and binding['config']==config_pin and binding['registry']==registry_pin
         and registry['state_dir']==str(OWNER),'EXACT_BASELINE_MULTIFAMILY')
    limits=config['resource_limits']
    need((limits['production_slots'],limits['comparison_slots'],limits['memory_budget_bytes'],limits['min_free_disk_bytes'])==
         (1,1,9*GIB,DISK_RESERVE) and PILOT in {t['id'] for t in config['tasks']},'EXISTING_GLOBAL_LEDGER')
    write(HERE/'registration_candidate.json',stage() | dict(status='ADDITIVE_PROGRAM_VALIDATION_NOT_ACTIVATED',
        base={'binding':binding_pin,'config':config_pin,'registry':registry_pin},
        state_dir_must_equal=str(OWNER),tasks_append=[row],policy_entries_append=entries,
        classes_append=classes,output_roots_append=[str(HERE/'results')],
        artifact_manifest_relative='RESULT_READY.json',formal_factor_completion_keys=0,
        real_benchmark_started=False,program_validation=True))
    preview_cfg,preview_policy=deepcopy(config),deepcopy(registry)
    preview_cfg['tasks'].append(row)
    preview_cfg['resource_limits']['classes'].update(classes)
    preview_policy['entries'].extend(entries)
    preview_policy['output_roots'].append(str(HERE/'results'))
    write(HERE/'merged_plan_only_config.json',preview_cfg)
    write(HERE/'merged_plan_only_registry.json',preview_policy)
    fake,fake_entries,fake_classes=registration('artificial',[scope_pin,upstream_pin])
    write(FAKE/'config.json',stage() | dict(tasks=[fake],resource_limits=dict(production_slots=1,
          comparison_slots=1,memory_budget_bytes=2*GIB,min_free_disk_bytes=DISK_RESERVE,classes=fake_classes)))
    write(FAKE/'registry.json',stage() | dict(state_dir=str(FAKE/'state'),entries=fake_entries,
          output_roots=[str(FAKE_OUT.parent)]))
    print(json.dumps(dict(mode='CONTROL_CANDIDATE_ONLY',program_validation=REAL_ID,state=str(OWNER),
                          merged_tasks=len(preview_cfg['tasks']),effects=False)))


if __name__=='__main__':
    main()
