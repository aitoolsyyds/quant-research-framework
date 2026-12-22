"""Collect the fixed fiscal-162 stage on the existing local account and ledger."""
import argparse
import hashlib
import json
from pathlib import Path
import sqlite3
import time

from evidence import CTL, HERE, FIRST, STAGE, doc, load, need, payload_inventory, periods_for, snapshot, verify
from ledger import BASE_KEYS, BASE_PERIODS, NAMES, commit, ledger_snapshot, recover, writer

WORK=HERE/'export_work'
ADOPTION=CTL/'自动财报162阶段验收收集器采用_v1.json'
WAIT={'pending','running','checking','paused','interrupted','not_registered'}


def memo_valid(context,node,row,old):
    if not old or row['identity']!=old['identity'] or row['result_identity']!=old['sqlite_result_identity']:
        return False
    core=context['core']
    for ref in (old['ready'],old['independent_receipt'],old['compute']['exit'],old['check']['exit'],
                *old['compute']['proofs'].values(),*old['check']['proofs'].values()):
        doc(ref['path'],ref)
    root=Path(node['task']['outputs'][0])
    _, signature=payload_inventory(root,node['work_resource']['output_bytes'],{},core.encoded,metadata_only=True)
    return signature==old['output_stat_fingerprint']


def collect(context,memo):
    rows,paused=snapshot(context)
    states={}
    errors=[]
    verified=[]
    core=context['core']
    for key,node in context['nodes'].items():
        row=rows.get(key)
        states[key]=row['state'] if row else 'not_registered'
        if row is None:
            continue
        if row['identity']!=node['identity']:
            states[key]='evidence_failed'
            errors.append(dict(task_id=key,code='TASK_IDENTITY_DRIFT',detail='SQLite identity differs from fixed bundle.'))
        elif row['state']=='passed':
            try:
                core.recheck_inputs(node,'compute')
                core.recheck_inputs(node,'check')
                old=memo.get(key)
                if memo_valid(context,node,row,old):
                    record=old
                else:
                    record=verify(context,node,row)
                latest,_=snapshot(context)
                need(latest.get(key)==row,'SQLITE_TASK_CHANGED_DURING_ACCEPTANCE')
            except (ValueError,OSError,KeyError,TypeError,AttributeError,sqlite3.Error) as err:
                states[key]='evidence_failed'
                errors.append(dict(task_id=key,code='PASSED_EVIDENCE_REJECTED',detail=str(err)))
                memo.pop(key,None)
                continue
            verified.append(record)
            memo[key]=record
        elif row['state'] not in WAIT:
            errors.append(dict(task_id=key,code='TASK_NOT_ACCEPTED',detail=row['reason'] or row['state']))
    return dict(paused=paused,states=states,verified=verified,exceptions=errors)


def add_baseline(context,result):
    try:
        s=ledger_snapshot(CTL,context)
        known=s['official']
        fresh=[]
        for rec in result['verified']:
            if rec['task_id'] in s['index']['pairs']:
                need(s['index']['pairs'][rec['task_id']]['sqlite_result_identity']==rec['sqlite_result_identity'],
                     'ACCEPTED_RESULT_DRIFT')
            elif rec['task_id']!=FIRST and not set(rec['months'])&set(known):
                fresh.append(rec)
        for task in s['index']['pairs']:
            if not any(r['task_id']==task for r in result['verified']):
                result['exceptions'].append(dict(task_id=task,code='ACCEPTED_INDEX_EVIDENCE_NO_LONGER_CURRENT'))
        result['official']=dict(periods=len(known),accepted_keys=sum(known.values()),source_baseline_keys=BASE_KEYS)
        result['eligible_new_pairs']=[r['task_id'] for r in fresh]
        result['eligible_new_keys']=sum(r['structure_keys'] for r in fresh)
    except (ValueError,OSError,KeyError,TypeError) as err:
        result['official']=None
        result['eligible_new_pairs']=[]
        result['eligible_new_keys']=0
        result['exceptions'].append(dict(code='OFFICIAL_BASELINE_CONFLICT',detail=str(err)))
    return result


def adopted(expected_sha,context):
    authority,_=doc(ADOPTION,{'sha256':expected_sha})
    manifest,pin=doc(HERE/'delivery_manifest.json')
    need(authority['schema_version']==1 and authority['status']=='ROOT_ADOPTED_AUTOMATIC_FISCAL162_EXPORT'
         and authority['stage']==STAGE and authority['efficacy_authorized'] is False
         and authority['scope_bundle']==context['bundle'] and authority['collector_manifest']==pin
         and authority['official_baseline']=={'periods':18,'accepted_keys':BASE_KEYS}
         and authority['allowed_outputs']==[str(CTL/n) for n in NAMES],
         'EXACT_ROOT_EXPORT_ADOPTION_REQUIRED')
    for ref in manifest['code_files']:
        p=Path(ref['path'])
        need(p.parent==HERE and hashlib.sha256(p.read_bytes()).hexdigest()==ref['sha256'],'ADOPTED_COLLECTOR_CODE_DRIFT')


def export(context,memo):
    with writer(WORK):
        recovered=recover(CTL,WORK)
        # Recheck current task identities and output metadata within the writer lease.
        result=collect(context,memo)
        s=ledger_snapshot(CTL,context)
        known={r['task_id']:r for r in result['verified']}
        need(all(key in known and s['index']['pairs'][key]['sqlite_result_identity']==known[key]['sqlite_result_identity']
                 for key in s['index']['pairs']),'OFFICIAL_PREVIOUSLY_ACCEPTED_EVIDENCE_DRIFT')
        changed=commit(CTL,WORK,s,result['verified'])
        return dict(application='official_export',recovered=recovered or [],new_pairs=changed,
                    report=add_baseline(context,result))


def overview(context):
    return dict(status='FIXED_FISCAL162_COLLECTION_PLAN',stage=STAGE,efficacy_authorized=False,
      scope_bundle=context['bundle'],runtime_state=str(context['root']),baseline_periods=18,
      baseline_keys=BASE_KEYS,already_adopted_first_pair=context['pilot_pin'],planned_axis_keys=79327674,
      tasks=[dict(task_id=k,identity=v['identity'],periods=periods_for(k),
                  structure_keys=sum(context['months'][p]['total_keys'] for p in periods_for(k)),
                  prespecified_numeric_cases=5832) for k,v in context['nodes'].items()],
      write_targets=[str(CTL/n) for n in NAMES],supports_only_frozen_fiscal162_queue=True,
      original_prepare_body_reads=0)


def emit(data):
    print(json.dumps(data,ensure_ascii=False,sort_keys=True),flush=True)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    subs=p.add_subparsers(dest='command',required=True)
    subs.add_parser('plan')
    subs.add_parser('dry-run')
    e=subs.add_parser('export')
    e.add_argument('--adoption-sha256',required=True)
    f=subs.add_parser('follow')
    f.add_argument('--adoption-sha256')
    f.add_argument('--interval',type=int,default=30)
    f.add_argument('--timeout',type=int,default=14400)
    a=p.parse_args()
    try:
        ctx=load()
        memo={}
        if a.command=='plan':
            emit(overview(ctx))
        elif a.command=='dry-run':
            result=add_baseline(ctx,collect(ctx,memo))
            emit(result)
            return int(bool(result['exceptions']))
        else:
            if a.adoption_sha256:
                adopted(a.adoption_sha256,ctx)
            if a.command=='export':
                result=export(ctx,memo)
                emit(result)
                return int(bool(result['report']['exceptions']))
            need(1<=a.interval<=60 and a.timeout>0,'FOLLOW_INTERVAL_OR_TIMEOUT')
            end=time.monotonic()+a.timeout
            last=None
            while True:
                if a.adoption_sha256:
                    app=export(ctx,memo)
                    report=app['report']
                else:
                    app=None
                    report=add_baseline(ctx,collect(ctx,memo))
                current={k:report[k] for k in ('paused','states','eligible_new_pairs','eligible_new_keys','exceptions','official')}
                if current!=last or (app and (app['new_pairs'] or app['recovered'])):
                    emit(dict(status='FOLLOW_OBSERVED',**current,publication=app and {
                        'new_pairs':app['new_pairs'],'recovered':app['recovered']}))
                    last=current
                if not set(report['states'].values())&WAIT:
                    emit(dict(status='FOLLOW_TERMINAL',verified=len(report['verified']),report=report))
                    return int(bool(report['exceptions']))
                if report['paused'] and not set(report['states'].values())&{'running','checking'}:
                    emit(dict(status='FOLLOW_SUSPENDED_BY_EXISTING_PAUSE',report=report))
                    return 3
                if time.monotonic()>=end:
                    emit(dict(status='FOLLOW_TIMEOUT_WITH_UNFINISHED_TASKS',report=report))
                    return 3
                time.sleep(min(a.interval,max(0,end-time.monotonic())))
        return 0
    except (ValueError,OSError,KeyError,TypeError,AttributeError,sqlite3.Error) as err:
        emit(dict(status='REJECTED',stage=STAGE,reason=str(err),efficacy_authorized=False))
        return 2


if __name__=='__main__':
    raise SystemExit(main())
