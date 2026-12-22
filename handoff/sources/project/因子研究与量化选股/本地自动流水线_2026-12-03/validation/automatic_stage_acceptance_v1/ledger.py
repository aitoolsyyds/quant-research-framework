"""Whitelisted staged export with compare-before-replace recovery."""
from contextlib import contextmanager
from datetime import datetime,timezone
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path

from evidence import FIRST, STAGE, need, periods_for

AXIS='FISCAL162_formal_axis_current'
BASE_PERIODS=('202012',*(f'2010{i:02d}' for i in range(1,13)),*(f'2011{i:02d}' for i in range(1,6)))
BASE_KEYS=7367112
INDEX='自动财报162阶段验收索引_v1.json'
PROGRESS='阶段进度百分比_当前.json'
EVENTS='验收记录.jsonl'
NAMES=(INDEX,EVENTS,PROGRESS)
EVENT='AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1'


def now():
    return datetime.now(timezone.utc).isoformat()


def wire(value):
    return (json.dumps(value,ensure_ascii=False,indent=2,sort_keys=False,allow_nan=False)+'\n').encode()


def sha(raw):
    return None if raw is None else sha256(raw).hexdigest()


def read(path):
    need(path.resolve()==path and not path.is_symlink(),'UNSAFE_LEDGER_PATH')
    if not path.exists():
        return None
    need(path.is_file(),'NONREGULAR_LEDGER_TARGET')
    with path.open('rb') as f:
        raw=f.read((16<<20)+1)
    need(0<len(raw)<=16<<20,'OFFICIAL_CONTROL_FILE_CAP')
    return raw


def ledger_snapshot(ctl, context):
    raw={n:read(ctl/n) for n in NAMES}
    need(raw[EVENTS] is not None and raw[PROGRESS] is not None and raw[EVENTS].endswith(b'\n'),'OFFICIAL_LEDGER_REQUIRED')
    progress=json.loads(raw[PROGRESS])
    fiscal=progress[AXIS]
    pilot=context['pilot_pin']
    index=json.loads(raw[INDEX]) if raw[INDEX] is not None else {
        'schema_version':1,'stage':STAGE,'family':'FISCAL162','baseline_periods':list(BASE_PERIODS),
        'baseline_keys':BASE_KEYS,'scope_bundle':context['bundle'],'pilot_acceptance':pilot,'pairs':{},
        'all_keys_independent_arithmetic':False,'efficacy_authorized':False}
    need(index['schema_version']==1 and index['stage']==STAGE and index['family']=='FISCAL162'
         and tuple(index['baseline_periods'])==BASE_PERIODS and index['baseline_keys']==BASE_KEYS
         and index['scope_bundle']==context['bundle'] and index['pilot_acceptance']==pilot
         and index['efficacy_authorized'] is False and index['all_keys_independent_arithmetic'] is False,
         'OFFICIAL_INDEX_BASELINE_CONFLICT')
    official={p:context['months'][p]['total_keys'] for p in BASE_PERIODS}
    need(sum(official.values())==BASE_KEYS,'FROZEN_BASELINE_KEYS_CONFLICT')
    log=[json.loads(line) for line in raw[EVENTS].splitlines()]
    need(sum(x.get('event')=='real_automatic_fiscal_pilot_root_acceptance' and x.get('receipt')==pilot
             and x.get('accepted_keys')==context['pilot']['scope']['structure_keys'] for x in log)==1,
         'OFFICIAL_FIRST_PAIR_LOG_CONFLICT')
    indexed_events={}
    for e in log:
        if e.get('event')==EVENT:
            name=e['task_id']
            need(name not in indexed_events,'DUPLICATE_OFFICIAL_ACCEPTANCE_EVENT')
            indexed_events[name]=e
    need(set(indexed_events)==set(index['pairs']),'ACCEPTANCE_INDEX_EVENT_CONFLICT')
    for task,record in index['pairs'].items():
        periods=periods_for(task)
        need(task!=FIRST and task in context['nodes'] and record['task_id']==task
             and record['identity']==context['nodes'][task]['identity'] and tuple(record['months'])==periods
             and record['sqlite_result_identity']==indexed_events[task]['result_identity']
             and indexed_events[task]['periods']==list(periods)
             and indexed_events[task]['added_keys']==record['structure_keys']
             and indexed_events[task]['prespecified_numeric_cases']==record['prespecified_numeric_cases']==5832,
             'INDEX_TASK_OR_EVENT_CONFLICT')
        need(sum(record['months'][p]['keys'] for p in periods)==record['structure_keys'],
             'INDEX_PAIR_TOTAL_CONFLICT')
        for p in periods:
            keys=record['months'][p]['keys']
            need(p not in official and keys==context['months'][p]['total_keys'],'DUPLICATE_OR_MISMATCHED_INDEX_MONTH')
            official[p]=keys
    declared=fiscal['accepted_periods']
    need(len(declared)==len(set(declared)) and set(declared)==set(official)
         and fiscal['accepted_keys']==sum(official.values()) and fiscal['planned_keys']==79327674
         and fiscal['planned_periods']==192 and fiscal['effects'] is False,
         'OFFICIAL_PROGRESS_BASELINE_CONFLICT')
    return dict(raw=raw,progress=progress,index=index,official=official)


def changes(ctl,snapshot,records):
    index,progress=snapshot['index'],snapshot['progress']
    fiscal=progress[AXIS]
    log=snapshot['raw'][EVENTS]
    added=[]
    official=set(snapshot['official'])
    when=now()
    for rec in records:
        task=rec['task_id']
        periods=tuple(rec['months'])
        need(periods==periods_for(task),'NEW_RECORD_PERIODS')
        if task in index['pairs']:
            need(index['pairs'][task]['sqlite_result_identity']==rec['sqlite_result_identity'],
                 'PREVIOUSLY_ACCEPTED_RESULT_DRIFT')
            continue
        if task==FIRST:
            need(set(periods)<=official,'BASELINE_PILOT_MISSING')
            continue
        need(not set(periods)&official,'PARTIAL_OR_DUPLICATE_PAIR_IN_OFFICIAL_BASELINE')
        index['pairs'][task]=rec
        fiscal['accepted_periods'].extend(periods)
        fiscal['accepted_keys']+=rec['structure_keys']
        official.update(periods)
        log+=(json.dumps(dict(event=EVENT,task_id=task,periods=list(periods),at=when,
                              result_identity=rec['sqlite_result_identity'],added_keys=rec['structure_keys'],
                              prespecified_numeric_cases=5832,accepted_keys=fiscal['accepted_keys'],
                              all_keys_independent_arithmetic=False,effects=False),
                         ensure_ascii=False,sort_keys=True)+'\n').encode()
        added.append(task)
    if not added:
        return [],{}
    fiscal['percent']=100*fiscal['accepted_keys']/fiscal['planned_keys']
    fiscal['scope']=f'D104 full2010-2025 axis; {len(official)} complete months structurally accepted with scoped independent samples; no efficacy or strict PIT'
    fiscal['latest_receipt']=str(ctl/INDEX)
    progress['at']=when
    index['updated_at']=when
    after={INDEX:wire(index),EVENTS:log,PROGRESS:wire(progress)}
    need(all(len(x)<=16<<20 for x in after.values()),'OFFICIAL_CONTROL_FILE_CAP')
    return added,after


def durable(path,data):
    with path.open('xb') as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())


def sync_dir(path):
    fd=os.open(path,os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


@contextmanager
def writer(work):
    work.mkdir(exist_ok=True)
    with (work/'export.lock').open('a+b') as f:
        fcntl.flock(f,fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(f,fcntl.LOCK_UN)


def recover(ctl,work,*,before_replace=lambda _:None):
    """Advance a durable three-file journal only when every target is before or after."""
    journal=work/'active.json'
    if not journal.exists():
        return None
    meta=json.loads(read(journal))
    need(meta['schema_version']==1 and meta['ctl']==str(ctl) and tuple(meta['files'])==NAMES
         and all(k in meta['before'] and k in meta['after'] for k in NAMES),'JOURNAL_SCOPE')
    staging=work/'staging'
    content={n:read(staging/n) for n in NAMES}
    current={n:sha(read(ctl/n)) for n in NAMES}
    need(all(sha(content[n])==meta['after'][n] for n in NAMES),'BROKEN_STAGED_EXPORT')
    need(all(current[n] in (meta['before'][n],meta['after'][n]) for n in NAMES),'OFFICIAL_EXPORT_RECOVERY_CONFLICT')
    for n in NAMES:
        current=sha(read(ctl/n))
        if current==meta['after'][n]:
            continue
        need(current==meta['before'][n],'OFFICIAL_TARGET_MOVED_DURING_EXPORT')
        temp=work/'replace.tmp'
        if temp.exists():
            temp.unlink()
        durable(temp,content[n])
        before_replace(n)
        need(sha(read(ctl/n))==meta['before'][n],'OFFICIAL_TARGET_MOVED_BEFORE_REPLACE')
        os.replace(temp,ctl/n)
        sync_dir(ctl)
    journal.unlink()
    sync_dir(work)
    for n in NAMES:
        (staging/n).unlink()
    staging.rmdir()
    return meta['tasks']


def commit(ctl,work,snapshot,records,*,before_replace=lambda _:None):
    added,after=changes(ctl,snapshot,records)
    if not added:
        return []
    need(not (work/'active.json').exists() and work.stat().st_dev==ctl.stat().st_dev,
         'JOURNAL_EXISTS_OR_WRONG_FILESYSTEM')
    staging=work/'staging'
    if staging.exists():
        # A crash before journal publication leaves scratch only; no CTL writes happened.
        need(all(p.name in NAMES and p.is_file() and not p.is_symlink() for p in staging.iterdir()),
             'UNRECOGNIZED_STAGING_FILES')
        for p in staging.iterdir():
            p.unlink()
    else:
        staging.mkdir()
    for n in NAMES:
        durable(staging/n,after[n])
    sync_dir(staging)
    target={n:sha(snapshot['raw'][n]) for n in NAMES}
    need(all(sha(read(ctl/n))==target[n] for n in NAMES),'OFFICIAL_EXPORT_BASELINE_MOVED')
    temp=work/'journal.tmp'
    if temp.exists():
        temp.unlink()
    durable(temp,wire(dict(schema_version=1,ctl=str(ctl),files=list(NAMES),before=target,
                           after={n:sha(after[n]) for n in NAMES},tasks=added)))
    os.replace(temp,work/'active.json')
    sync_dir(work)
    return recover(ctl,work,before_replace=before_replace)
