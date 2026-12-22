"""Replay unchanged frozen C66 checks against D53, then check independent clocks."""
from copy import deepcopy
from datetime import datetime, timedelta
from hashlib import sha256
from importlib import util
from importlib.machinery import SourceFileLoader
import json
import os
from pathlib import Path
import resource
import sys
from time import monotonic
import traceback

HERE = Path(__file__).resolve().parent
NUM = HERE.parent
PROJECT = NUM.parents[1]
D50 = NUM/'D_动态截面月龄36跨日期人工适配_v50'
D53 = NUM/'D_月龄缺观测时钟修复_v53'
C66 = NUM/'C_D50动态截面月龄36独立QA_v66'
PINS = {
    D50:'4fc6b6a7b1dcac42f1865dc5cb84c25e3d3a7be8c060faa12992375e5c87c15b',
    D53:'4d0006fc503bd8c8a0df84b6d9dab545f257766c21f8f36a48e88790ae23f9a9',
    C66:'16aa4e78d791fa56004db24da865a4bb98c86425def15eb5ca0cdcce82c62c15',
}
ALLOWED = {p/'delivery_manifest.json' for p in PINS}
CHECKS, OPENS, DETAILS = {}, [], {}
CONTROL_BYTES = 0


def audit(event, args):
    global CONTROL_BYTES
    if event != 'open' or not isinstance(args[0], (str, bytes, os.PathLike)):
        return
    p = Path(os.fsdecode(args[0])).resolve()
    if not p.is_relative_to(PROJECT) or p.is_relative_to(HERE):
        return
    if p.suffix=='.pyc' and not p.exists():
        return
    if p not in ALLOWED or p.suffix not in {'.py','.json','.diff'}:
        raise ValueError(f'C69_UNLISTED_CONTROL:{p}')
    size=p.stat().st_size
    if CONTROL_BYTES+size>64*2**20:
        raise ValueError('C69_CONTROL_CAP')
    CONTROL_BYTES+=size
    OPENS.append(dict(path=str(p),bytes=size))


def mark(name,condition,evidence=None):
    CHECKS[name]=dict(ok=bool(condition),evidence=evidence)


def read(path, digest, size=None):
    ALLOWED.add(path)
    b=path.read_bytes()
    if (size is not None and len(b)!=size) or sha256(b).hexdigest()!=digest:
        raise ValueError(f'C69_PIN:{path}')
    return b


def member(p,pin):
    return read(p,pin['sha256'],pin['bytes'])


def module(name,path):
    spec=util.spec_from_file_location(name,path)
    mod=util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def boot():
    sys.addaudithook(audit)
    manifests={}
    for folder,expected in PINS.items():
        manifest=json.loads(read(folder/'delivery_manifest.json',expected))
        manifests[folder]={r.get('relative_path') or str(Path(r['path']).relative_to(folder)):r
                           for r in manifest['files']}
    check_sizes=lambda folder,k:len(manifests[folder])==k and all(
        (folder/n).stat().st_size==f['bytes'] for n,f in manifests[folder].items())
    mark('frozen_D53_13_C66_13_and_D50_14_member_stats',all(check_sizes(p,n) for p,n in ((D53,13),(C66,13),(D50,14))))
    p=C66/'verify.py'
    ref_source=member(p,manifests[C66]['verify.py'])
    ref=util.module_from_spec(util.spec_from_file_location('c69_frozen_c66',p))
    exec(compile(ref_source,str(p),'exec'),vars(ref))

    pins={Path(r['path']):r for r in json.loads(member(D50/'executable_input_pins.json',
          manifests[D50]['executable_input_pins.json']))['pins']}
    ALLOWED.update(pins)
    source_buffer={p:member(p,b) for p,b in pins.items() if p.suffix=='.py'}
    for folder in (D50,D53):
        source_buffer[folder/'adapter.py']=member(folder/'adapter.py',manifests[folder]['adapter.py'])
    diff=member(D53/'adapter.diff',manifests[D53]['adapter.diff'])
    DETAILS['source_bindings']={'D50':sha256(source_buffer[D50/'adapter.py']).hexdigest(),
        'D53':sha256(source_buffer[D53/'adapter.py']).hexdigest(),'C66':sha256(ref_source).hexdigest(),
        'D53_diff':sha256(diff).hexdigest()}
    controls={p.name:json.loads(member(p,b)) for p,b in pins.items() if p.name in ('catalog.json','source_index527.json')}
    old=SourceFileLoader.get_code

    def compile_bound(loader,name):
        p=Path(loader.path).resolve()
        return compile(source_buffer[p],str(p),'exec') if p in source_buffer else old(loader,name)

    SourceFileLoader.get_code=compile_bound
    try:
        before=module('c69_d50_original',D50/'adapter.py')
        after=module('c69_d53_candidate',D53/'adapter.py')
    finally:
        SourceFileLoader.get_code=old
    catalog=controls['catalog.json']['records']
    expected_sources={r['source_id'] for r in controls['source_index527.json']['rows']
                      if r['family'] in ('DYNAMIC34','AGEFAM2')}
    ref.record('frozen_manifest_and_14_stats',check_sizes(D50,14))
    ref.record('source_set_from_independent_frozen_partition',len(after.SOURCES)==36 and
               set(after.SOURCES)==set(before.SOURCES)==expected_sources)
    ref.bootstrap=lambda:(after,catalog)
    return ref,before,after


def top_without_version(row):
    return {k:v for k,v in row.items() if k!='scope_version'}


def main():
    ref,old,new=boot()
    rows,doc=ref.verify()
    assert len(ref.CHECKS)==60
    mark('C66_all_60_original_assertions_UNCHANGED',all(x['ok'] for x in ref.CHECKS.values()),
         {'checks':len(ref.CHECKS),'failures':[k for k,v in ref.CHECKS.items() if not v['ok']]})

    req=[]
    for s in old.SOURCES:
        freq='daily' if s.startswith('FORMULAIC101:') else 'monthly'
        req.extend(dict(source_id=s,period_id=e['period_id'],security_ids=ref.OUT[:]) for e in doc[freq]['endpoints'])
    baseline,_=old.calculate(doc,req)
    before={ref.rowkey(r):top_without_version(r) for r in baseline}
    after={ref.rowkey(r):top_without_version(r) for r in rows}
    bad=[list(k) for k in before.keys()|after.keys() if before.get(k)!=after.get(k)]
    mark('all_144_baseline_rows_math_and_rank_evidence_unchanged',len(rows)==len(before)==len(after)==144 and not bad,
         {'differing_keys':bad,'normalized_fields':['scope_version']})

    late=ref.MONTHS[1]
    month=doc['monthly']['calendar'][late]['period_id']
    sid=ref.OUT[0]
    pool_key='known_at'
    role='monthly'
    sources=(ref.AGE,ref.FAM)
    wanted=[dict(source_id=s,period_id=month,security_ids=[sid]) for s in sources]
    base=deepcopy(doc)
    item=next(r for r in base['observation_census'] if r['security_id']==sid and r['month']==month)
    item.update(state='CONFIRMED_NO_OBSERVATION',age_row=None)
    grid=next(r for r in base[role]['rows'] if r['security_id']==sid and r['index']==late)
    for field in grid['fields'].values():field.update(value=None,state='SOURCE_NULL')
    decision=datetime.fromisoformat(base[role]['endpoints'][1]['signal_available_at'])
    close=datetime.fromisoformat(base[role]['calendar'][late]['close_at'])
    ready=datetime.fromisoformat(base[role]['calendar'][late]['input_ready_at'])
    target_locator=item['locator']

    def make(absence_at,qualifier=None,pool=None, state='CONFIRMED_NO_OBSERVATION'):
        data=deepcopy(base)
        record=next(x for x in data['observation_census'] if x['security_id']==sid and x['month']==month)
        record.update(known_at=absence_at.isoformat() if absence_at else None,state=state)
        data[role]['pools'][late][pool_key]=(pool or close).isoformat()
        data[role]['endpoints'][1]['eligibility_known_at']=(qualifier or close).isoformat()
        return data

    def call(adapter,p):
        result,_=adapter.calculate(p,wanted)
        return result

    def note(results):
        return {r['source_id']:dict(state=r['state'],reason=r['reason'],clock=r['latest_input_available_at'],
                locators=r['input_locators'],prefix_clock=r['dependency_evidence']['observation_count']['available_at'],
                prefix_locator=r['dependency_evidence']['observation_count']['locator']) for r in results}

    def tuple_key(rs):
        return {(r['source_id'],r['security_id'],r['period_id']) for r in rs}

    def known_case(name, data, expected):
        rs=call(new,data)
        valid=len(rs)==2 and tuple_key(rs)=={(s,sid,month) for s in sources} and all(
            r['state']=='SOURCE_NULL' and r['reason']=='NO_OBSERVED_TARGET_MONTH' and r['raw_value'] is None
            and r['latest_input_available_at']==expected.isoformat()
            and r['input_locators']==[target_locator] for r in rs)
        mark(name,valid,note(rs))
        return rs

    old_zero=call(old,make(ready))
    mark('D50_independently_reproduces_original_wrong_clock_and_empty_locator',len(old_zero)==2 and all(
        r['state']=='SOURCE_NULL' and r['latest_input_available_at']==close.isoformat() and not r['input_locators']
        for r in old_zero),note(old_zero))
    known_case('known_absence_at_current_month_ready_is_latest',make(ready),ready)
    early=close+timedelta(minutes=11)
    known_case('early_confirmed_atom_is_used_without_waiting_for_ready',make(early),early)
    later_pool=close+timedelta(minutes=42)
    known_case('reference_pool_can_be_latest_required',make(early,pool=later_pool),later_pool)
    output_qual=decision-timedelta(minutes=15)
    known_case('output_qualification_after_atom_is_latest',make(early,qualifier=output_qual),output_qual)

    # The February atom is accepted using its own late ready bound. Its stamp
    # exceeds the April nominal-ready time but is irrelevant to April absence.
    previous=late-2
    prev_period=base[role]['calendar'][previous]['period_id']
    historical_clock=ready+timedelta(minutes=40)
    history=make(early)
    history[role]['calendar'][previous]['input_ready_at']=historical_clock.isoformat()
    historical_locator=None
    for rec in history['observation_census']:
        if rec['month']!=prev_period:continue
        if rec['age_row']:
            rec['age_row']['assumed_available_at']=historical_clock.isoformat()
        if rec['security_id']==sid:
            rec['known_at']=historical_clock.isoformat()
            historical_locator=rec['locator']
    out=known_case('same_target_absence_uses_own_atom_even_with_later_history_count',history,early)
    mark('later_history_proof_remains_diagnostic_never_top_level_operand',historical_locator is not None and all(
        r['dependency_evidence']['observation_count']['available_at']==historical_clock.isoformat()
        and r['latest_input_available_at']==early.isoformat() and historical_locator not in r['input_locators']
        for r in out),note(out))

    for name, altered in (
        ('confirmed_atom_after_signal',make(decision+timedelta(minutes=6))),
        ('confirmed_atom_known_after_month_ready_but_before_signal',make(ready+timedelta(minutes=5))),
        ('confirmed_atom_unknown_clock',make(None)),
        ('unresolved_absence_even_with_valid_timestamp',make(ready,state='UNKNOWN')),
    ):
        r=call(new,altered)
        mark(name+'_stays_HELD_never_known_NULL',len(r)==2 and all(x['state']=='HELD' and x['raw_value'] is None
            and x['reason']=='HELD_UNKNOWN_MONTHLY_HISTORY' and target_locator not in x['input_locators'] for x in r),note(r))
    too_future=make(early,qualifier=decision+timedelta(minutes=40))
    try:call(new,too_future)
    except ValueError as exc:mark('output_qualification_after_signal_rejected','SCORE_OR_ELIGIBILITY_CLOCK' in str(exc),str(exc))
    else:mark('output_qualification_after_signal_rejected',False)

    DETAILS.update(inherited_checks=len(ref.CHECKS),baseline_keys=len(after),first_states=ref.DETAILS.get('states'),
                   normalizing_only='scope_version',paid_or_prior_values=0,labels=0,effects=0)
    return ref.CHECKS


def save(name, data):
    with (HERE/(os.environ.get('C69_ATTEMPT','')+name)).open('x') as p:
        json.dump(data,p,indent=2,ensure_ascii=False,allow_nan=False)


if __name__=='__main__':
    start=monotonic()
    print(json.dumps(dict(stage='START',pid=os.getpid())),flush=True)
    reused={}
    problem=None
    try:reused=main()
    except Exception:problem=traceback.format_exc()
    failures=[k for k,v in CHECKS.items() if not v['ok']]
    rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
    code=2 if problem or failures or rss>2**30 else 0
    result=dict(status='ISSUES' if code else 'PASS_LIMITED_ARTIFICIAL_D53_RECHECK',pid=os.getpid(),exit=code,
                local_checks=len(CHECKS),original_C66_checks=len(reused),failures=failures,exception=problem,
                wall_s=monotonic()-start,peak_rss_bytes=rss,control_bytes=CONTROL_BYTES,details=DETAILS)
    save('result.json',result)
    save('checks.json',CHECKS)
    save('C66_replayed_checks.json',reused)
    save('read_ledger.json',OPENS)
    print(json.dumps(result,ensure_ascii=False),flush=True)
    sys.exit(code)
