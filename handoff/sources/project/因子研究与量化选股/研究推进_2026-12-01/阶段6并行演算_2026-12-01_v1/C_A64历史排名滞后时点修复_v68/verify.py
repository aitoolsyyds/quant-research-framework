"""C68 self-test against frozen C67 artificial fixtures and independent expectations."""
from copy import deepcopy
from datetime import datetime, timezone
from fractions import Fraction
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
A64 = NUM/'A_HistoryBeta跨日期人工供给_v64'
C67 = NUM/'C_A64历史收入研发尾部Beta独立QA_v67'
A64_SHA = '95f1b2a2a6f6f7e36a5248bfc879a3a260d42483638cb6116b82ea576f7bf292'
C67_SHA = '874fe6bfec30cc86222be3156ae1b7baeae55c3a0cb9586d15c7043a5726b254'
CHECKS = {}
START_BYTES = 0
READS = []


def load(name, path):
    spec = util.spec_from_file_location(name, path)
    module = util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def bound_read(path, digest, size=None):
    raw = path.read_bytes()
    if (size is not None and len(raw) != size) or sha256(raw).hexdigest() != digest:
        raise ValueError(f'C68_INPUT_BINDING_DRIFT:{path}')
    return raw


def mark(name, condition, evidence=None):
    CHECKS[name] = dict(ok=bool(condition), evidence=evidence)


def initialize():
    global START_BYTES
    path = C67/'delivery_manifest.json'
    data = bound_read(path, C67_SHA)
    source = next(m for m in json.loads(data)['files'] if m['relative_path']=='verify.py')
    path = C67/'verify.py'
    reference_source = bound_read(path, source['sha256'], source['bytes'])
    START_BYTES = len(data)+len(reference_source)
    READS.extend([{'path':str(C67/'delivery_manifest.json'),'bytes':len(data)},
                  {'path':str(path),'bytes':len(reference_source)}])
    fixture_program = util.module_from_spec(util.spec_from_file_location('c68_frozen_c67',path))
    exec(compile(reference_source,str(path),'exec'),vars(fixture_program))
    root_manifest= A64/'delivery_manifest.json'
    candidate=HERE/'adapter.py'
    fixture_program.ALLOWED.update({root_manifest,A64/'public_input_pins.json',A64/'adapter.py',candidate})
    outcomes = {HERE/(os.environ.get('C68_ATTEMPT','')+name) for name in
                ('result.json','checks.json','C67_reused_checks.json','read_ledger.json')}

    def audit(event, args):
        if event=='open' and isinstance(args[0],(str,bytes,os.PathLike)):
            path=Path(os.fsdecode(args[0])).resolve()
            if path in outcomes and args[1]=='x':
                return
        fixture_program.audit(event,args)

    fixture_program.ALLOWED.add(HERE/'verify.py')
    sys.addaudithook(audit)
    a64={m['path']:m for m in json.loads(bound_read(root_manifest,A64_SHA))['members']}
    p = a64['public_input_pins.json']
    all_pins = json.loads(bound_read(A64/p['path'],p['sha256'],p['bytes']))
    pins = {Path(p['path']):p for p in all_pins if p['path'].endswith('.py')}
    fixture_program.ALLOWED.update(pins)
    verified = {path:bound_read(path,p['sha256'],p['bytes']) for path,p in pins.items()}
    p = a64['adapter.py']
    parent_path = A64/'adapter.py'
    verified[parent_path] = bound_read(parent_path,p['sha256'],p['bytes'])
    verified[candidate] = candidate.read_bytes()
    old_code = SourceFileLoader.get_code

    def pinned_code(loader,name):
        path = Path(loader.path).resolve()
        if path in verified:
            return compile(verified[path],str(path),'exec')
        return old_code(loader,name)

    SourceFileLoader.get_code = pinned_code
    try:
        patched = load('c68_candidate',candidate)
        frozen = load('c68_original',parent_path)
        for adapter in (patched,frozen):
            adapter.history_module()
            adapter.beta_module()
    finally:
        SourceFileLoader.get_code = old_code
    mark('prior_and_candidate_source_bound',True,
         dict(original=sha256(verified[parent_path]).hexdigest(),candidate=sha256(verified[candidate]).hexdigest(),
              dependency_python_files=len(pins),fixture_sha256=source['sha256']))
    return fixture_program, patched, frozen


def annual_revision(doc,sid,yr,filing,*,known_clock=True):
    facts = doc['annual_histories'][sid]['facts']
    new = deepcopy(next(f for f in facts if f['fiscalperiod']==f'{yr}-FY'))
    at=filing+'T17:00:00+00:00'
    root=new['locator'].removesuffix('v0')
    new.update(revision=1, locator=root+'v1', known_at=at,filing_day=filing,
               assumed_available_at=at if known_clock else None)
    new['cells']['revenueusd']['value']=str(10**500)
    facts.append(new)
    return new['locator']+':revenueusd'


def verify(fixed,base,ref):
    ref.boot = lambda:fixed
    rows = ref.run()
    mark('C67_reused_checks_all_pass_candidate',len(ref.CHECKS)==31 and all(x['ok'] for x in ref.CHECKS.values()),
         dict(checks=len(ref.CHECKS),failed=[name for name,c in ref.CHECKS.items() if not c['ok']]))
    supply,schedules=ref.fixture(fixed)
    baseline=ref.mapped(base.Prepared(supply).calculate(schedules))
    actual=ref.mapped(rows)
    mark('all_12_legal_keys_byte_values_types_metadata_and_locators_preserved',
         len(actual)==len(baseline)==12 and actual==baseline and
         all(type(r['raw_value']) is type(baseline[k]['raw_value']) and
             type(r['raw_exact_rational_diagnostic']) is type(baseline[k]['raw_exact_rational_diagnostic'])
             for k,r in actual.items()))
    sid=ref.OUTPUT[0]
    selected={**schedules[0],'output_members':[sid]}
    mean,rd,beta=fixed.MEAN,fixed.RD,fixed.BETA

    edit=deepcopy(supply)
    late_denominator=next(n for n in edit['history_nodes'] if n['period_id']=='201509')
    late_denominator['asof_at']='2016-11-10T17:00:00+00:00'
    loc=annual_revision(edit,sid,2015,'2016-11-07')
    before=base.Prepared(edit).calculate([selected],[mean])[0]
    context=fixed.Prepared(edit)
    rank_month=context.h.month('201609')
    ranks, reason, node_refs, node_clocks=context.history.ranks(rank_month)
    rank_read_lag=(rank_month-12,sid) in context.history.memo
    after=context.calculate([selected],[mean])[0]
    other_nodes_with_locator=[
        context.h.k.period(node) for node,part in context.history.rank_memo.items()
        if node!=rank_month and any(r['locator']==loc for r in part[2])
    ]
    mark('exact_prior_leak_to_precise_held_no_lag_locator_at_blocked_node',
         before['value_status']=='FINITE' and before['raw_exact_rational_diagnostic']==Fraction(53,15)
         and loc in before['input_locators'] and after['value_status']=='HELD'
         and reason==after['reason']=='HELD_LAG_SNAPSHOT_AFTER_RANK_ASOF'
         and after['raw_value'] is None and after['raw_exact_rational_diagnostic'] is None
         and not ranks and not node_refs and not rank_read_lag
         and max(node_clocks)=='2016-10-03T20:00:00+00:00'
         and (loc in after['input_locators'])==bool(other_nodes_with_locator)
         and after['value_kind']=='decimal80_text'
         and after['latest_input_available_at']==baseline[mean,ref.PERIODS[0],sid]['latest_input_available_at'],
         dict(original=str(before['raw_exact_rational_diagnostic']),new_state=after['value_status'],
              reason=after['reason'],rejected_lag_locator=loc,rejected_node_refs=node_refs,
              rejected_node_opened_lag=rank_read_lag,other_nodes_with_locator=other_nodes_with_locator,
              latest=after['latest_input_available_at']))

    ordered=deepcopy(supply)
    late=annual_revision(ordered,sid,2015,'2016-11-07')
    o=fixed.Prepared(ordered).calculate([selected],[mean])[0]
    mark('late_revision_does_not_enter_valid_earlier_lag',
         o==baseline[mean,ref.PERIODS[0],sid] and late not in o['input_locators'])

    overlap=deepcopy(supply)
    node=next(n for n in overlap['history_nodes'] if n['period_id']=='201509')
    node['asof_at']='2016-10-04T01:30:00+05:30'
    out=fixed.Prepared(overlap).calculate([selected],[mean])[0]
    mark('equal_cross_timezone_cutoff_allowed',
         out==baseline[mean,ref.PERIODS[0],sid])

    irrelevant=deepcopy(supply)
    next(n for n in irrelevant['history_nodes'] if n['period_id']=='201509')['asof_at']='2024-01-03T17:00:00+00:00'
    nonrank=fixed.Prepared(irrelevant)
    same_sources=ref.mapped(nonrank.calculate([schedules[0]],[rd,beta]))
    same_date=ref.mapped(nonrank.calculate([schedules[1]],[mean,rd,beta]))
    mark('invalid_lag_pair_only_affects_consuming_source_and_date',
         same_sources=={k:v for k,v in baseline.items() if k[0] in (rd,beta) and k[1]==ref.PERIODS[0]}
         and same_date=={k:v for k,v in baseline.items() if k[1]==ref.PERIODS[1]})

    unknown=deepcopy(supply)
    unknown_loc=annual_revision(unknown,sid,2015,'2015-09-02',known_clock=False)
    no_clock=fixed.Prepared(unknown).calculate([selected],[mean])[0]
    mark('unknown_lag_vintage_does_not_fall_back',
         no_clock['value_status']=='HELD' and no_clock['reason']=='HELD_UNKNOWN_RANK_DISTRIBUTION'
         and no_clock['raw_value'] is None and unknown_loc in no_clock['input_locators'],
         dict(reason=no_clock['reason'],expected_selected=unknown_loc,
              selected=unknown_loc in no_clock['input_locators']))

    incomplete=deepcopy(edit)
    next(n for n in incomplete['history_nodes'] if n['period_id']=='201609')['pool']['complete']=False
    current=fixed.Prepared(incomplete).calculate([selected],[mean])[0]
    mark('preexisting_pool_reason_precedes_non_consumed_lag_issue',
         current['value_status']=='HELD' and current['reason']=='HELD_INCOMPLETE_REFERENCE_POOL')


def save(name, data):
    with (HERE/(os.environ.get('C68_ATTEMPT','')+name)).open('x') as p:
        json.dump(data,p,indent=2,ensure_ascii=False,allow_nan=False)


if __name__=='__main__':
    start=monotonic()
    print(json.dumps(dict(stage='START',pid=os.getpid())),flush=True)
    problem=None
    ref=None
    try:
        ref,patch,original=initialize()
        verify(patch,original,ref)
    except Exception:
        problem=traceback.format_exc()
    failed=[n for n,c in CHECKS.items() if not c['ok']]
    rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
    reads=READS+([] if ref is None else ref.READS)
    total=START_BYTES+(0 if ref is None else ref.TOTAL)
    code=2 if failed or problem or rss>2**30 or total>64*2**20 else 0
    result=dict(status='PATCH_SELF_TEST_PASS' if not code else 'ISSUES',pid=os.getpid(),exit=code,checks=len(CHECKS),
                reused_C67_checks=len(ref.CHECKS) if ref else 0,failures=failed,exception=problem,
                wall_s=monotonic()-start,peak_rss_bytes=rss,control_bytes=total,utc=datetime.now(timezone.utc).isoformat(),
                real_payload_reads=0,old_numeric_answers=0,labels=0,effect_tests=0)
    save('result.json',result)
    save('checks.json',CHECKS)
    save('C67_reused_checks.json',ref.CHECKS if ref else {})
    save('read_ledger.json',reads)
    print(json.dumps(result,ensure_ascii=False),flush=True)
    sys.exit(code)
