"""D53 focused C66 replay and exact public 144-key comparison."""
import argparse
from collections import Counter
from copy import deepcopy
import hashlib
import importlib.util
from importlib.machinery import SourceFileLoader
import json
import os
from pathlib import Path
import resource
import sys

HERE = Path(__file__).resolve().parent
BASE = HERE.parent
PROJECT = BASE.parents[2]
OLD = BASE/'D_动态截面月龄36跨日期人工适配_v50'
C66 = BASE/'C_D50动态截面月龄36独立QA_v66'
MANIFESTS = {
    OLD/'delivery_manifest.json':'4fc6b6a7b1dcac42f1865dc5cb84c25e3d3a7be8c060faa12992375e5c87c15b',
    C66/'delivery_manifest.json':'16aa4e78d791fa56004db24da865a4bb98c86425def15eb5ca0cdcce82c62c15',
}
allowed = {*MANIFESTS, OLD/'executable_input_pins.json', OLD/'adapter.py', C66/'verify.py'}
opens = {}
total = 0

def meter(event,args):
    global total
    if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):
        return
    p = Path(os.fsdecode(args[0])).resolve()
    if (not p.is_relative_to(PROJECT) or p.is_relative_to(PROJECT/'.venv-qlib')
            or p.is_relative_to(HERE)):
        return
    if p.suffix=='.pyc' and not p.exists():
        return
    if p not in allowed or p.suffix not in {'.py','.json','.md','.txt'}:
        raise RuntimeError(f'D53_UNLISTED_PUBLIC_INPUT:{p}')
    size = p.stat().st_size
    total += size
    if total > 64<<20:
        raise RuntimeError('D53_CONTROL_READ_LIMIT')
    count,n = opens.get(str(p),(0,0))
    opens[str(p)] = count+1,n+size

def read_pin(path, pin):
    data = path.read_bytes()
    assert len(data)==pin['bytes'] and hashlib.sha256(data).hexdigest()==pin['sha256'], path
    return data

def load(path,name):
    spec = importlib.util.spec_from_file_location(name,path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module

def inputs():
    sys.addaudithook(meter)
    for path,expected in MANIFESTS.items():
        raw = path.read_bytes()
        assert hashlib.sha256(raw).hexdigest()==expected,path
        rows = json.loads(raw)['files']
        if path.parent==OLD:
            mapping = {Path(r['path']):r for r in rows}
            control = OLD/'executable_input_pins.json'
            pins = json.loads(read_pin(control,mapping[control]))['pins']
            allowed.update(Path(pin['path']).resolve() for pin in pins)
        else:
            # Resolve the independently authored public fixture code only.
            pin = next(r for r in rows if Path(r.get('path',r.get('relative_path',''))).name=='verify.py')
            read_pin(C66/'verify.py',pin)
    module = load(C66/'verify.py','d53_c66_public_fixture')
    module.O = HERE  # The reused public audit exempts this run's own output root.
    old,catalog = module.bootstrap()
    return module,old,catalog,pins

def load_candidate(pins):
    # The same pinned source-only mechanism as the C66 bootstrap. Existing
    # interpreter bytecode is outside the accepted dependency set.
    runtime = {Path(pin['path']):read_pin(Path(pin['path']),pin)
               for pin in pins if Path(pin['path']).suffix=='.py'}
    original = SourceFileLoader.get_code

    def verified_code(loader,name):
        source = Path(loader.path).resolve()
        if source in runtime:
            return compile(runtime[source],str(source),'exec')
        return original(loader,name)

    SourceFileLoader.get_code=verified_code
    try:
        return load(HERE/'adapter.py','d53_repair')
    finally:
        SourceFileLoader.get_code=original

def request(fixture,source,period):
    return dict(source_id=source,period_id=period,security_ids=[fixture.OUT[0]])

def make_absence(fixture,doc):
    packet = deepcopy(doc)
    pos = fixture.MONTHS[1]
    monthly = packet['monthly']
    period = monthly['calendar'][pos]['period_id']
    sid = fixture.OUT[0]
    atom = next(a for a in packet['observation_census'] if a['security_id']==sid and a['month']==period)
    atom.update(state='CONFIRMED_NO_OBSERVATION',age_row=None)
    fields = next(r['fields'] for r in monthly['rows'] if (r['security_id'],r['index'])==(sid,pos))
    for field in ('price_index','monthly_volume'):
        fields[field].update(value=None,state='SOURCE_NULL')
    monthly['pools'][pos]['known_at'] = monthly['calendar'][pos]['close_at']
    return packet,atom,period

def step(candidate,fixture,packet,period):
    digest = candidate.digest(packet)
    rows = {source:candidate.calculate(packet,[request(fixture,source,period)],
                expected_input_sha256=digest)[0][0] for source in (fixture.AGE,fixture.FAM)}
    assert candidate.digest(packet)==digest, 'fixture changed during calculation'
    return rows

def key(row):
    return tuple(row[field] for field in ('source_id','period_id','security_id','component_id'))

def no_version(row):
    return {k:v for k,v in row.items() if k!='scope_version'}

def main():
    ap=argparse.ArgumentParser()
    ap.add_argument('--target',choices=('before','after'),required=True)
    args=ap.parse_args()
    f,old,catalog,pins = inputs()
    if args.target=='before':
        active=old
    else:
        # C66's independent runtime open audit also applies to the new module.
        f.ALLOWED.add(HERE/'adapter.py')
        active=load_candidate(pins)
    doc=f.fixture()
    req = [dict(source_id=s,period_id=doc[freq]['calendar'][t]['period_id'],security_ids=f.OUT[:])
           for s in old.SOURCES for freq,positions in
           [('daily',f.DAYS) if s.startswith('FORMULAIC101:') else ('monthly',f.MONTHS)] for t in positions]
    expected_input = old.digest(doc)
    old_rows,_=old.calculate(doc,req,expected_input_sha256=expected_input)
    if active is old:
        new_rows=old_rows
    else:
        new_rows,_=active.calculate(doc,req,expected_input_sha256=expected_input)
    old_index={key(r):r for r in old_rows}
    index={key(r):r for r in new_rows}
    keys={(q['source_id'],q['period_id'],sid,component) for q in req for sid in q['security_ids']
        for component in catalog[q['source_id']]['components']}
    checks={
        'original_exact_36_two_periods_two_ids':len(index)==len(new_rows)==len(keys)==144 and index.keys()==keys,
        'baseline_equal_except_scope_version':old_index.keys()==index.keys() and all(
            no_version(old_index[k])==no_version(r) for k,r in index.items()),
        'ordinary_age_fam_finite_preserved':all(any(r['source_id']==s and r['state']=='FINITE'
            for r in index.values()) for s in (f.AGE,f.FAM)),
    }

    absent,atom,period=make_absence(f,doc)
    actual=step(active,f,absent,period)
    qualified=absent['monthly']['pools'][f.MONTHS[1]]['known_at']
    checks['C66_same_absence_clock_and_locator']=all(
        r['state']=='SOURCE_NULL' and r['reason']=='NO_OBSERVED_TARGET_MONTH' and r['raw_value'] is None
        and r['latest_input_available_at']==atom['known_at'] and r['input_locators']==[atom['locator']]
        for r in actual.values())
    checks['C66_pool_is_strictly_earlier_than_absence']=qualified<atom['known_at']
    evidence={k:{name:r[name] for name in ('state','reason','latest_input_available_at','input_locators',
                'signal_available_at')} for k,r in actual.items()}

    earlier, atom_early, _=make_absence(f,doc)
    endpoint_early=earlier['monthly']['endpoints'][1]
    day=endpoint_early['signal_available_at'].split('T')[0]
    endpoint_early['signal_available_at']=day+'T19:00:00+00:00'
    atom_early['known_at']=day+'T20:00:00+00:00'
    early_rows=step(active,f,earlier,period)
    checks['earlier_decision_keeps_unavailable_absence_held']=all(r['state']=='HELD'
        and r['reason']=='HELD_UNKNOWN_MONTHLY_HISTORY' and r['raw_value'] is None
        and atom_early['locator'] not in r['input_locators']
        and r['signal_available_at']<atom_early['known_at']
        for r in early_rows.values())

    unseen, atom_unseen, _=make_absence(f,doc)
    atom_unseen.update(state='UNKNOWN',known_at=None)
    unknown_rows=step(active,f,unseen,period)
    checks['unproved_absence_held_not_source_null']=all(r['state']=='HELD'
        and r['reason']=='HELD_UNKNOWN_MONTHLY_HISTORY' and r['raw_value'] is None
        and atom_unseen['locator'] not in r['input_locators'] for r in unknown_rows.values())

    # Same confirmed target; change only its own clock and the output eligibility clock.
    # A later input-ready/count clock is diagnostic and does not justify this NULL.
    earlier_atom, fast, _=make_absence(f,doc)
    fast['known_at']=day+'T17:00:00+00:00'
    out=earlier_atom['monthly']['endpoints'][1]
    out['eligibility_known_at']=day+'T16:00:00+00:00'
    earlier_rows=step(active,f,earlier_atom,period)
    checks['exact_target_atom_not_count_ready_clock']=all(r['state']=='SOURCE_NULL'
        and r['latest_input_available_at']==fast['known_at']
        and r['dependency_evidence']['observation_count']['available_at']>fast['known_at']
        and r['input_locators']==[fast['locator']] for r in earlier_rows.values())
    out['eligibility_known_at']=day+'T19:00:00+00:00'
    late_qualified=step(active,f,earlier_atom,period)
    checks['output_qualification_later_than_atom_is_retained']=all(r['state']=='SOURCE_NULL'
        and r['latest_input_available_at']==out['eligibility_known_at']
        and r['input_locators']==[fast['locator']] for r in late_qualified.values())
    checks['baseline_input_hash_unchanged']=active.digest(doc)==expected_input
    rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
    checks['rss_within_scope']=rss<=1<<30
    failures=[name for name,passed in checks.items() if not passed]
    result=dict(status='ISSUES' if failures else 'PASS_LIMITED_ARTIFICIAL',pid=os.getpid(),
        candidate=active.VERSION,counts=dict(sources=len(old.SOURCES),keys=len(index),
        states=dict(Counter(row['state'] for row in index.values())),unchanged_rows=len(index)
            if checks['baseline_equal_except_scope_version'] else None),
        checks=checks,failures=failures,evidence=dict(c66=evidence,expected_atom=atom,
           qualified_at=qualified,earlier_decision={k:r['reason'] for k,r in early_rows.items()},
           unknown_absence={k:r['reason'] for k,r in unknown_rows.items()},
           exact_atom_clocks={k:r['latest_input_available_at'] for k,r in earlier_rows.items()},
           later_eligibility_clocks={k:r['latest_input_available_at'] for k,r in late_qualified.items()}),
        control_bytes=total,peak_rss_bytes=rss,source_scope='PUBLIC_CODE_AND_SYNTHETIC_INPUT_ONLY',
        real_payload_reads=0,labels_effect_tests=0)
    name=args.target
    (HERE/f'{name}_result.json').write_text(json.dumps(result,indent=2)+'\n')
    (HERE/f'{name}_read_ledger.json').write_text(json.dumps(opens,indent=2)+'\n')
    print(json.dumps(result),flush=True)
    return 2 if failures else 0

if __name__=='__main__':
    sys.exit(main())
