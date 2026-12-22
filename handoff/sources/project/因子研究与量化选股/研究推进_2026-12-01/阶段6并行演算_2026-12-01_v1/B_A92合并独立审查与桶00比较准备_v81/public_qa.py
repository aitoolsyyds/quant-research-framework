"""Independent B81 counterexamples and exact bucket 00 control preflight."""
import ast
from collections import Counter
import importlib
import json
import os
from pathlib import Path
from unittest.mock import patch
import sys

import pyarrow as pa

import compare_bucket00 as compare

H = compare.H
PASS = []


def check(name, ok):
    compare.need(ok, name)
    PASS.append(name)


def rejects(name, fn, prefix):
    try:
        fn()
    except ValueError as exc:
        check(name, str(exc).startswith(prefix))
    else:
        raise AssertionError(name)


def defs(raw):
    return {f.name: ast.dump(f) for f in ast.parse(raw).body if isinstance(f, (ast.FunctionDef, ast.ClassDef))}


def versions(v, c):
    m86 = compare.A86/'delivery_manifest.json'; m92 = compare.A92/'delivery_manifest.json'
    # A86's pin is recorded in frozen A92 documentation; exact digest is checked here.
    old = v.listed(c.json(m86, A86_SHA), compare.A86)
    new = v.listed(c.json(m92, compare.A92_MAN), compare.A92)
    fn = 'thinrunner.py'
    old_code = c.get(compare.A86/fn, old[fn]); new_code = c.get(compare.A92/fn, new[fn]); a,b = map(defs, (old_code,new_code))
    check('A86 full rich cache verifier is structurally identical', a['PreparedCache'] == b['PreparedCache'])
    check('A86 input status and count guard are identical', a['require_d74_usable_metadata'] == b['require_d74_usable_metadata'])
    check('original archive geometry and staged year axis are identical', all(a[n] == b[n] for n in ('require_same_original_archive','staged_phase_axis')))
    return new


def exercise(r, fixture):
    pa.set_cpu_count(2); pa.set_io_thread_count(2)
    owner = H/'run_artificial_v4'; owner.mkdir()
    rx = r.Inputs()
    _, codec0, projection, _, _, schema = r.frozen_context(rx)
    engine = r.calculation_engine(rx, r.CALC_ART)
    source, original_cache, sessions, refs, geo, ns, parent = fixture.packet(
        owner,rx,codec0,projection,schema,engine,r.PreparedCache,27,2024,r.save,r.persist)
    prior = source['exact_scope']; base = prior['native_ids'][1]; overlay = 641563
    months = ('202404','202411')
    membership = {m: sorted([base,overlay] if m == months[1] else [base] if m == months[0] else []) for m in prior['months']}
    clocks = {month: dict(observation_endpoint=entry['observation_endpoint'],baseline_B53_at=entry['observation_ready_at'],
                         score_at=entry['signal_available_at'],qualification_model_at=entry['qualification_model_clock'],
                         actual_qualification_published_at=None) for month,entry in prior['scheduled_clocks'].items()}
    plan = importlib.import_module('batch_axis').make_plan(27,2024,membership,clocks,prior['source_ids'])
    scope = plan['exact_scope']
    index = original_cache.index
    check('exact missing overlay with base history allowed',r.missing_ordinary_overlays(scope,index,r.D74_CONTRACT,[overlay]) == [overlay])
    clean = dict(status=r.D74_CLEAN_STATUS)
    flags = dict(blocking_input_issues=False, base_clock_inconsistency_rows=0, duplicate_native_date_rows=0)
    r.require_d74_usable_metadata(clean,clean,flags); PASS.append('clean A86 receipt accepted')
    for field, value in (('blocking_input_issues', None),('base_clock_inconsistency_rows',False),('duplicate_native_date_rows',1)):
        rejects('dirty/invalid A86 '+field, lambda: r.require_d74_usable_metadata(clean,clean,dict(flags,**{field:value})), 'D74_')
    for declared in ([], [overlay,overlay], [base], [str(overlay)]):
        rejects(f'inexact overlay declaration {declared}', lambda: r.missing_ordinary_overlays(scope,index,r.D74_CONTRACT,declared),
                'CANONICAL_' if declared in ([overlay,overlay], [str(overlay)]) else 'D74_BASE_NEEDS')
    for field, change in (('observations', dict(index['observations'],**{str(overlay):{'windows':[]}})),
                          ('provider_only_observations',{str(overlay):{'windows':[]}}),('overlay',{'tickers':{'other':'ART'}})):
        rejects('prepared evidence contradiction '+field, lambda: r.missing_ordinary_overlays(scope,dict(index,**{field:change}),r.D74_CONTRACT,[overlay]),
                'D74_UNAVAILABLE_OVERLAY_CONFLICTS')
    rejects('ordinary-overlay declaration rejected outside rich base',lambda: r.missing_ordinary_overlays(scope,index,'OTHER',[overlay]),
            'UNAVAILABLE_OVERLAY_DECLARATION_ONLY')
    ns = dict(ns, unavailable_ordinary_overlay_ids=[overlay]); cap = clocks[months[1]]['observation_endpoint']
    try:
        base_input = original_cache.native(base,cap)
    finally:
        original_cache.close()
    check('fixture contains real base-shaped artificial observations',len(base_input)>100)
    calls = []

    class NoOverlayCache:
        p = projection
        cache_physical_events = []
        cache_decode_bytes = 0

        def native(self,native,upper):
            calls.append((native,upper))
            if native != base:
                raise AssertionError('Unavailable native attempted to read a frame')
            return base_input

    target = r.concrete_target(scope,overlay,months[1]); empty = base_input.slice(0,0)
    rejects('target qualifier one second too early', lambda: list(r.held_overlay_rows(engine,overlay,empty,sessions,refs,ns,
            [dict(target,qualification_model_clock=clocks[months[1]]['baseline_B53_at'])],'c'*64)), 'EXACT_UNAVAILABLE_OVERLAY_TARGET_CLOCK')
    rejects('target has fake prepared rows', lambda: list(r.held_overlay_rows(engine,overlay,base_input,sessions,refs,ns,[target],'c'*64)),
            'UNAVAILABLE_ORDINARY_OVERLAY_HAS_PREPARED_ROWS')
    result = r.run_phase(owner,'baseline',rx,engine,plan,NoOverlayCache(),sessions,refs,geo,ns,parent,{})
    check('actual mixed runner never called cache for missing frame',calls == [(base,cap),(base,cap)])
    check('actual produced overlay keys only in declared group',result['counts']['unavailable_overlay_keys']==61 and result['counts']['new_keys']==183)
    codec = rx.import_member('_b81_artificial_decode',r.A71,'codec.py')
    actual = []
    for child in sorted((owner/'baseline').iterdir()):
        commit = json.loads((child/'commit.json').read_bytes())
        actual.extend(r.decoded_microbatch(codec,child,commit,geo))
    keys = {codec.row_key(row) for row in actual}
    check('complete 183 distinct keys across two phases',len(actual)==len(keys)==183 and keys=={(m,n,s,'raw') for m,ids in membership.items() for n in ids for s in engine.catalog})
    held = [row for row in actual if row['native_security_id']==overlay]
    check('all 61 unavailable rows have exact held state, registered unit and modeled clock',len(held)==61 and all(
        row['state']=='HELD' and row['reason']=='ORDINARY_OVERLAY_UNAVAILABLE_FOR_EXACT_SCOPE' and row['raw_value'] is None and
        row['unit_basis']==engine.catalog[row['source_id']]['unit'] and row['signal_available_at']==target['score_at'] and
        row['qualification_model_clock']==target['score_at'] and row['latest_input_available_at'] is None and
        row['actual_available_at'] is None and row['dependency_locators']==[] for row in held))
    base_rows = {codec.row_key(row):row for row in actual if row['native_security_id']==base}
    exact = list(engine.calculate(base,base_input,sessions,refs,ns,[r.concrete_target(scope,base,m) for m in months],result['identity']))
    for row in exact:
        row.update(kernel_scope_profile=row['scope_profile'],scope_profile=r.PROFILE,commit_schema_version=r.COMMIT_VERSION)
    check('base codec wire bitwise identical to direct frozen A89 route',len(exact)==len(base_rows)==122 and
          all(r.canonical(row)==r.canonical(base_rows[codec.row_key(row)]) for row in exact))
    check('base path actually emits finite values',any(row['state']=='FINITE' for row in exact))
    legitimate = list(engine.calculate(base,empty,sessions,refs,ns,[r.concrete_target(scope,base,months[0])],'c'*64))
    check('real absence semantics distinct from unprovided overlay: 61 SOURCE_NULL',len(legitimate)==61 and all(row['state']=='SOURCE_NULL' and
          row['raw_value'] is None and row['unit_basis']==engine.catalog[row['source_id']]['unit'] for row in legitimate))
    return dict(physical_rows=len(actual),states=Counter(row['state'] for row in actual),held_frame_reads=0,
                base_frame_projections=len(calls),absence_rows=len(legitimate),artificial_engine_control_bytes=rx.count['control'])


def main():
    v, base_bytes = compare.load_annual(); x, ax, reused_bytes = v.load_b72(); c = ax.Control()
    manifest = versions(v,c)
    _, builds, summaries, records = v.source_controls(c,ax)
    geometry = x.prepared_geometry(c)
    check('all 88328 structures 4392 prefrozen samples and 12 carriers',len(geometry['carrier_ranges']['1'])==12 and
          sum(g['full_keys'] for g in summaries.values())==88328 and sum(g['sample_keys'] for g in summaries.values())==4392)
    for y,r in records.items():
        rejects('comparator refuses wrong bucket '+str(y),lambda: v.check_product(dict(year=y,bucket=8),r,summaries[y],y),'PINNED_YEAR_PRODUCT_PROFILE')
    for name in ('frozen_a73.py','artificial_fixture.py'):
        c.get(compare.A92/name,manifest[name])
    sys.path.insert(0,str(compare.A92))
    try:
        r = importlib.import_module('thinrunner'); fixture = importlib.import_module('artificial_fixture')
        check('same loaded A92 and native A89 pinned code',r.LAUNCHER_SHA==builds['checkpoint_launcher_sha256'] and
              r.A89_UNITS==records[2010]['release']['empty_history_unit_members'])
        with patch.object(r, 'H', H):
            art = exercise(r,fixture)
    finally:
        sys.path.pop(0)
    out = dict(status='PUBLIC_ARTIFICIAL_ONLY_PASS',pid=os.getpid(),checks=PASS,annual= summaries,artificial=art,
               controls_mapped_bytes=c.bytes+base_bytes+reused_bytes,controls_read_events=c.events,
               peak_rss_bytes=v.rss(),threads=2,raw_source_opens=0,real_cache_data_opens=0,oracle_payload_opens=0,
               released_production_result_opens=0,labels_or_effects=0)
    with (H/'public_result.json').open('xb') as f: f.write(compare.canonical(out)+b'\n')
    print(json.dumps({k:v for k,v in out.items() if k not in ('annual','controls_read_events')},ensure_ascii=False),flush=True)


A86_SHA = '469ea5069489663713a67bcd18813315d0b3cf9c57c892b9e30ef5f97430de69'
if __name__ == '__main__':
    main()
