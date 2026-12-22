import hashlib
import json
import resource
from collections import Counter, defaultdict
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

H = Path(__file__).resolve().parent
D68 = H.parent / 'D_历史收入研发ARY共享准备_v68'
D72 = H.parent / 'D_历史ARY首三分片输入_v72'
ROLES = ('facts', 'quality', 'keys')
ORD = 'parquet_physical_ordinal'
MONEY = ('revenue', 'revenueusd', 'rnd')
CLOCK_DATE = date(2026, 1, 2)


def read(path):
    raw = path.read_bytes()
    pin = dict(path=str(path), bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())
    return raw, pin


def load(path):
    raw, pin = read(path)
    return json.loads(raw), pin


def save(path, obj):
    target = H / path
    pending = target.with_suffix('.pending')
    assert not target.exists()
    with pending.open('x') as f:
        json.dump(obj, f, ensure_ascii=False, indent=2)
        f.write('\n')
    pending.rename(target)
    return read(target)[1]


def load_tape(root, role, pin, columns):
    path = root / (role + '.parquet')
    raw, actual = read(path)
    assert all(pin[k] == actual[k] for k in actual), path
    table = pq.read_table(pa.BufferReader(raw), use_threads=False)
    assert table.column_names == columns and len(table) == pin['rows'], path
    assert table[ORD].type == pa.int64(), path
    return table


def read_part(pid, source, receipt, run, columns, quality_totals, mismatches):
    folder = run / pid
    started, start_pin = load(run / f'part_{pid}_started.json')
    assert started == dict(part_id=pid, state='READ_STARTED_ONCE')
    commit, cp = load(folder / 'part_commit.json')
    assert commit == dict(status='COMPLETE_INPUT_TAPE', part_id=pid, files=receipt['tapes'], counts=receipt['counts'])
    assert sum(commit['counts'].values()) == source['rows']
    lanes = {}
    material = {}
    for k in ROLES:
        spans = [s for g in source['roles'][k]['groups'] for s in g['spans']]
        lanes[k] = dict(rows=source['rows'], body_bytes=sum(s[1] for s in spans), exact_pages=len(spans))
        material[k] = load_tape(folder, k, commit['files'][k], columns[k])
    assert receipt['lane_reads'] == lanes
    axes = [t[ORD].to_pylist() for t in material.values()]
    lo, hi = source['ordinal']
    assert axes[0] == axes[1] == axes[2] == sorted(set(axes[0]))
    assert all(lo <= n <= hi for n in axes[0])
    f, q, k = (material[name] for name in ROLES)
    states = Counter(k['d68_selection_state'].to_pylist())
    assert states == {s:n for s,n in commit['counts'].items() if s.startswith('PRESERVED')}
    facts = f.select(['ticker','dimension','date','reportperiod','public_date','revision_state']).to_pylist()
    lexical = list(zip(*(k[f'k{i}'].to_pylist() for i in range(4)), strict=True))
    for row, (n, a, b, state, same) in enumerate(zip(axes[0], facts, lexical, k['d68_selection_state'].to_pylist(), k['source_key_context_equal'].to_pylist(), strict=True)):
        typed = tuple(v.isoformat() if isinstance(v, date) else v for name, v in a.items()
                      if name in ('ticker','dimension','date','reportperiod'))
        assert (typed == b) is same, (pid, n)
        if state == 'PRESERVED_ARY_INPUT':
            assert same and (typed[1] == 'ARY' or typed[1] in ('', None)), (pid, n)
        if (same and a['date'] is not None and a['date'] > CLOCK_DATE
                and a['public_date'] == a['date'] and a['revision_state'] == 'AR'):
            assert any(q[field][row].as_py() != 0 or q['domain__'+field][row].as_py() != 0
                       for field in ('ticker','dimension','date','reportperiod','fiscalperiod')), (pid, n)
    for name in [n for n in q.column_names if n != ORD and not n.startswith('domain__')]:
        p, d = q[name], q['domain__'+name]
        assert pa.types.is_integer(p.type) and pa.types.is_integer(d.type)
        pairs = list(zip(p.to_pylist(), d.to_pylist(), strict=True))
        assert all(type(parse) is int and parse >= 0 and type(domain) is int and domain >= 0 for parse,domain in pairs)
        quality_totals[name].update(f'{parse}:{domain}' for parse,domain in pairs)
        if name in MONEY:
            assert f[name].type == pa.decimal256(76, 18)
            for n, (parse, domain), valid in zip(axes[0],pairs,f[name].is_valid().to_pylist(),strict=True):
                if parse < 4 and domain == 0 and valid != (parse == 0):
                    mismatches.append(dict(part_id=pid,ordinal=n,field=name,parse=parse,domain=domain,value_present=valid))
    return dict(ordinal_range=source['ordinal'], retained_rows=len(axes[0]), state_counts=commit['counts'],
                native_key_states=Counter(f['native_key_state'].to_pylist()), lane_reads=lanes,
                read_started=start_pin, commit=cp, tapes=commit['files'])


def main():
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    pf, pfp = load(H / 'preflight.json')
    native, np = load(H / 'native_execution.json')
    assert len(native) == len(pf['batches']) == 11
    plan, pp = load(D68 / 'residual_footers_v1/projection_completed.json')
    assert pp['sha256'] == pf['plan_sha256']
    columns = plan['columns']
    columns['keys'] += ['d68_selection_state','source_key_context_equal']
    by = {p['part_id']:p for p in plan['source_parts']}
    old, op = load(D72 / 'delivery_manifest.json')
    old_ready, orp = load(D72 / 'DATA_READY.json')
    assert old_ready['manifest'] == op and op['sha256'] == 'abe3ee2145e99df547d9e6cda537842c252525ece5eece799e2fb754d7fd96ee'
    old_read, ordp = load(D72 / 'readback.json')
    assert old['members']['readback.json'] == ordp
    combined = {}
    old_run = D68 / 'ary_tapes_v1'
    old_pins = {x['path']:x for x in old['linked_outputs']}
    for pid in pf['excluded_D72_part_ids']:
        f = old_run / pid
        commit, cp = load(f / 'part_commit.json')
        assert old_pins[cp['path']] == cp
        assert all((pin := old_pins[p['path']])['sha256']==p['sha256']
                   and pin['bytes']==p['bytes']==Path(p['path']).stat().st_size for p in commit['files'].values())
        started = old_run / f'part_{pid}_started.json'
        _, sr = load(started)
        assert old_pins[str(started)] == sr
        combined[pid] = dict(batch='D72', ordinal_range=by[pid]['ordinal'],
                             retained_rows=sum(p for k,p in commit['counts'].items() if k.startswith('PRESERVED')),
                             state_counts=commit['counts'], read_started=sr, commit=cp, tapes=commit['files'])
    totals = Counter()
    quality_totals = defaultdict(Counter)
    mismatches = []
    reports = []
    for b, n in zip(pf['batches'],native,strict=True):
        assert b['batch']==n['batch'] and n['exit']==0 and n['tty'] is True and n['pid'] > 0
        run = D68 / b['out']
        receipt, rp = load(run / f"run_receipt_{n['pid']}.json")
        binding, bp = load(run / 'run_binding.json')
        assert binding == dict(completed_sha256=pp['sha256'],part_ids=b['part_ids'],token_sha256=b['release_sha256'])
        assert receipt['status']=='COMPLETE_ARY_TAPES_PENDING_NATIVE_REFERENCE_ADOPTION'
        assert receipt['done_prior']==[] and receipt['scope']==b['part_ids'] and receipt['pid']==n['pid']
        assert receipt['source_footer_body_reads']==receipt['formula_calls']==0
        assert set(receipt['new_parts'])==set(b['part_ids'])
        assert {p.name for p in run.glob('part_*_started.json')} == {f'part_{pid}_started.json' for pid in b['part_ids']}
        assert not list(run.glob('*/*.pending'))
        commits = [json.loads(s) for s in n['stdout'].splitlines() if s.strip()]
        assert [c['part'] for c in commits]==b['part_ids']
        assert all(c['pid']==n['pid'] and c['state']=='COMMITTED' for c in commits)
        max_sampled_rss = max([receipt['rss'],*(c['rss'] for c in commits)])
        assert max_sampled_rss <= 2**30
        body = calls = rows = reused_output_bytes = 0
        cache = {}
        for pid in b['part_ids']:
            assert pid not in combined
            r = read_part(pid,by[pid],receipt['new_parts'][pid],run,columns,quality_totals,mismatches)
            r['batch'] = b['batch']
            combined[pid] = r
            body += sum(x['body_bytes'] for x in r['lane_reads'].values())
            calls += sum(x['exact_pages'] for x in r['lane_reads'].values())
            rows += by[pid]['rows']
            reused_output_bytes += sum(s['bytes'] for s in r['tapes'].values())
            totals.update(r['state_counts'])
            for k in ROLES:
                ref = by[pid]['roles'][k]['metadata']['local']
                cache[ref['path']] = ref
        assert body == b['body_bytes'] == receipt['new_exact_columns_bytes'] == commits[-1]['new_source_body']
        assert calls == receipt['actual_source_page_reads'] and rows == b['rows_per_lane']
        led = receipt['control_ledger']
        observed = {e['path']:e for e in led if e['path'] in cache}
        assert set(observed) == set(cache) and len(observed) == sum(e['path'] in cache for e in led)
        for path, actual in observed.items():
            assert all(cache[path][field] == actual[field] for field in ('path','bytes','sha256'))
            if 'mtime_ns' in cache[path]:
                assert Path(path).stat().st_mtime_ns == cache[path]['mtime_ns']
        out_bytes = sum(p.stat().st_size for p in run.glob('**/*') if p.is_file())
        assert 0 < reused_output_bytes <= out_bytes <= 32*2**20
        reports.append(dict(batch=b['batch'],out=str(run),pid=n['pid'],session=n['session'],exit=n['exit'],
                            terminal_chunk=n['native_terminal_chunk'],receipt=rp,binding=bp,parts=len(b['part_ids']),
                            input_rows_per_lane=rows,source_body_bytes=body,source_column_read_requests=calls,
                            source_original_footer_bytes=0,cached_footer_control_bytes=sum(e['bytes'] for e in observed.values()),
                            listed_control_bytes=sum(e['bytes'] for e in led),out_bytes=out_bytes,max_sampled_rss_bytes=max_sampled_rss))
    ordered = sorted(combined, key=lambda pid:combined[pid]['ordinal_range'][0])
    assert len(ordered) == 177 and set(ordered) == set(by)
    cursor = retained = 0
    for pid in ordered:
        r = combined[pid]
        lo,hi = r['ordinal_range']
        assert lo == cursor
        cursor = hi+1
        retained += r['retained_rows']
    assert cursor == 3240442 and sum(x['source_body_bytes'] for x in reports) == 197451892
    assert sum(x['input_rows_per_lane'] for x in reports) == 3201099
    assert sum(quality_totals['revenue'].values()) == sum(n for state,n in totals.items() if state.startswith('PRESERVED'))
    status = ('D73_177_PHYSICAL_PARTS_PRODUCED_TAPE_READBACK_ISSUES' if mismatches else
              'D73_177_PHYSICAL_PARTS_PRODUCED_OWN_READBACK_PASS_WAIT_INDEPENDENT_INPUT_QA')
    ri = save('prepared_177_index.json',dict(status=status, source_plan=pp, D72_frozen_manifest=op,
        orig_physical_rows_per_lane=cursor,retained_tape_rows=retained,ordered_part_ids=ordered,parts=combined,
        full_reference_pool_or_asof_certified=False,actual_intraday_publication_certified=False,
        monetary_roles={'revenue':'native reporting currency','revenueusd':'source USD, scale 0','rnd':'native reporting currency'}))
    qa = save('readback.json',dict(status=status,batch_execution=reports,new_parts=174,preexisting_parts=3,
        total_physical_rows_per_lane=cursor,retained_all_rows=retained,new_state_counts=totals,
        new_quality_parse_domain_counts=quality_totals,new_quality_presence_conflicts=mismatches,
        new_source_body_bytes=197451892,combined_source_body_bytes=197451892+old_read['source_body'],
        new_source_column_read_requests=sum(x['source_column_read_requests'] for x in reports),
        combined_original_source_footer_bytes=0,D72_tape_bodies_reopened=0,
        new_cached_footer_control_bytes=sum(x['cached_footer_control_bytes'] for x in reports),
        new_control_bytes=sum(x['listed_control_bytes'] for x in reports),
        peak_worker_sampled_rss_bytes=max(x['max_sampled_rss_bytes'] for x in reports),
        readback_peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        formula_calls=0, label_or_effect_calls=0, current_outputs_index=ri))
    names = ['README.md','verify.py','preflight.json','native_execution.json','prepared_177_index.json','readback.json','readback_attempt1.json']
    mf=save('delivery_manifest.json',dict(status=status,members={n:read(H/n)[1] for n in names},
        linked_controls=[pp,op,orp,ordp],linked_run_metadata=[e[k] for e in reports for k in ('receipt','binding')],
        linked_tape_pins_in=ri))
    save('DATA_READY.json',dict(status=status,manifest=mf,parts=177,retained_tape_rows=retained,
        newly_produced_parts_awaiting_independent_QA=174))
    print(status, 'producer_exit_0', len(reports), 'retained', retained, 'quality_conflicts',len(mismatches), 'manifest',mf['sha256'])


if __name__ == '__main__':
    main()
