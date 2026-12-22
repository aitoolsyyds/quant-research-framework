"""Read only financial keys/quality and reconstruct gate evidence, never factor amounts."""
import csv
import gzip
import hashlib
import io
import json
import resource
import sys
from collections import Counter, defaultdict
from datetime import date
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
VALIDATION = HERE.parent
REFERENCE = VALIDATION / 'history2_reference_v1'
SHARED = VALIDATION.parent / 'history2_shared_201001_v1/shared'
ACTUAL = REFERENCE / 'serialization_repair_v3/actual_201001_retry'
sys.path.insert(0, str(REFERENCE))
from oracle import BOUND, FIELDS, Panel, clock, month, qualified_notices, visible
from run import select_sessions

ORD = 'parquet_physical_ordinal'
FACT_KEYS = (ORD, 'dimension', 'reportperiod', 'fiscalperiod', 'native_security_id',
             'source_row_group', 'source_row_offset')
QUALITY = (ORD, *(col for field in FIELDS for col in (field, 'domain__'+field)))
LEX = (ORD, 'k1', 'k3', 'source_key_context_equal')
PRESENT = object()
CLOCK = 'assumed_available_at'
CURRENT = 'HISTORY:201001'


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def dump(path, data):
    with path.open('x', encoding='utf-8') as f:
        json.dump(data, f, indent=2, ensure_ascii=False, sort_keys=True)
        f.write('\n')


class Reader:
    def __init__(self):
        self.ledger = []
        self.opened = set()

    def begin(self, pin):
        p = Path(pin['path'])
        require(p.resolve() == p and p not in self.opened, f'PATH_OR_DUPLICATE:{p}')
        require(p.stat().st_size == pin['bytes'], f'SIZE:{p}')
        self.opened.add(p)
        return p

    def full(self, pin, role):
        p = self.begin(pin)
        data = p.read_bytes()
        require(len(data) == pin['bytes'] and hashlib.sha256(data).hexdigest() == pin['sha256'], str(p))
        self.ledger.append(dict(path=str(p), role=role, physical_bytes=len(data), full_sha_verified=True))
        return data

    def metadata(self, path, sha=None):
        data = path.read_bytes()
        dig = hashlib.sha256(data).hexdigest()
        require(sha is None or dig == sha, f'CONTROL_SHA:{path}')
        self.ledger.append(dict(path=str(path), role='control', physical_bytes=len(data), sha256=dig))
        return json.loads(data)

    def projected(self, pin, role, columns):
        p = self.begin(pin)
        with p.open('rb', buffering=0) as f:
            def block(start, length):
                f.seek(start)
                b = f.read(length)
                require(len(b) == length, f'SHORT_RANGE:{p}')
                return b

            # A sparse in-memory view prevents the Parquet library's tail prefetch
            # from touching any unselected data page on disk.
            size = pin['bytes']
            tail = block(size - 8, 8)
            footer_start = size - 8 - int.from_bytes(tail[:4], 'little')
            require(tail[4:] == b'PAR1' and 4 <= footer_start < size - 8, f'FOOTER:{p}')
            footer = block(footer_start, size - 8 - footer_start)
            header = block(0, 4)
            require(header == b'PAR1', f'HEADER:{p}')
            image = bytearray(size)
            image[:4] = header
            image[footer_start:] = footer + tail
            meta = pq.read_metadata(pa.BufferReader(image))
            require(set(columns) <= set(meta.schema.names), f'PROJECTION:{p}')
            ranges = []
            excluded = []
            for group in range(meta.num_row_groups):
                for i in range(meta.num_columns):
                    col = meta.row_group(group).column(i)
                    start = col.dictionary_page_offset if col.has_dictionary_page else col.data_page_offset
                    stop = start + col.total_compressed_size
                    require(4 <= start < stop <= footer_start and not col.file_path, f'CHUNK:{p}')
                    (ranges if col.path_in_schema in columns else excluded).append((start, stop))
            require(all(end <= a or b <= start for start, end in ranges for a, b in excluded),
                    f'UNSELECTED_CHUNK_OVERLAP:{p}')
            for start, stop in ranges:
                image[start:stop] = block(start, stop - start)
        table = pq.ParquetFile(pa.BufferReader(image), pre_buffer=False).read(columns=columns, use_threads=False)
        self.ledger.append(dict(path=str(p), role=role, columns=columns, full_sha_verified=False,
                                expected_full_sha=pin['sha256'], compressed_ranges=ranges,
                                physical_bytes=4 + size - footer_start + sum(b-a for a,b in ranges)))
        return table.to_pylist()


class EvidencePanel(Panel):
    """Reuse the frozen version/notice selector with presence tokens, never arithmetic."""

    def select(self, key, sid, rp, field):
        selected = super().select(key, sid, rp, field)
        return selected


def field_state(value, field):
    state = value['fields_before_vintage_selection'][field]
    require(state in {'VALID', 'SOURCE_MISSING', 'REJECTED_QUALITY', 'HELD_UNKNOWN'}, state)
    return {
        'VALID': (PRESENT, state, 'DECIMAL256_SOURCE_VALUE'),
        'SOURCE_MISSING': (None, state, 'EXPLICIT_SOURCE_NULL'),
        'REJECTED_QUALITY': (None, state, 'FIELD_PARSE_OR_DOMAIN_REJECTION'),
        'HELD_UNKNOWN': (None, state, 'UNPROVED_RAW_OR_QUALITY_CONTRADICTION'),
    }[state]


def insert(panel, pid, side, typed, qual, lex):
    axis = [x[ORD] for x in typed]
    require(axis == [x[ORD] for x in qual] == [x[ORD] for x in lex] ==
            [x['ordinal'] for x in side['physical_evidence']] == sorted(set(axis)), 'CROSS_LANE_ORDINAL')
    records = {a[ORD]: (a,b,c,e) for a,b,c,e in zip(typed,qual,lex,side['physical_evidence'],strict=True)}
    cross = 0
    for row in side['candidates']:
        sid, rp, ordinal = row['native'], row['report'], row['ordinal']
        fact, quality, keys, evidence = records[ordinal]
        decoded = f"SHARADAR:{fact['native_security_id']}" if fact['native_security_id'] else None
        require(decoded == row['decoded_native'] == evidence['decoded_native'] and decoded in (None,sid),
                'EXACT_NATIVE_BINDING')
        fields = {}
        if row['binding'] == BOUND:
            require(fact['dimension'] == 'ARY' and str(fact['reportperiod']) == rp and
                    decoded == sid and keys['source_key_context_equal'] and evidence['source_key_context_equal'],
                    'BOUND_REPORT_IDENTITY')
            fields = {f: field_state(row, f) for f in FIELDS}
            for field, (_, state, _) in fields.items():
                parse, domain = quality[field], quality['domain__'+field]
                if state == 'VALID':
                    require(parse == 0 and domain == 0, 'VALID_QUALITY_PROOF')
                elif state == 'SOURCE_MISSING':
                    require(parse in (1,2,3) and domain == 0, 'MISSING_QUALITY_PROOF')
                elif state == 'REJECTED_QUALITY':
                    require(bool(domain or parse >= 4), 'REJECTION_QUALITY_PROOF')
        r = dict(part=pid, ordinal=ordinal, fiscal=fact['fiscalperiod'], bind=row['binding'],
                 currency=row['currency'], filing=date.fromisoformat(row['filing']) if row['filing'] else None,
                 at=clock(row['model_available_at']), fields=fields, quality=quality)
        panel.data[sid][rp].append(r)
    for row in side['diagnostic_only_or_unscoped']:
        sid, ordinal = row['candidate_native'], row['ordinal']
        if row['decoded_native'] not in (None, sid):
            panel.excluded_diagnostic[sid].append(dict(part=pid, **row))
            cross += 1
            continue
        fact, _, keys, _ = records[ordinal]
        periods = set()
        if fact['dimension'] == 'ARY' and type(fact['reportperiod']) is date:
            periods.add(str(fact['reportperiod']))
        if not keys['source_key_context_equal'] and keys['k1'] == 'ARY':
            try:
                periods.add(date.fromisoformat(keys['k3']).isoformat())
            except (TypeError, ValueError):
                pass
        x = dict(part=pid, ordinal=ordinal, fiscal=None, bind=row['binding'],
                 filing=date.fromisoformat(row['filing']) if row['filing'] else None,
                 at=clock(row['model_available_at']))
        if periods:
            for rp in periods:
                panel.unknown[sid][rp].append(x)
        else:
            panel.unscoped[sid].append(x)
    return len(axis), cross


def structure(row):
    """Frozen structure rule, evaluated on metadata and field status only."""
    if not row['fiscalperiod'].endswith('-FY'):
        return 'HELD_INVALID_FISCAL_LABEL'
    for c in row['cells'].values():
        if c[CLOCK] is None:
            return 'HELD_SOURCE_TIMING_UNRESOLVED'
        s = c['status']
        if s not in ('valid_native_fact','missing_source','dependent_nonreliance_scope_review') and not s.startswith(
            ('rejected_field_quality_', 'rejected_field_domain_')):
            return 'HELD_INPUT_CONTEXT_' + s
    return 'VALID_CARRIER'


def leaves(row):
    result = {}
    for k,v in row['cells'].items():
        if v['state'] == 'VALID':
            sign = 'UNREAD_VALID_AMOUNT_SIGN'
        else:
            sign = 'NO_VALID_AMOUNT'
        result[k] = {**{a:b for a,b in v.items() if a != 'value'}, 'sign':sign}
    return result


def anchor_rows(panel, key, sid):
    cut = panel.cuts[key]
    for lane, groups in (('candidate',panel.data.get(sid,{})), ('unresolved',panel.unknown.get(sid,{})),
                         ('unscoped',{None:panel.unscoped.get(sid,())})):
        for rp, rows in groups.items():
            for r in rows:
                yield dict(lane=lane, reportperiod=rp, part=r['part'], ordinal=r['ordinal'],
                           binding=r['bind'], filing=r['filing'].isoformat() if r['filing'] else None,
                           model_clock=r['at'].isoformat() if r['at'] else None, possibly_visible=visible(r,cut),
                           fields={f:x[1] for f,x in r.get('fields',{}).items()})


def support(panel, key, sid, cutoff_role):
    periods, error = panel.supports(key, sid)
    if cutoff_role == 'carry':
        chosen = [rp for rp in periods if 6<=month(key)-month(rp)<=17]
        return periods, chosen[-1:], error or (None if chosen else 'HELD_UNPROVED_ARY_HISTORY')
    chosen = [rp for rp in periods if month(rp)+6 == month(key)]
    return periods, chosen, error


def rank_leg(panel, node, sid):
    periods, chosen, err = support(panel,node,sid,'carry')
    out = dict(node=node, cutoff=panel.cuts[node].isoformat(), reportperiod=chosen[0] if chosen else None,
               visible_other_reportperiods=len(periods), absence_proof=None)
    if err:
        return dict(out, blocker=err, candidate_locator_evidence=list(anchor_rows(panel,node,sid)))
    row = panel.row(node,sid,chosen[0],('revenueusd',))
    cell = row['cells']['revenueusd']
    status = structure(row)
    return dict(out, blocker=status if status!='VALID_CARRIER' else (
        'HELD_INPUT_'+cell['status']+':revenueusd' if cell['state'] not in ('VALID','SOURCE_MISSING') else None),
        leaf_evidence=leaves(row))


def rd_current(panel, key, sid):
    periods, chosen, error = support(panel,key,sid,'cohort')
    r = dict(native=sid, reportperiods=chosen, visible_annual_period_count=len(periods))
    if error or not periods:
        return dict(r, reference_state='HELD', strict_gate='HELD_UNKNOWN_RD_COHORT',
                    reason=error or 'HELD_UNPROVED_ARY_HISTORY', absence_proof=None,
                    candidate_locator_evidence=list(anchor_rows(panel,key,sid)))
    if len(chosen)>1:
        return dict(r, reference_state='HELD', strict_gate='HELD_AMBIGUOUS_RD_COHORT',
                    reason='MULTIPLE_VISIBLE_ANNUAL_ROWS_FOR_COHORT',
                    candidate_locator_evidence=[x for x in anchor_rows(panel,key,sid) if x['reportperiod'] in chosen])
    if not chosen:
        return dict(r, reference_state='EXCLUDED_NO_MATCHING_SHARED_COHORT_REPORT',
                    strict_gate=None, absence_proof=None)
    row = panel.row(key,sid,chosen[0])
    intensity = {f:row['cells'][f] for f in ('revenue','rnd')}
    full = structure(row)
    local = structure(dict(row,cells=intensity))
    intensity_held = local != 'VALID_CARRIER' or any(c['state'] not in ('VALID','SOURCE_MISSING') for c in intensity.values())
    null = any(c['state']=='SOURCE_MISSING' for c in intensity.values())
    strict_gate = ('HELD_UNKNOWN_RD_COHORT' if full!='VALID_CARRIER' else
                   'HELD_UNKNOWN_RD_QUANTILE_POOL' if intensity_held else None)
    state = ('HELD' if intensity_held else 'PROVED_SOURCE_FIELD_MISSING' if null else 'VALID_BOTH_AMOUNTS_SIGN_UNREAD')
    usd_only = full!='VALID_CARRIER' and not intensity_held
    return dict(r, reference_state=state, strict_gate=strict_gate, exact_structure=full,
                intensity_structure=local, apparent_usd_only_structure_gate=usd_only,
                usd_sales_growth_state=row['cells']['revenueusd']['state'],
                evidence_scope='C strict metadata replay; D87 entity/native pair and final notices are not newly validated',
                leaves=leaves(row))


def summarize_rank(panel, name, lag, census, out):
    pairs = Counter()
    blockers = Counter()
    for sid in panel.members[name]:
        current, previous = [rank_leg(panel, k, sid) for k in (name,lag)]
        legs = (current,previous)
        if any(leg['blocker'] for leg in legs):
            signature = tuple(leg['blocker'] or 'UNBLOCKED' for leg in legs)
            blockers[signature] += 1
            state = 'HELD'
        elif any(leg['leaf_evidence']['revenueusd']['state']=='SOURCE_MISSING' for leg in legs):
            state = 'SOURCE_NULL_PROVED_FIELD_MISSING'
        else:
            state = 'TWO_VALID_AMOUNTS_SIGNS_UNREAD'
        pairs[state] += 1
        if state != 'TWO_VALID_AMOUNTS_SIGNS_UNREAD':
            out.write(json.dumps(dict(rank_node=name,native=sid,state=state,current=current,lag=previous),
                                 separators=(',',':'))+'\n')
    old = census[name+' rank']['financial_states']
    remainder = old.get('SOURCE_NULL',0)-pairs['SOURCE_NULL_PROVED_FIELD_MISSING']
    require(pairs['HELD']==old.get('HELD',0) and remainder>=0 and
            remainder+old.get('USABLE',0)==pairs['TWO_VALID_AMOUNTS_SIGNS_UNREAD'], 'SAVED_RANK_CENSUS_RECONCILIATION')
    return dict(states=dict(pairs), blocker_pairs=[dict(current=k[0],lag=k[1],count=v)
                                                   for k,v in sorted(blockers.items())],
                nonpositive_amount_cases_inferred_from_saved_census_only=remainder)


def summarize_rd(panel, name, census, target_ids, out):
    tally, gates, detail = Counter(), Counter(), Counter()
    first = None
    for sid in panel.members[name]:
        r = rd_current(panel,name,sid)
        state, gate = r['reference_state'],r['strict_gate']
        tally[state] += 1
        if gate:
            first = first or gate
            gates[gate] += 1
            detail[r.get('reason') or r.get('exact_structure') or state] += 1
        if r.get('apparent_usd_only_structure_gate'):
            detail['APPARENT_USD_ONLY_STRUCTURE_GATE'] += 1
        if gate or state=='PROVED_SOURCE_FIELD_MISSING' or sid in target_ids:
            out.write(json.dumps(dict(cohort=name,**r),separators=(',',':'))+'\n')
    old = census[name+' rd']
    old_state = old['financial_states']
    remainder = old_state.get('SOURCE_NULL',0)-tally['PROVED_SOURCE_FIELD_MISSING']
    require(old['strict_error']==first and old_state.get('EXCLUDED',0)==tally['EXCLUDED_NO_MATCHING_SHARED_COHORT_REPORT']
            and old_state.get('HELD',0)==tally['HELD'] and remainder>=0 and
            remainder+old_state.get('USABLE',0)==tally['VALID_BOTH_AMOUNTS_SIGN_UNREAD'], 'SAVED_RD_CENSUS_RECONCILIATION')
    return dict(states=dict(tally), strict_node_first_gate=first, strict_all_member_gates=dict(gates),
                all_gate_detail=dict(detail),
                nonpositive_amount_cases_inferred_from_saved_census_only=remainder)


def main(out):
    reader = Reader()
    out.mkdir()
    try:
        run(reader,out)
    finally:
        dump(out/'read_ledger.json',reader.ledger)


def run(rd,out):
    pins = rd.metadata(REFERENCE/'PRESPECIFIED_READY.json',
                       '37142d543148ec91f34f563592ede2a6281b8a0b20442e08805ddaf5ecbaf85c')['pins']
    owned = rd.metadata(ACTUAL/'EXPECTED_READY.json',
                        '178e8b6ac520bcba43c7ba167b67dfb5b2bf2162152794e2fe45d93e048f3d30')
    a = json.loads(rd.full(pins['first'],'frozen_scope'))
    index = json.loads(rd.full(pins['node_index'],'node_index'))
    manifest = json.loads(rd.full(pins['manifest'],'manifest'))['members']
    parts = json.loads(rd.full(pins['part_index'],'part_index'))['parts']
    census = json.loads(rd.full(owned['full_reference_census'],'saved_census'))
    strict = json.loads(rd.full(owned['strict_rows'],'saved_strict_rows'))
    with np.load(io.BytesIO(rd.full(manifest['nodes.npz'],'roster')),allow_pickle=False) as z:
        axis = {k:z[k] for k in ('native','state')}
    evidence = json.loads(gzip.decompress(rd.full(manifest['reference_evidence.json.gz'],'absence_and_notices')))
    require(evidence['no_certified_absence']=={}, 'SOURCE_ABSENCE_MUST_BE_EXPLICIT')
    sessions = select_sessions(rd.full(manifest['session_calendar.csv.gz'],'model_calendar'))
    panel = EvidencePanel(index,axis,qualified_notices(evidence['notices'],*sessions),None)
    panel.excluded_diagnostic = defaultdict(list)
    physical = cross = 0
    for pid, part in sorted(parts.items()):
        files = part['files']
        for pin in files.values():
            p = Path(pin['path'])
            require(p.is_relative_to(SHARED) and pin==manifest[str(p.relative_to(SHARED))], 'EXACT_MEMBER')
        side = json.loads(gzip.decompress(rd.full(files['binding'],'binding')))
        n, c = insert(panel,pid,side,
                      rd.projected(files['facts'],'typed_keys_only',FACT_KEYS),
                      rd.projected(files['quality'],'quality_only',QUALITY),
                      rd.projected(files['keys'],'lexical_keys_only',LEX))
        require(n==part['number'], 'PART_ROW_COUNT')
        physical += n
        cross += c
    require(physical==180986 and len(index['output_ids'])*len(index['sources'])==5190, 'FROZEN_SCOPE')
    samples = defaultdict(set)
    two=[]
    held_targets=[]
    for r in strict:
        if r.get('cohort'):
            samples[r['cohort']].add(r['security_id'])
            held_targets.append(dict(native=r['security_id'], cohort=r['cohort'], reportperiod=r['reportperiod'],
                                     reason=r['reason']))
        elif r['source_id'].endswith(':RDAbility'):
            sid=r['security_id']
            leaf = rank_leg(panel,CURRENT,sid)
            require(leaf['blocker']==r['reason']=='HELD_UNPROVED_ARY_HISTORY','EXACT_TARGET_CAUSE')
            two.append(dict(native=sid,**leaf, cross_native_diagnostics=panel.excluded_diagnostic[sid]))
    require(len(two)==2 and len(held_targets)==22,'FROZEN_TARGET_COUNTS')
    ranks, rds = {}, {}
    with gzip.open(out/'rank_members.jsonl.gz','xt',encoding='utf-8',compresslevel=3) as f:
        for edge in a['ranks']:
            ranks[edge['rank']] = summarize_rank(panel,edge['rank'],edge['lag'],census,f)
    with gzip.open(out/'rd_members.jsonl.gz','xt',encoding='utf-8',compresslevel=3) as f:
        for key in a['candidate_rd_cohorts']:
            rds[key] = summarize_rd(panel,key,census,samples[key],f)
    for t in held_targets:
        t['target_carrier_fields'] = leaves(panel.row(CURRENT,t['native'],t['reportperiod']))
        t['cohort_own_current'] = rd_current(panel,t['cohort'],t['native'])
    require(sum(n['states']['HELD'] for n in ranks.values())==2630, 'EXACT_HELD_RANK_LOCATIONS')
    report=dict(
        status='METADATA_CAUSE_RECONCILED', output_scope=5190, full_history_output_months=192,
        strict_held_sample=48, rank_nodes=ranks, rd_nodes=rds, two_target_carrier_cases=two,
        rd_held_targets=held_targets, certified_absence_entries=0, typed_financial_amount_columns_read=0,
        raw_and_original_preparation_members_opened=0, arithmetic_calls=0, physical_rows=physical,
        cross_native_diagnostics_not_bound=cross,
        read_events=len(rd.ledger), bytes_read=sum(r['physical_bytes'] for r in rd.ledger),
        peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024),
        pid=__import__('os').getpid(),
    )
    dump(out/'result.json',report)
    print(json.dumps({k:report[k] for k in ('status','read_events','bytes_read','peak_rss_bytes','pid')}),flush=True)


if __name__ == '__main__':
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    main(HERE/sys.argv[1])
