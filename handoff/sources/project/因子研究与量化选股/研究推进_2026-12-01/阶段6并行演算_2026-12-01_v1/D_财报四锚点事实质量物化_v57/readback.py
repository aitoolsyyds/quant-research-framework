"""Independent local readback of the D57 committed candidates. No source pages."""
from bisect import bisect_left
from collections import Counter
import csv
from datetime import date, datetime, timedelta
import gzip
import hashlib
import io
import json
import os
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

H=Path(__file__).resolve().parent
R=H/'run_v1'
D56=H.parent/'D_财报事实质量页脚补齐_v56'
D52=H.parent/'D_财报四锚点供给读集_v52'
ORD='parquet_physical_ordinal'

def read_pin(path,pin):
    b=path.read_bytes()
    assert (len(b),hashlib.sha256(b).hexdigest())==(pin['bytes'],pin['sha256']),path
    return b

def main():
    result=json.loads((R/'result.json').read_bytes())
    ex=json.loads((R/'execution.json').read_bytes())
    assert result['status']==ex['status']=='COMPLETE_722_CANDIDATE_FACT_QUALITY_MATERIALIZATION_ONLY'
    finals={}
    for pin in result['output']:
        finals[pin['file']]=read_pin(R/pin['file'],pin)
    facts=pq.read_table(pa.BufferReader(finals['candidate_facts.parquet']))
    quality=pq.read_table(pa.BufferReader(finals['candidate_field_quality.parquet']))
    clocks=pq.read_table(pa.BufferReader(finals['candidate_clock.parquet']))
    both={k:[] for k in ('facts','quality')}
    for path in sorted((R/'committed').glob('*.json')):
        note=json.loads(path.read_bytes())
        for k in both:
            pin=note[k]
            table=pa.ipc.open_file(pa.BufferReader(read_pin(path.parent/pin['file'],pin))).read_all()
            assert table[ORD].to_pylist()==note['ordinals']
            both[k].append(table)
    assert len(both['facts'])==len(both['quality'])==175
    assert pa.concat_tables(both['facts']).sort_by(ORD).equals(facts)
    assert pa.concat_tables(both['quality']).sort_by(ORD).equals(quality)
    ids=facts[ORD].to_pylist()
    assert ids==quality[ORD].to_pylist()==clocks[ORD].to_pylist() and len(set(ids))==722
    assert clocks['actual_published_at'].null_count==clocks['actual_available_at'].null_count==722
    records=[json.loads(l) for l in finals['identity_clock_notice.ndjson'].splitlines()]
    assert [r[ORD] for r in records]==ids and all(r['source_key_context_equal'] for r in records)
    physical_natives=facts['native_security_id'].to_pylist()
    for r,actual,t in zip(records,physical_natives,clocks['research_assumed_available_at'].to_pylist(),strict=True):
        assert r['decoded_native_id']==f'SHARADAR:{actual}' and r['research_assumed_available_at']==t.isoformat()
        assert r['actual_published_at'] is None and r['actual_available_at'] is None
    plan_manifest=json.loads((D56/'delivery_manifest.json').read_bytes())
    mp=next(x for x in plan_manifest['files'] if x['path'].endswith('/complete_numeric_readset.json'))
    spec=json.loads(read_pin(Path(mp['path']),mp))
    ledger=json.loads(gzip.decompress(read_pin(R/'exact_source_ledger.json.gz',ex['read_ledger'])))
    exact=Counter((f['source_pin']['path'],f['kind'],g['row_group'],s,len_)
                  for f in spec['files'] for g in f['groups'] for s,len_,_ in g['spans_by_column'])
    observed=Counter(tuple(r) for r in ledger['pages'])
    assert exact==observed and len(exact)==42713 and set(observed.values())=={1}
    expected_foot=Counter((f['source_pin']['path'],f['footer_reference']['offset_to_footer'],f['footer_reference']['footer_body_bytes']+8)
        for f in spec['files'] if 'member' not in f['footer_reference'])
    assert expected_foot==Counter(tuple(x[:3]) for x in ledger['footer_reads'])
    assert sum(v[4] for v in ledger['pages'])==731211952 and sum(v[2] for v in ledger['footer_reads'])==4123266
    assert Counter((f['source_pin']['path'],f['kind'],g['row_group'],g['rows'],len(g['selected_ordinals']))
        for f in spec['files'] for g in f['groups'])==Counter(map(tuple,ledger['decoded_groups']))

    calpin=spec['scoped_reference_inputs']['XNAS_alias_schedule_1971_2026.csv.gz']
    cal=gzip.decompress(read_pin(Path(calpin['path']),calpin))
    rd=csv.DictReader(io.StringIO(cal.decode('utf-8-sig')))
    dc=next((n for n in ('date','session_date','session') if n in rd.fieldnames),rd.fieldnames[0])
    items=[(date.fromisoformat(x[dc]),datetime.fromisoformat(x['close'])) for x in rd]
    days=[d for d,t in items]
    for filing,actual in zip(facts['public_date'].to_pylist(),clocks['research_assumed_available_at'].to_pylist(),strict=True):
        index=bisect_left(days,filing+timedelta(days=1))
        assert items[index][1]==actual and days[index]>filing

    numeric=spec['role_columns']['facts'][7:37]
    assert len(numeric)==30 and all(facts.schema.field(k).type==pa.decimal256(76,18) for k in numeric)
    qc={}
    for n in numeric:
        def counts(arr):
            return {str(r['values']):r['counts'] for r in pc.value_counts(arr).to_pylist()}
        qc[n]=dict(nulls=facts[n].null_count,parse_codes=counts(quality[n]),domain_codes=counts(quality['domain__'+n]))
    route=Counter()
    for r in records:
        for s in r['candidate_native_states']:
            route[(s['requested_native_id'],r['decoded_native_id'],s['relation_state'])]+=1
    assert sum(n for (_,_,st),n in route.items() if st=='HELD_DECODED_NATIVE_DIFFERS')==113
    assert sum(n for (_,_,st),n in route.items() if st.startswith('DIRECT_NATIVE_MATCH'))==609
    dims=Counter(facts['dimension'].to_pylist())
    assert dims=={'ARY':149,'ARQ':573}
    vintage=Counter(zip(facts['ticker'].to_pylist(),facts['dimension'].to_pylist(),facts['reportperiod'].to_pylist()))
    # Use only the small prior schedule metadata to count direct facts by optional clock.
    dm=json.loads((D52/'delivery_manifest.json').read_bytes())
    kp=next(r for r in dm['files'] if r['path']=='key_plan.json')
    grid=json.loads(read_pin(D52/'key_plan.json',kp))['anchors']
    per={}
    for a in grid:
        clock=datetime.fromisoformat(a['primary_decision_at'])
        hold={}
        for sid in a['security_ids']:
            matched=Counter()
            for r,dim in zip(records,facts['dimension'].to_pylist(),strict=True):
                if datetime.fromisoformat(r['research_assumed_available_at'])>clock:
                    continue
                for s in r['candidate_native_states']:
                    if s['requested_native_id']==sid:
                        tag='direct_'+dim if s['relation_state'].startswith('DIRECT_NATIVE_MATCH') else 'identity_held'
                        matched[tag]+=1
            hold[sid]=matched
        per[a['period_id']]=hold
    obj=dict(status='PASS_LOCAL_722_TYPED_FACT_QUALITY_READBACK_NO_SOURCE_REREAD',pid=os.getpid(),
      exact_once_page_ranges=len(exact),artifact_sha256_count=len(finals)+350,
      dims=dims,unique_fact_keys=len(vintage),report_key_groups_with_multiple_vintages=sum(1 for n in vintage.values() if n>1),
      modeled_strictly_later_session_clock_count=722,actual_publication_and_availability_nonnull=0,
      direct_and_mismatch_details=[dict(requested_native_id=a,fact_native_id=b,state=c,rows=n)
                                   for (a,b,c),n in sorted(route.items())],
      per_anchor_clock_counts=per,scoped_notice_rows=sum(bool(r['notice_candidate_source_record_numbers']) for r in records),
      field_quality_numeric=qc,source_numeric_or_effect_runs_in_readback=0)
    (H/'readback_result.json').write_text(json.dumps(obj,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps({k:v for k,v in obj.items() if k not in ('direct_and_mismatch_details','field_quality_numeric')},
                     ensure_ascii=False),flush=True)

if __name__=='__main__':
    main()
