"""Read back D90 outputs and ledger, without reopening original/prepared inputs."""
from bisect import bisect_right
from collections import Counter
from datetime import date, datetime
import gzip
import json
import os
from pathlib import Path
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq

from prepare import H, ORD, hash_file, install_json


def main():
    R=H/'run_v1'
    plan=json.loads((H/'exact_first3_readset.json').read_bytes())
    run=json.loads((R/'result.json').read_bytes())
    native=json.loads((H/'native_execution.json').read_bytes())
    launch=json.loads((R/'launch.json').read_bytes())
    assert launch['pid']==native['pid'] and native['terminal_exit']==0
    logs=[json.loads(x) for x in (R/'read_ledger.jsonl').read_bytes().splitlines()]
    assert logs[0]['event']=='STARTED' and logs[-1]['event']=='COMPLETE'
    def page_key(x,n):
        return (x['path'],x['role'],x['rg'],x['offset'],x[n])
    exp=Counter((v['source']['path'],role,g['rg'],s[0],s[1]) for p in plan['parts']
                for role,v in p['roles'].items() for g in v['groups'] for s in g['spans'])
    started=Counter(page_key(x,'requested_bytes') for x in logs if x['event']=='PAGE_STARTED')
    returned=Counter(page_key(x,'bytes') for x in logs if x['event']=='PAGE_RETURNED')
    assert exp==started==returned and set(exp.values())=={1}
    assert len(exp)==run['body_pages']==1134 and sum(x[-1] for x in exp)==run['typed_body_bytes']==16738848
    assert len([p for p in logs if p['event']=='LANE_STARTED'])==len([p for p in logs if p['event']=='LANE_RETURNED'])==9
    refs=[x for x in logs if x['event']=='REFERENCE_RETURNED']
    opens=[x for x in logs if x['event']=='REFERENCE_STARTED']
    assert len(refs)==len(opens)==3 and sum(x['bytes'] for x in refs)==14687360
    for q,x,z in zip(plan['refs'],refs,opens,strict=True):
        assert all(q[k]==x[k] for k in ('path','bytes','sha256')) and x['stat']==z['stat']
    refp=Path(run['reference_snapshot']['path'])
    assert hash_file(refp)==run['reference_snapshot']
    with gzip.open(refp,'rt') as stream:
        review=json.load(stream)
    assert review['qualification_asserted'] is review['report_catalog_complete'] is False
    days=[date.fromisoformat(x[0]) for x in review['calendar']]
    xnas=[x[1] for x in review['calendar']]
    assert len(days)==len(set(days)) and days==sorted(days)
    assert len(review['master'])==len(review['routes'])
    source_notes={n['source_csv_record_number'] for n in review['notices']['selected']}
    totals=Counter()
    native_counts=Counter()
    clock_counts=Counter()
    numeric_quality=Counter()
    matched_notes=0
    for order,(part,p) in enumerate(zip(run['parts'],plan['parts'],strict=True)):
        ns=part['part_id']
        assert p['part_id']==ns and part['ordinal_range']==p['ordinal']
        pdir=R/'committed'/ns
        assert json.loads((pdir/'part_commit.json').read_bytes())==part
        files=part['files']
        tabs=[]
        for role,v in files.items():
            pin=hash_file(Path(v['path']))
            assert set(v)==set(pin)|{'rows'} and all(v[k]==val for k,val in pin.items())
            assert Path(v['path']).parent==pdir
            if role!='report_context':
                tabs.append(pq.read_table(v['path']))
        f,q,k=tabs
        ids=f[ORD].to_pylist()
        assert all(t.schema.field(ORD).type==pa.int64() and t[ORD].to_pylist()==ids for t in tabs)
        assert ids==sorted(set(ids)) and len(ids)==part['counts']['retained']
        assert p['ordinal'][0]<=ids[0]<=ids[-1]<=p['ordinal'][1]
        assert all(f.schema.field(x).type==pa.decimal256(76,18) for x in plan['numeric'])
        assert not part['qualification_asserted'] and not part['report_catalog_complete']
        with gzip.open(files['report_context']['path'],'rt') as opener:
            context=[json.loads(x) for x in opener]
        assert [x[ORD] for x in context]==ids
        by_part=Counter()
        for i,row in enumerate(context):
            fr={x:f[x][i].as_py() for x in ('date','reportperiod','dimension','ticker','public_date',
                              'source_row_offset','source_row_group','native_security_id')}
            kr={x:k[x][i].as_py() for x in ('k0','k1','k2','k3','source_key_context_equal','d90_selection_state')}
            assert row['actual_published_at'] is row['actual_available_at'] is None
            assert row['qualification_asserted'] is row['report_catalog_complete'] is False
            assert row['amount_consumer_scale_power10']==0
            assert row['report_origin']=='REAL_TYPED_PREPARED_ONLY'
            assert row['source_row_group']==fr['source_row_group'] and row['source_row_offset']==fr['source_row_offset']
            assert row['source_key_context_equal']==kr['source_key_context_equal']
            assert all(row['source_key_locator'][j]==kr[j] for j in ('k0','k1','k2','k3'))
            loc=row['source_key_locator']
            rg=p['roles']['keys']['groups'][loc['key_row_group']]
            assert rg['ordinal'][0]+loc['key_row_offset']==ids[i] and loc['physical_ordinal']==ids[i]
            assert loc['part_id']==ns and row['source_ar_public_date']==fr['public_date'].isoformat()
            assert row['selection_state']==kr['d90_selection_state']
            by_part[row['selection_state']]+=1
            native_counts[row['direct_evidence_state']]+=1
            clock_counts[row['availability_model_status']]+=1
            if row['research_assumed_available_at'] is not None:
                ix=bisect_right(days,fr['date'])
                assert row['research_assumed_available_at']==xnas[ix] and days[ix]>fr['date']
                assert datetime.fromisoformat(row['research_assumed_available_at']).utcoffset().total_seconds()==0
            c=row['candidate_native_states']
            assert len({z['requested_native_id'] for z in c})==len(c)
            assert all(z['historical_currency_and_identity_proven'] is False for z in c)
            if fr['native_security_id']:
                assert row['decoded_native_id']=='SHARADAR:'+str(fr['native_security_id'])
            if row['direct_evidence_state']=='DIRECT_NATIVE_MATCH_SNAPSHOT_ENTITY_CURRENCY_ONLY':
                z=[z for z in c if z['requested_native_id']==row['decoded_native_id']]
                assert len(z)==1 and z[0]['identical_decoded_native'] and z[0]['current_snapshot_ticker_match']
            assert set(row['notice_candidate_source_record_numbers'])<=source_notes
            matched_notes+=bool(row['notice_candidate_source_record_numbers'])
        assert all(by_part[k]==v for k,v in part['counts']['primary'].items() if k.startswith('PRESERVED'))
        totals.update(part['counts']['primary'])
        for col in plan['numeric']:
            values=f[col].to_pylist()
            for v,e,d in zip(values,q[col].to_pylist(),q['domain__'+col].to_pylist(),strict=True):
                assert v is None or (isinstance(v,Decimal) and v.is_finite())
                numeric_quality['exact_decimal_slots']+=1
                numeric_quality['null_slots']+=v is None
                numeric_quality['numeric_zero_slots']+=v==0
                numeric_quality['parse_code_nonzero']+=e not in (None,0)
                numeric_quality['domain_mask_nonzero']+=d not in (None,0)
    assert totals=={'PRESERVED_ARQ':11838,'EXCLUDED_CONFIRMED_OTHER_DIMENSION':40295,'PRESERVED_ARY':3163}
    assert sum(totals.values())==55296 and sum(native_counts.values())==15001
    assert run['actual_source_total']==31426208
    outputs=sum(f.stat().st_size for f in R.rglob('*') if f.is_file())
    assert outputs<=128<<20 and run['peak_rss_bytes']<=2<<30 and run['control_bytes']<=32<<20
    assert run['actual_threads']==run['actual_io_threads']==2
    assert run['formula_calls']==run['effect_calls']==run['paid_source_footer_reads']==0
    out=dict(status='D90_INPUT_ONLY_READBACK_PASS_PENDING_INDEPENDENT_ACCEPTANCE',pid=os.getpid(),
             physical_rows=55296,unique_rows_retained=15001,per_primary_dimension=dict(totals),
             direct_binding=dict(native_counts),nominal_clock=dict(clock_counts),
             rows_with_notice_candidates=matched_notes,checked_numeric_quality_slots=dict(numeric_quality),
             original_page_ranges_once=len(exp),body_bytes=16738848,reference_bytes=14687360,
             source_total_bytes=31426208,output_bytes=outputs,control_bytes=run['control_bytes'],
             elapsed_seconds=run['seconds'],peak_rss_bytes=run['peak_rss_bytes'],original_body_reopens_in_readback=0,
             formula_calls=0,effect_calls=0,native=native)
    install_json(H/'readback.json',out)
    print(out,flush=True)


if __name__=='__main__':
    main()
