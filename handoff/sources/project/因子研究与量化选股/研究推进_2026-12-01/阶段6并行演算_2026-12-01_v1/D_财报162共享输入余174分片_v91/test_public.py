"""Synthetic source-page and staged-output probe for the D91 real loader."""
import gzip
import io
import json
import os
import sys
from decimal import Decimal
from types import ModuleType

import pyarrow as pa
import pyarrow.parquet as pq

from prepare_remaining import H, ORD, ROLES, control, load_references, pin, verify_same_buffer, RELEASE_SHA


def check(b):
    artificial=H/'artificial_fixture'
    artificial.mkdir()
    module=ModuleType('_d91_pinned_D90_fixture')
    module.__file__=b.public_fixture_pin['path']
    old=sys.modules.get('prepare')
    sys.modules['prepare']=b.d90
    try:
        p=b.public_fixture_pin
        raw=control(p['path'],b.ledger,p)
        exec(compile(raw,p['path'],'exec'),module.__dict__)
    finally:
        if old is None:
            sys.modules.pop('prepare',None)
        else:
            sys.modules['prepare']=old
    source,metadata=module.create_fixture(b,artificial)
    refs=load_references(gzip.compress(json.dumps(dict(origin='REFERENCE_SNAPSHOT_ONLY',
        qualification_asserted=False,report_catalog_complete=False,
        master={'SHARADAR:7':{'master_rows':[dict(current_ticker='FAKE',currency_snapshot='CAD',
                                              cik_candidate='FIXTURE',csv_record_number=2)]}},
        routes={'SHARADAR:7':{'tickers':['FAKE']}},
        notices={'selected':[dict(candidate_security_ids=['SHARADAR:7'],
            snapshot_notice_native_id='SHARADAR:7',source_csv_record_number=6)]},
        calendar=[['2020-05-04','2020-05-04T20:00:00+00:00'],
                  ['2020-05-05','2020-05-05T20:00:00+00:00']])).encode(),mtime=0))
    ledger=io.BytesIO()
    meter=b.d90.Meter(b.d90.Events(ledger))
    d57=b.d90.wrap_page_start(b.d57,meter.events)
    limits={'body_cap':sum(n for v in metadata.values() for g in v['groups'] for _,n,_ in g['spans'])}
    footers=b.d68.FooterInputs(b.ledger)
    scan=[b.d68.scan_projection(pa,pq,d57,footers,r,metadata[r],b.columns[r],meter,limits) for r in ROLES]
    assert meter.body==limits['body_cap'] and all(a.equals(c) for a,c in zip(source,scan,strict=True))
    context=[]
    result,counts=b.d90.project(b,refs,'ARTIFICIAL_CHECK',scan,metadata['keys']['groups'],context.append)
    assert result[0][ORD].to_pylist()==[0,1,3,4,5,6] and context[0]['notice_candidate_source_record_numbers']==[6]
    assert context[0]['analysis_origin']=='ARTIFICIAL' if 'analysis_origin' in context[0] else not context[0]['qualification_asserted']
    _,saved=b.d68.commit_part(pq,artificial,'artificial_kept',result,counts,32<<20)
    retained=[pq.read_table(saved[r]['path']) for r in ROLES]
    q=verify_same_buffer(scan,retained,b.numeric,(0,6))
    assert q['amount_decimal_slots']==180 and q['quality_slots']==450
    assert q['ordinal_slots']==18 and q['all_input_field_slots']==756
    cases=[]
    for j,col,alteration in ((0,b.numeric[0],Decimal('88.876543210987654321')),
                             (1,b.numeric[0],9),(2,ORD,9)):
        tab=retained[j]
        values=tab[col].to_pylist()
        values[0]=alteration
        ix=tab.schema.get_field_index(col)
        wrong=list(retained)
        wrong[j]=tab.set_column(ix,col,pa.array(values,tab.schema.field(col).type))
        try:
            verify_same_buffer(scan,wrong,b.numeric,(0,6))
        except ValueError as exc:
            cases.append(str(exc))
        else:
            raise AssertionError('MUTATED_OUTPUT_ACCEPTED')
    assert cases==['SAME_BUFFER_ROW_DIFF:facts:assets','SAME_BUFFER_ROW_DIFF:quality:assets','OUTPUT_RETAINED_ORDER_OR_MASK']
    b.d90.install_json(H/'artificial_result.json',dict(status='ARTIFICIAL_REAL_LOADER_AND_SAME_BUFFER_COMPARISON_PASS',
       pid=os.getpid(),actual_used_reader='D57.SelectedPages + D68.scan_projection',artificial_body_bytes=meter.body,
       decoded_and_persisted_matching_slots=q,negative_probe_errors=cases,prepared_or_source_real_body_reads=0,
       prefix_source_reads=0,original_reference_opens=0))
    b.d90.install_json(H/'remaining174_exact_readset.json',b.exact)
    b.d90.install_json(H/'CODE_READY.json',dict(status='D91_PUBLIC_LOADER_AND_EXACT174_READSET_FROZEN',
       release_sha256=RELEASE_SHA,producer=pin(H/'prepare_remaining.py'),verifier=pin(H/'test_public.py'),
       readset=pin(H/'remaining174_exact_readset.json'),artificial=pin(H/'artificial_result.json')))
    print('D91_PUBLIC_PASS',os.getpid(),meter.body,meter.returned,q['all_input_field_slots'],flush=True)
