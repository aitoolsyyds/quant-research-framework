"""Independent literal projection checks through the actual bounded Arrow reader."""
from datetime import date
from decimal import Decimal
import gzip
import io
import json
import os
from pathlib import Path
import struct

import pyarrow as pa
import pyarrow.parquet as pq

from prepare import H, ORD, ROLES, Events, Meter, hash_file, install_json, project, reference_tables, stat, wrap_page_start


def assert_eq(actual,expected):
    assert actual==expected,(actual,expected)


def create_fixture(b, temporary):
    rd=date(2020,3,31)
    fday=date(2020,5,4)
    base=dict(ticker='FAKE',date=fday,reportperiod=rd,public_date=fday,fiscalperiod='2020-FY',
              dimension='ARY',calendardate=rd,lastupdated=fday,native_security_id=7,
              native_key_state='EXACT_NATIVE_SNAPSHOT_NOT_ISSUER_ME',source_row_group=35,source_row_offset=90,
              revision_state='AR',history_use_restriction=0,row_issue_mask=0)
    data=[dict(base,dimension=x) for x in ('ARY','ARQ','MRY','ART','ARY',None,'ARY')]
    data[4]['native_security_id']=None
    data[5]['native_key_state']=None
    data[6]['public_date']=None
    tables=[]
    for role in ROLES:
        columns={}
        for name in b.columns[role]:
            if name==ORD:
                values=pa.array(range(7),pa.int64())
            elif role=='facts' and name in b.numeric:
                values=pa.array([Decimal('-2.012345678901234567'),None,Decimal(0),Decimal(9),Decimal(6),
                                Decimal(2),Decimal(0)],pa.decimal256(76,18))
            elif role=='facts':
                typ=(pa.int64() if name in ('native_security_id','source_row_group','source_row_offset','row_issue_mask',
                                           'history_use_restriction') else pa.string())
                if name in ('calendardate','date','reportperiod','lastupdated','public_date'):
                    typ=pa.date32()
                values=pa.array([p.get(name) for p in data],typ)
            elif role=='quality':
                values=pa.array([4 if (i==5 and name=='dimension') else 1 if (i==1 and name in b.numeric)
                                 else 0 for i in range(7)],pa.int64())
            else:
                pkg=[(p['ticker'],p['dimension'],fday.isoformat(),rd.isoformat()) for p in data]
                pkg[3]=('FAKE','ARQ',fday.isoformat(),rd.isoformat())
                values=pa.array([t[int(name[1])] for t in pkg],pa.string())
            columns[name]=values
        tables.append(pa.table(columns))
    sources={}
    for role,tab in zip(ROLES,tables,strict=True):
        path=temporary/(role+'.parquet')
        pq.write_table(tab,path,row_group_size=2)
        prior=stat(path)
        pin=dict(hash_file(path),mtime_ns=prior[3],identity=prior)
        raw=path.read_bytes()
        n,magic=struct.unpack('<I4s',raw[-8:])
        assert magic==b'PAR1'
        foot=temporary/(role+'.bin')
        foot.write_bytes(b'PAR1'+raw[-(n+8):])
        fp=hash_file(foot)
        metadata=dict(mode='A45_CACHED_FOOTER',local=fp,bytes=fp['bytes'],sha256=fp['sha256'])
        m=pq.read_metadata(path)
        groups=[]
        for g in range(m.num_row_groups):
            rg=m.row_group(g)
            spans=[]
            for i in range(rg.num_columns):
                c=rg.column(i)
                start=min(n for n in (c.dictionary_page_offset,c.data_page_offset) if n is not None and n>=4)
                spans.append([start,c.total_compressed_size,c.total_uncompressed_size])
            lo=g*2
            groups.append(dict(rg=g,spans=spans,rows=rg.num_rows,ordinal=[lo,lo+rg.num_rows-1]))
        sources[role]=dict(source=pin,metadata=metadata,groups=groups)
    return tables,sources


def verify(b,ledger):
    t=H/'public_fixture_v2'
    t.mkdir()
    original,sources=create_fixture(b,t)
    raw=dict(**{'security_master_native.csv':(
                b'security_id,permaticker,ticker,relatedtickers,currency,current_company_cik_candidate\n'
                b'SHARADAR:7,7,FAKE,,CAD,12345\nSHARADAR:9,9,OTHER,FAKE,USD,54321\n'),
                'financial_nonreliance_notices.csv':(
                b'permaticker,ticker_raw,ticker_canonical,filing_date,affected_periods,affected_concepts\n'
                b'7,FAKE,FAKE,2021-06-01,,\n'),
                'XNAS_alias_schedule_1971_2026.csv.gz':gzip.compress(
                b'date,close\n2020-05-04,2020-05-04T20:00:00+00:00\n2020-05-05,2020-05-05T20:00:00+00:00\n')})
    refs=reference_tables(raw,b)
    body=sum(s[1] for item in sources.values() for g in item['groups'] for s in g['spans'])
    ledger_bytes=io.BytesIO()
    meter=Meter(Events(ledger_bytes));foot=b.d68.FooterInputs(ledger)
    adapter=wrap_page_start(b.d57,meter.events)
    pages=[b.d68.scan_projection(pa,pq,adapter,foot,role,sources[role],b.columns[role],meter,
                                dict(body_cap=body)) for role in ROLES]
    for a,c in zip(original,pages,strict=True):
        assert a.equals(c)
    assert meter.body==body
    rows=[]
    result,summary=project(b,refs,'ARTIFICIAL_TEST',pages,sources['keys']['groups'],rows.append)
    assert_eq(result[0][ORD].to_pylist(), [0,1,3,4,5,6])
    assert_eq(result[1][ORD].to_pylist(), [0,1,3,4,5,6])
    assert_eq(result[2][ORD].to_pylist(), [0,1,3,4,5,6])
    assert_eq(result[2]['d90_selection_state'].to_pylist(),[
        'PRESERVED_ARY','PRESERVED_ARQ','PRESERVED_KEY_CONFLICT','PRESERVED_ARY','PRESERVED_UNKNOWN_DIMENSION','PRESERVED_ARY'])
    assert_eq([a[ORD] for a in rows], [0,1,3,4,5,6])
    assert_eq(rows[0]['direct_evidence_state'],'DIRECT_NATIVE_MATCH_SNAPSHOT_ENTITY_CURRENCY_ONLY')
    assert_eq(rows[3]['direct_evidence_state'],'UNRESOLVED_DECODED_NATIVE')
    assert any(a['relation_state']=='HELD_DECODED_NATIVE_DIFFERS' for a in rows[0]['candidate_native_states'])
    assert rows[0]['research_assumed_available_at']=='2020-05-05T20:00:00+00:00'
    assert rows[-1]['research_assumed_available_at'] is None
    assert all(r['actual_published_at'] is r['actual_available_at'] is None and not r['qualification_asserted']
               and not r['report_catalog_complete'] for r in rows)
    assert_eq(result[0][b.numeric[0]][0].as_py(),Decimal('-2.012345678901234567'))
    assert result[0][b.numeric[0]][1].as_py() is None
    assert result[0][b.numeric[0]][5].as_py()==Decimal(0)
    assert_eq(result[1][b.numeric[0]].to_pylist(), [0,1,0,0,0,0])
    assert rows[0]['notice_candidate_source_record_numbers']==[2]
    event=[json.loads(line) for line in ledger_bytes.getvalue().splitlines()]
    assert len(event)==2*meter.returned and sum(q['bytes'] for q in event if q['event']=='PAGE_RETURNED')==body
    _,written=b.d68.commit_part(pq,t,'ARTIFICIAL_TEST',result,summary,16<<20)
    assert all(pq.read_table(p['path']).equals(tb) for p,tb in zip(written.values(),result,strict=True))
    install_json(H/'artificial_result.json',dict(status='D90_ARTIFICIAL_EXACT_PAGE_AND_TYPED_PREPARATION_PASS',
        pid=os.getpid(),fixture_projected_bytes=body,checked_page_reads=meter.returned,selected_synthetic_rows=len(rows),
        checks=['range exact and deduplicated','three same int64 ordinal lanes','ARY and ARQ distinct','strict unrelated rejection',
                'typed/key contradiction retained','unknown dimension retained','known direct and alias-only distinct',
                'strict next close clock','unclocked report remains','unit and Decimal no scale','notice retains original locator',
                'writes read back exact Arrow values'],real_prepared_or_source_body_opens=0))
    install_json(H/'exact_first3_readset.json',dict(parts=b.parts,refs=b.refs,columns=b.columns,numeric=b.numeric,
        authorized_caps=b.cap,shared_plan=b.source_plan,public_control_ledger=ledger,
        actual_paid_source_body_opens=0))
    install_json(H/'CODE_READY.json',dict(status='D90_PUBLIC_ARTIFICIAL_AND_EXACT_RANGE_FROZEN',
        producer=hash_file(H/'prepare.py'),readset=hash_file(H/'exact_first3_readset.json'),
        artificial=hash_file(H/'artificial_result.json'),public_verifier=hash_file(H/'test_public.py'),
        release_sha256='687381cddde6c0e41f2dd751032ff3afb1f62fb70fed44b9296e5dc95030584c'))
    print('D90_PUBLIC_PASS',os.getpid(),body,meter.returned,flush=True)
