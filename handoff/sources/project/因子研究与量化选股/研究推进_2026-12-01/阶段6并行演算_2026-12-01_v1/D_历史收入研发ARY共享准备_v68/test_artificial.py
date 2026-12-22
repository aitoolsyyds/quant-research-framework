"""Exercise actual narrow reader and evidence adapters on small artificial tables."""
from datetime import date, datetime, time, timezone
from decimal import Decimal
from hashlib import sha256
import json
import os
from pathlib import Path
import struct
import sys

for flag in ('OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','OMP_NUM_THREADS'):
    os.environ[flag]='2'

import pyarrow as pa
import pyarrow.parquet as pq

from history_inputs import (carrier_keys,cohort_month,identity_and_clocks,input_coverage,
                            role_window,visible_input)
from metadata_plan import select_meta,st
from prepare_history import (ARY_FIELDS, D57, D60, H, ORD, FooterInputs,
    commit_part,import_public,jsondump,opened_part_ids,project_rows,residual_packed,rss,scan_projection)

pa.set_cpu_count(2);pa.set_io_thread_count(2)
U=timezone.utc
CHECKS=[]


def check(key,value):
    if not value:
        raise AssertionError(key)
    CHECKS.append(key)


def reject(key,fn,phrase):
    try:
        fn()
    except ValueError as e:
        check(key,phrase in str(e))
    else:
        raise AssertionError(key)


def row(i,ticker,n,dim,filing,rp,key_state='EXACT_NATIVE_SNAPSHOT_NOT_ISSUER_ME'):
    return dict(zip(ARY_FIELDS,[Decimal('214365.123456789012345678'),Decimal('97531.123456789012345678'),
                               Decimal('2.500000000000000001')])) | {
        ORD:i,'ticker':ticker,'date':filing,'reportperiod':rp,'public_date':filing,'dimension':dim,
        'fiscalperiod':'2009-FY','native_security_id':n,'native_key_state':key_state,
        'revision_state':'AR','history_use_restriction':0,'row_issue_mask':0}


def fixture():
    f=[
        row(0,'AA',1,'ARY',date(2010,1,2),date(2009,1,1)),
        row(1,'AA',1,'ARY',date(2010,1,9),date(2009,1,1),'UNKNOWN'),
        row(2,'BB',2,'ARY',date(2010,1,3),date(2009,1,1)),
        row(3,'AA',1,'ARQ',date(2010,1,5),date(2009,7,1)),
        row(4,'AA',1,'MRY',date(2010,1,6),date(2009,9,1)),
        row(5,'AA',1,'ARY',date(2026,1,6),date(2009,1,1)),
        row(6,'AA',1,'ARY',None,date(2008,9,30))]
    controls=('ticker','dimension','date','reportperiod','fiscalperiod')
    q=[{ORD:r[ORD],**{key:0 for c in (*controls,*ARY_FIELDS) for key in (c,'domain__'+c)}} for r in f]
    q[6]['date']=2
    k=[]
    for a in f:
        values=(a['ticker'],a['dimension'],a['date'].isoformat() if a['date'] else None,a['reportperiod'].isoformat())
        k.append({ORD:a[ORD],**{f'k{i}':v for i,v in enumerate(values)}})
    k[3]['k1']='ARY'
    schema=pa.Table.from_pylist(f).schema
    schema=pa.schema([(s.name,pa.decimal256(76,18) if s.name in ARY_FIELDS else s.type) for s in schema])
    return pa.Table.from_pylist(f,schema=schema),pa.Table.from_pylist(q),pa.Table.from_pylist(k)


def local_scan(d57,out,tapes):
    raw=[]
    plan={}
    role_meta={}
    foot_led=[]
    for i,(kind,t) in enumerate(zip(('facts','quality','keys'),tapes,strict=True)):
        path=out/(kind+'.fixture.parquet')
        pq.write_table(t,path,row_group_size=3)
        all_bytes=path.read_bytes()
        foot_len,magic=struct.unpack('<I4s',all_bytes[-8:]);assert magic==b'PAR1'
        offset=len(all_bytes)-foot_len-8
        m=st(path)
        pin=dict(path=str(path),bytes=m[2],mtime_ns=m[3],identity=m)
        req=dict(source=pin,footer_range=dict(mode='PENDING_EXACT_RESIDUAL_FOOTER',length=foot_len+8,
                   offset=offset,expected_footer_body_bytes=foot_len))
        if i==1:
            req['footer_range']=dict(mode='PENDING_TRAILER_ONLY_THEN_EXACT_FOOTER',offset=m[2]-8,length=8,body_cap=128*1024)
        pack,end=residual_packed(path,req,foot_led)
        check('footer_bytes_'+kind,pack==b'PAR1'+all_bytes[offset:])
        cached=out/(kind+'.footer.fixture')
        cached.write_bytes(pack)
        meta=pq.read_metadata(pa.BufferReader(pack))
        groups=select_meta([(0,6)],t.column_names,meta,end)
        meta_pin=dict(path=str(cached),bytes=len(pack),sha256=sha256(pack).hexdigest())
        plan[kind]=dict(source=pin,metadata=dict(mode='A45_CACHED_FOOTER',local=meta_pin,
                            bytes=len(pack),sha256=meta_pin['sha256']),groups=groups)
        role_meta[kind]=path
    meter=d57.Meter()
    control=[]
    foot=FooterInputs(control)
    cap=sum(x[1] for y in plan.values() for g in y['groups'] for x in g['spans'])
    for kind,t in zip(('facts','quality','keys'),tapes,strict=True):
        raw.append(scan_projection(pa,pq,d57,foot,kind,plan[kind],t.column_names,meter,{'body_cap':cap}))
        check('single_exact_page_projection_'+kind,raw[-1].equals(t))
    check('physical_compressed_bytes_exact',meter.body==cap and len(foot_led)==4)
    return raw,cap


def main():
    out=H/'artificial'
    out.mkdir()
    p=json.loads((H/'runtime_pins.json').read_bytes())
    ledger=[]
    d57=import_public(D57,p['D57'],ledger,'d68_fixture_d57')
    d60=import_public(D60,p['D60'],ledger,'d68_fixture_d60')
    d51=import_public(p['D51']['path'],p['D51'],ledger,'d68_fixture_d51')
    raw,bytes_read=local_scan(d57,out,fixture())
    projected,counts=project_rows(pa,*raw,date(2026,1,2))
    check('latest_unknown_and_conflicting_key_never_silently_discarded',
          projected[0][ORD].to_pylist()==[0,1,2,3,6])
    check('future_filing_and_unrelated_dimension_tracked_separately',
          counts['KNOWN_FUTURE_FILING']==counts['UNRELATED_DIMENSION']==1)
    check('exact_decimal256_through_scan_and_select',
          projected[0].schema.field('revenueusd').type==pa.decimal256(76,18)
          and projected[0]['revenueusd'][0].as_py()==Decimal('97531.123456789012345678'))
    check('raw_ary_typed_arq_mismatch_kept_as_local_unknown',
          projected[2]['d68_selection_state'][3].as_py()=='PRESERVED_KEY_CONFLICT')
    reject('out_of_order_quality_axis_rejected',
           lambda:project_rows(pa,raw[0],raw[1].take(pa.array([1,0,2,3,4,5,6])),raw[2],date(2026,1,2)),
           'ordinal alignment')
    a,b='SHARADAR:1','SHARADAR:2'
    days=[date(2010,1,3),date(2010,1,4),date(2010,1,7),date(2010,1,10),date(2010,1,12),date(2010,1,29)]
    clocks=[datetime.combine(d,time(21),tzinfo=U) for d in days]
    identities={a:dict(master_rows=[dict(current_ticker='AA',currency_snapshot='USD',cik_candidate='1',csv_record_number=11)]),
                b:dict(master_rows=[dict(current_ticker='BB',currency_snapshot='USD',cik_candidate='2',csv_record_number=22)])}
    route={a:{'tickers':['AA','BB']},b:{'tickers':['BB']}}
    i,d,l=identity_and_clocks(pa,d57,d60,projected,(days,clocks),identities,route,[],origin='ARTIFICIAL')
    k=(a,'ARY',date(2009,1,1))
    check('same_native_exact_but_related_class_never_merged',set(r['ordinal'] for r in i[k])=={0,1}
          and any(x['target']==a and x['decoded_native_id']==b for x in d))
    def node(m,instant):return dict(key='HISTORY:'+m,asof_at=instant,actual_published_at=None)
    early=node('201001','2010-01-07T21:00:00+00:00')
    late=node('201001','2010-01-12T21:00:00+00:00')
    ns=d51.select_with_clearance
    first=visible_input(d60,ns,i[k],early,'revenueusd',[],[])
    check('strict_next_session_known_and_true_publication_null',
          first['state']=='VALID' and first['selection_clock']=='2010-01-03T21:00:00+00:00'
          and first['actual_published_at'] is None and first['amount_role']=='OFFICIAL_USD_SCALE_0')
    check('future_revision_append_does_not_change_earliest_node',
          first==visible_input(d60,ns,[x for x in i[k] if x['ordinal']!=1],early,'revenueusd',[],[]))
    newest=visible_input(d60,ns,i[k],late,'revenueusd',[],[])
    check('visible_unknown_new_vintage_holds_no_fallback',
          newest['state']=='HELD_UNKNOWN' and newest['version_ordinals']==[1] and newest['value'] is None)
    notice=dict(native_id=a,locator='ART:notice:1',filing_day=date(2010,1,4),available_at='2010-01-07T21:00:00+00:00')
    held=visible_input(d60,ns,i[k],early,'rnd',[],[notice])
    check('known_later_notice_scope_held_without_extending_to_unrelated_native',held['state']=='HELD_UNKNOWN'
          and held['reason']=='DEPENDENT_NONRELIANCE_SCOPE_REVIEW')
    cov=input_coverage([a,b,'SHARADAR:3','SHARADAR:4'],{'SHARADAR:3':{'complete_native_and_temporal_domain':True}},l)
    check('archive_coverage_unproved_and_proven_empty_distinct',
          cov[a]=='HELD_UNPROVED_ARY_HISTORY' and cov['SHARADAR:3']=='SOURCE_NULL_PROVEN_NO_ARY_ARCHIVE_ROWS')
    check('report_plus6_cohort_and_carrier_age_no_current_recohort',
          cohort_month(date(2009,1,1))=='200907' and carrier_keys([date(2009,1,1),date(2008,1,1)],early)==(date(2009,1,1),))
    reject('future_lag_cutoff_rejected',lambda:role_window(early,node('200901','2010-01-12T21:00:00+00:00')),
           'prior cutoff')
    q=out/'resume';q.mkdir()
    jsondump(q/'part_fixture_started.json',dict(part_id='fixture'))
    reserve,files=commit_part(pq,q,'fixture',projected,counts,32<<20)
    started=opened_part_ids(q)
    check('owned_part_checkpoint_separate_from_sources',set(started)=={'fixture'}
          and (q/'fixture/part_commit.json').exists() and all(pq.read_metadata(f['path']).num_rows==5 for f in files.values()))
    result=dict(status='PASS_PUBLIC_SYNTHETIC_ARY_ONLY',pid=os.getpid(),checks=CHECKS,
        artificial_source_page_bytes=bytes_read,projected_counts=counts,prospective_g5_source_open=0,
        old_values_read=0,formula_calls=0,effect_calls=0,threads=2,rss_peak=rss(),registered_control_reads=ledger)
    jsondump(out/'result.json',result)
    print(json.dumps(dict(pid=result['pid'],checks=len(CHECKS),fixture_page_bytes=bytes_read,rss=result['rss_peak']),ensure_ascii=False),flush=True)


if __name__=='__main__':main()
