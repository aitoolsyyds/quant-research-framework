"""Independent D58 boundary QA. All example values are synthetic."""
from copy import deepcopy
from datetime import date, datetime, timezone
from decimal import Decimal
from fractions import Fraction
from hashlib import sha256
from pathlib import Path
from time import monotonic
from zoneinfo import ZoneInfo
import inspect
import json
import os
import resource
import struct
import sys
import traceback

import pyarrow as pa
import pyarrow.parquet as pq

import native_supply as n
import test_native_shape as upstream

H=Path(__file__).resolve().parent
N=H.parent
D58=N/'D_财报162真实供给候选_v58'
D57=N/'D_财报四锚点事实质量物化_v57'
D52=N/'D_财报四锚点供给读集_v52'
DRIFT=[]
CHECKS=[]
COUNT=0
BODY_CAP=32*2**20
ORD=n.ORD
PHASE='initial'
META_ONLY_PATHS=set()


def digest(data):
    return sha256(memoryview(data)).hexdigest()


def ck(name,cond):
    if not cond:
        raise AssertionError(name)
    CHECKS.append(name)


def bounded_read(path,pin=None):
    global COUNT
    path=Path(path).resolve()
    META_ONLY_PATHS.add(path)
    size=path.stat().st_size
    ck('budget precheck:'+path.name,COUNT+size<=BODY_CAP)
    raw=path.read_bytes()
    COUNT+=len(raw)
    if isinstance(pin,dict):
        ck('frozen member:'+path.name,len(raw)==pin['bytes'] and digest(raw)==pin['sha256'])
    elif pin:
        ck('frozen manifest:'+path.parent.name,digest(raw)==pin)
    return raw


def audit(event,args):
    if PHASE=='pure' and event in ('open','subprocess.Popen','socket.connect','os.system'):
        raise RuntimeError(f'HIDDEN_IO_DURING_PURE_SELECTION:{event}')
    if PHASE!='metadata' or event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):
        return
    p=Path(os.fsdecode(args[0])).resolve()
    if p.is_relative_to(N) and p not in META_ONLY_PATHS:
        raise ValueError('METADATA_SCOPE_READ:'+str(p))


def book(folder, pin):
    return {(folder/Path(x['path'])).resolve():x
            for x in json.loads(bounded_read(folder/'delivery_manifest.json',pin))['files']}


def exact_footer(path,pin,expected_span):
    global COUNT
    path=Path(path).resolve()
    META_ONLY_PATHS.add(path)
    size=path.stat().st_size
    offset, count=expected_span['offset'],expected_span['bytes']
    ck('narrow footer range precheck:'+path.name,size==pin['bytes'] and offset+count==size and
        4<=offset and 8<count<128*1024 and COUNT+count+4<BODY_CAP)
    with path.open('rb',buffering=0) as f:
        head=f.read(4)
        f.seek(offset)
        tail=f.read(count)
    COUNT+=len(head)+len(tail)
    ck('real Parquet metadata-only magic and exact range hash:'+path.name,
       head==tail[-4:]==b'PAR1' and struct.unpack('<I',tail[-8:-4])[0]==len(tail)-8
       and digest(tail)==expected_span['sha256'])
    p=pq.ParquetFile(pa.BufferReader(head+tail))
    return dict(rows=p.metadata.num_rows,row_groups=p.num_row_groups,schema={f.name:str(f.type) for f in p.schema_arrow})


def metadata():
    m58=book(D58,'e6976a1824ccc5f895ae4615256e69633ed4db9212eaa816c7ed3a32107befdc')
    m57=book(D57,'267ef9f97c3aa43182215c0bbda2cf882341e9983e6b3b8cc8399a7df81d55fc')
    m52=book(D52,'9b61f0b5c4aa066355400c3f9e9703fb99ce522806d38bb372c0fe584a3464cf')
    def entry(name):
        p=D58/name
        return bounded_read(p,m58[p])
    for file in ('native_supply.py','test_native_shape.py'):
        ck('original test/reused supply byte identity:'+file,bounded_read(H/file)==entry(file))
    contract=json.loads(entry('proposed_real_call_contract.json'))
    receipt=json.loads(entry('metadata_receipt.json'))
    spans={Path(r['path']):r for r in receipt['metadata_range_reads']}
    prior_path=H/'attempt1_result.json'
    prior=set(json.loads(bounded_read(prior_path))['checks']) if prior_path.exists() else set()
    typed={}
    for pin in contract['physical_inputs']:
        path=Path(pin['path'])
        ck('adopted D57 member pin:'+path.name, m57[path]==pin and path.stat().st_size==pin['bytes'])
        if path.suffix=='.parquet':
            if ('real Parquet metadata-only magic and exact range hash:'+path.name in prior and
                'D58 contract exactly matches three physical schemas and 722 rows' in prior):
                typed[path.name]=contract['schemas'][path.name]
                CHECKS.append('actual metadata checkpoint reused:'+path.name)
            else:
                typed[path.name]=exact_footer(path,pin,spans[path])
    ck('D58 contract exactly matches three physical schemas and 722 rows',
       typed==contract['schemas'] and len(typed)==3 and all(x['rows']==722 for x in typed.values()))
    money=[x for x,y in typed['candidate_facts.parquet']['schema'].items() if y=='decimal256(76, 18)']
    ck('30 exact Decimal fields and int64 physical ordinal',
       len(money)==30 and all(x['schema'][ORD]=='int64' for x in typed.values()))
    p=D52/'key_plan.json'
    a=json.loads(bounded_read(p,m52[p]))
    p=D52/'field_map.json'
    field=json.loads(bounded_read(p,m52[p]))
    expected={r['source_id']:r for r in field['sources']}
    specs={r['source_id']:r for r in contract['sources']}
    ck('all 162 source specs from the adopted accounting field map',
       set(specs)==set(expected) and len(specs)==162 and all(
         all(specs[s][k]==v for k,v in e.items()) for s,e in expected.items()))
    anchors=contract['anchors']
    keys={tuple(r) for r in contract['expected_keys']}
    rebuilt={(sid,q['period_id'],p,record['component_id']) for q in a['anchors'] for p in q['security_ids']
                 for sid,record in specs.items()}
    ck('all 2,592 exact request keys, 16 security-months and 14 distinct IDs',
       a['anchors']==anchors and len(keys)==len(contract['expected_keys'])==len(rebuilt)==2592 and keys==rebuilt
       and sum(len(q['security_ids']) for q in anchors)==16 and len({p for q in anchors for p in q['security_ids']})==14)
    ck('114116@201801 retains all 162 promised request keys',
       sum(k[1:3]==('201801','SHARADAR:114116') for k in keys)==162)
    ck('snapshot limits recorded independently of real formula approval',
       contract['retained_ordinals']['direct_native_snapshot']==609 and
       contract['retained_ordinals']['candidate_native_differs_held']==113 and
       contract['status']=='D58_REAL_FISCAL162_SUPPLY_CANDIDATE_NO_REAL_FORMULA_RELEASE')
    return dict(rows=722,fields=len(money),keys=len(keys),sources=len(specs),anchors=anchors,
        actual_footer_bytes=sum(x['bytes']+4 for x in spans.values()),signatures={
            'bind_tables':str(inspect.signature(n.bind_tables)),'visible_field':str(inspect.signature(n.visible_field))})


def day(s):
    return date.fromisoformat(s)


def time(s,hour=21):
    return datetime.fromisoformat(f'{s}T{hour:02}:00:00+00:00')


def payload():
    periods=['2020-02-06','2020-06-02','2020-10-06','2020-10-08']
    days=tuple(map(day,periods))
    times=tuple(map(time,periods))
    records=[
        (12,101,'2020-02-05',0,'723456789012345.000000000000000031','4',0),
        (13,101,'2020-06-01',1,'120','5',5),
        (14,202,'2020-06-01',1,'990','8',0),
        (15,101,'2020-10-05',2,'170','6',0),
    ]
    fs=[];qs=[];cs=[];es=[]
    fields=('ticker','dimension','date','reportperiod','fiscalperiod','assets','cor')
    fixed={k:0 for field in fields for k in (field,'domain__'+field)}
    for ordinal,p,filing,ci,assets,cor,q in records:
        d=day(filing)
        fs.append({ORD:ordinal,'ticker':'SAME_SYNTHETIC_TICKER','dimension':'ARY','date':d,'public_date':d,
            'reportperiod':day('2019-12-31'),'fiscalperiod':'2019-FY','history_use_restriction':0,
            'revision_state':'AR','row_issue_mask':0,'native_security_id':p,
            'native_key_state':'EXACT_NATIVE_SNAPSHOT_NOT_ISSUER_ME','assets':Decimal(assets),'cor':Decimal(cor)})
        qs.append({**fixed,ORD:ordinal,'cor':q})
        cs.append({ORD:ordinal,'actual_published_at':None,'actual_available_at':None,
            'research_assumed_available_at':times[ci],'availability_model_status':n.ASOF_MODEL})
        es.append({ORD:ordinal,'decoded_native_id':f'SHARADAR:{p}','source_key_context_equal':True,
            'candidate_native_states':[dict(requested_native_id='SHARADAR:101',relation_state=n.DIRECT,
               current_snapshot_ticker_match=True,snapshot_currency='USD',snapshot_cik_candidate='ARTIFICIAL')]})
    types={'assets':pa.decimal256(76,18),'cor':pa.decimal256(76,18)}
    table=pa.Table.from_pylist(fs)
    f=table.cast(pa.schema([(s.name,types.get(s.name,s.type)) for s in table.schema]))
    c=pa.Table.from_pylist(cs)
    c=c.cast(pa.schema([(s.name,pa.timestamp('us','UTC') if s.name.startswith(('actual_','research_')) else s.type) for s in c.schema]))
    return f,pa.Table.from_pylist(qs),c,es,(days,times)


def reject(label,fh,text):
    try:
        fh()
    except ValueError as exc:
        ck(label,text in str(exc))
    else:
        raise AssertionError(label+' not rejected')


def finding(label,observed,condition):
    if condition:
        DRIFT.append(dict(issue=label,synthetic_observation=observed))
    else:
        CHECKS.append(label+' safely rejected')


def change(table,i,field,value):
    rows=table.to_pylist()
    rows[i][field]=value
    return pa.Table.from_pylist(rows,schema=table.schema)


def probes(d51):
    f,q,c,e,s=payload()
    select=d51.select_with_clearance
    unit=dict(normalized_unit='currency',consumer_scale_power10=0,currency_basis=n.DECIMAL_BASIS)
    k=('SHARADAR:101','ARY',day('2019-12-31'))
    i,diag=n.bind_tables(f,q,c,e,s,origin='ARTIFICIAL')
    rows=i[k]
    def take(at,field='assets',rr=rows,notices=(),scoped=()):
        return n.visible_field(rr,field,unit,at,select,notices,scoped)

    ck('same ticker and claimed direct do not override the decoded native',
       [x['ordinal'] for x in rows]==[12,13,15]
       and next(x for x in diag if x['ordinal']==14)['state']=='HELD_DECODED_NATIVE_DIFFERS_OR_UNRESOLVED')
    ck('real-looking fixture IDs retain ARTIFICIAL and currency/issuer caveats',
       all(r['origin']=='ARTIFICIAL' and not r['entity_boundary']['historical_currency_claim'] and
           not r['entity_boundary']['historical_entity_claim'] for r in diag))
    initial=take(time('2020-02-06'))
    ck('independent exact coefficient and exact-rational D31 conversion',
       initial['value']==Decimal('723456789012345.000000000000000031') and
       d51.base.D31.number(str(initial['value']))==Fraction(723456789012345*10**18+31,10**18))
    ck('later vintage becomes available at own next-session close only',
       take(time('2020-06-02',20))['version_ordinals']==[12]
       and take(time('2020-06-02'))['version_ordinals']==[13] and take(time('2020-10-06'))['version_ordinals']==[15])
    ck('latest bad quality is local and never revives old good cor',
       take(time('2020-06-02'),'cor')['state']=='REJECTED_QUALITY'
       and take(time('2020-06-02'),'cor')['version_ordinals']==[13]
       and take(time('2020-06-02'))['value']==Decimal(120)
       and take(time('2020-06-02'),'cashneq')['state']=='CACHE_GAP')
    local_i,_=n.bind_tables(f,change(q,1,'cor',None),c,e,s,origin='ARTIFICIAL')
    ck('unknown metadata one field remains held and does not veto assets',
       take(time('2020-06-03'),'cor',local_i[k])['state']=='HELD_UNKNOWN'
       and take(time('2020-06-03'),rr=local_i[k])['state']=='VALID')
    wrong_clock=change(c,1,'research_assumed_available_at',time('2020-06-01'))
    clock_i,_=n.bind_tables(f,q,wrong_clock,e,s,origin='ARTIFICIAL')
    ck('claimed same-filing-day model cannot be used',
       take(time('2020-06-02'),rr=clock_i[k])['reason']=='UNRESOLVED_NATIVE_REPORT_CONTEXT_OR_CLOCK'
       and take(time('2020-05-30'),rr=clock_i[k])['version_ordinals']==[12])

    note=dict(report_field_key=k+('assets',),locator='SYNTH:NOTICE',available_at=time('2020-08-04').isoformat(),
              resolution_locator='D57:15:assets')
    ck('exact notice starts only once observed, holds only matching field and clears on exact correction',
       take(time('2020-08-03'),notices=[note])['state']=='VALID'
       and take(time('2020-08-04'),notices=[note])['state']=='REJECTED_NONRELIANCE'
       and take(time('2020-08-04'),'cor',notices=[note])['state']=='REJECTED_QUALITY'
       and take(time('2020-10-06'),notices=[note])['reason']=='LATEST_FILING_AFTER_VERIFIED_NOTICE_CLEARANCE')
    wrong=dict(note,resolution_locator='D57:15:cor')
    ck('different-field purported correction cannot clear',
       take(time('2020-10-06'),notices=[wrong])['state']=='REJECTED_NONRELIANCE')
    scope=dict(native_id=k[0],filing_day=day('2020-08-03'),available_at=time('2020-08-04').isoformat(),locator='SYNTH:SCOPE')
    ck('unscoped notice stays unresolved only on its dependent older filing',
       take(time('2020-08-04'),scoped=[scope])['reason']=='DEPENDENT_NONRELIANCE_SCOPE_REVIEW'
       and take(time('2020-10-06'),scoped=[scope])['value']==Decimal(170))

    reject('missing quality-table row rejected',lambda:n.bind_tables(f,q.slice(1),c,e,s,origin='ARTIFICIAL'),
           'FACT_QUALITY_CLOCK_ORDINAL_MISMATCH')
    reject('duplicate physical ordinal rejected',lambda:n.bind_tables(change(f,1,ORD,12),change(q,1,ORD,12),
           change(c,1,ORD,12),e,s,origin='ARTIFICIAL'),'FACT_QUALITY_CLOCK_ORDINAL_MISMATCH')
    reject('evidence census missing row rejected',lambda:n.bind_tables(f,q,c,e[1:],s,origin='ARTIFICIAL'),
           'CANDIDATE_EVIDENCE_ORDINAL_MISMATCH')
    reject('synthetic actual public timestamp rejected',lambda:n.bind_tables(f,q,change(c,0,'actual_published_at',time('2020-02-05')),
           e,s,origin='ARTIFICIAL'),'TRUE_PUBLICATION_IS_NOT_SUPPLIED')

    unknown=deepcopy(e)
    unknown[3]['candidate_native_states'][0]['snapshot_currency']=None
    u,du=n.bind_tables(f,q,c,unknown,s,origin='ARTIFICIAL')
    obs=take(time('2020-10-06'),rr=u[k])
    state=next(x['state'] for x in du if x['ordinal']==15)
    ck('unknown currency row itself is diagnosed as unbound',state=='HELD_SNAPSHOT_CURRENCY_UNBOUND')
    finding('B59_NEWEST_SAME_NATIVE_UNBOUND_CURRENCY_FALLS_BACK',dict(latest=15,latest_state=state,
        selected=obs['version_ordinals'],state=obs['state'],selected_value=str(obs['value'])),
        obs['state']=='VALID' and obs['version_ordinals']==[13])

    with_null=deepcopy(e)
    with_null[0][ORD]=None
    try:
        z,_=n.bind_tables(change(f,0,ORD,None),change(q,0,ORD,None),change(c,0,ORD,None),with_null,s,origin='ARTIFICIAL')
    except ValueError:
        ck('null physical ordinal rejected',True)
    else:
        obs=take(time('2020-02-06'),rr=z[k])
        finding('B59_MATCHED_NULL_ORDINAL_CAN_EMIT_VALID',dict(state=obs['state'],version_ordinals=obs['version_ordinals']),
                obs['state']=='VALID' and obs['version_ordinals']==[None])

    dup=deepcopy(e)
    dup[0]['candidate_native_states'].append(deepcopy(dup[0]['candidate_native_states'][0]))
    try:
        z,_=n.bind_tables(f,q,c,dup,s,origin='ARTIFICIAL')
    except ValueError:
        ck('duplicate nested native claim rejected',True)
    else:
        obs=take(time('2020-02-06'),rr=z[k])
        finding('B59_DUPLICATE_NESTED_CANDIDATE_CLAIM_ALTERS_SELECTION',dict(status=obs['state'],
                ordinals=obs['version_ordinals'],reason=obs['reason']),
                obs['version_ordinals']==[12,12] and obs['reason']=='AMBIGUOUS_LATEST_FILING')

    b=d51.base
    doc=dict(origin='REAL',accounting=b.ACCOUNTING,identities={'SHARADAR:101':dict(
        issuer_id='SHARADAR:101',currency='USD',entity_scope=n.ENTITY_SCOPE,complete_report_catalog=True)},
        field_units={},reports=[],vintages=[],notices=[],sessions=[])
    reject('D49 rejects REAL at its actual constructor',lambda:b._prepare(doc,None),'ARTIFICIAL_NATIVE_ARY_ARQ_ONLY')
    reject('changing the tag alone still rejects native identity',lambda:b._prepare(dict(doc,origin='ARTIFICIAL'),None),
           'EXPLICIT_ARTIFICIAL_ENTITY_CURRENCY_COMPLETE_CATALOG')
    ck('missing report cannot itself produce a keyed real HELD output',
       n.visible_field([], 'assets',unit,time('2020-02-06'),select)['state']=='CACHE_GAP')


def main():
    global PHASE
    started=monotonic()
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    sys.addaudithook(audit)
    try:
        PHASE='metadata'
        context=metadata()
        PHASE='upstream'
        upstream.main()
        d51=sys.modules['_d58_frozen_d51']
        PHASE='pure'
        probes(d51)
        PHASE='write'
        status='CHECK_FAILED_FOR_REAL_ADOPTION' if DRIFT else 'NO_COUNTEREXAMPLE_FOUND_REAL_DISPATCH_STILL_REQUIRED'
        data=dict(status=status,schema_context=context,findings=DRIFT,original_checks=list(upstream.CHECKS),
             d51_selector_version=d51.VERSION,tests_performed='Original artificial selection plus independent synthetic direct call',
             formulas_called=0,real_numeric_pages=0,prior_factor_answers=0)
    except BaseException:
        PHASE='write'
        data=dict(status='QA_EXECUTION_ERROR',findings=DRIFT,error=traceback.format_exc())
    data.update(checks=CHECKS,pid=os.getpid(),clock=datetime.now(ZoneInfo('Australia/Melbourne')).isoformat(),
       public_control_bytes=COUNT+upstream.READ_BYTES,metadata_and_footer_bytes=COUNT,
       upstream_allowlisted_open_bytes=upstream.READ_BYTES,elapsed_seconds=monotonic()-started,
       rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,threads=[pa.cpu_count(),pa.io_thread_count()])
    with (H/'qa_result.json').open('x') as out:
        json.dump(data,out,ensure_ascii=False,indent=2);out.write('\n')
    print(json.dumps({k:data[k] for k in ('status','pid','public_control_bytes','rss_bytes','findings')},ensure_ascii=False))
    if data['status']=='QA_EXECUTION_ERROR':
        raise SystemExit(data['error'])
    assert data['public_control_bytes']<=BODY_CAP and data['rss_bytes']<=2**30


if __name__=='__main__':
    main()
