"""Actual independent artificial Parquet projection QA."""
from collections import Counter
from copy import deepcopy
from datetime import date, datetime, timezone
from hashlib import sha256
from pathlib import Path
import json
import math
import os
import resource
import sys
import time
import traceback
import types

import pyarrow as pa
import pyarrow.parquet as pq

H=Path(__file__).resolve().parent
N=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1')
BOARD=N.parents[1]
A=N/'A_首批61共享行情投影_v61'
G=N.parent/'阶段5顺序数据验收/G2_既有行情注册适配_v1'
A60=N/'A_试点网格与物理读集_v60'
CONTROL=[]
CHECKS=[]
IO={}
ACCEPTED=set()
OPENS=[]
COLS=('ticker','date','permaticker','source_row_id','field_issue_mask','lastupdated','available_at','high','low','close','closeadj','closeunadj','volume')
CLOCK='2021-06-09T21:00:00Z'
BOUNDS=dict(footer=2**20,body=2**20,decoded=100,selected=100)


def audit(event,args):
    if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):
        return
    p=Path(os.fsdecode(args[0])).absolute()
    if p.is_relative_to(H):
        if p.suffix=='.parquet' and args[2]&os.O_ACCMODE==os.O_RDONLY:
            OPENS.append(str(p))
        return
    if p.is_relative_to(BOARD) and p not in ACCEPTED:
        raise RuntimeError('UNDECLARED_PROJECT_READ:'+str(p))


def digest(raw):return sha256(raw).hexdigest()


def control(path,expected,size=None):
    ACCEPTED.add(path)
    st=path.stat()
    if sum(x['bytes'] for x in CONTROL)+st.st_size>64*2**20:
        raise ValueError('CONTROL_CAP')
    raw=path.read_bytes()
    if digest(raw)!=expected or size is not None and len(raw)!=size:
        raise ValueError('PIN_DRIFT:'+str(path))
    CONTROL.append(dict(path=str(path),bytes=len(raw),sha256=expected))
    return raw


def freeze(path,expected):
    return json.loads(control(path,expected))


def member(manifest,name):
    return next(r for r in manifest['files'] if r.get('relative_path',r.get('path'))==name)


def load(path,pin):
    m=types.ModuleType(path.stem)
    m.__file__=str(path)
    exec(compile(control(path,pin['sha256'],pin.get('bytes')),str(path),'exec'),vars(m))
    return m


def check(name,ok,evidence=None):
    CHECKS.append(dict(name=name,passed=bool(ok),evidence=evidence))


def dt(clock):
    return datetime.fromisoformat(clock.replace('Z','+00:00')) if clock else None


def fixture(path,bucket,records):
    columns={k:[] for k in (*COLS,'unplanned_open_canary')}
    fields=COLS[-6:]
    for i,(pid,d,ordinal,mask,clock,overrides) in enumerate(records):
        default=dict(high=14.0,low=8.0,close=11.0,closeadj=12.0,closeunadj=21.0,volume=300.0)
        default.update(overrides)
        line=dict(ticker=f'PUBLIC_{pid}',date=date.fromisoformat(d),permaticker=pid,
                  source_row_id=ordinal,field_issue_mask=mask,lastupdated=date(2021,6,15),available_at=dt(clock),
                  unplanned_open_canary=90000+i,**default)
        for k,v in line.items():columns[k].append(v)
    schema={k:pa.float64() for k in fields}
    schema.update(field_issue_mask=pa.uint16(),available_at=pa.timestamp('ns','UTC'),permaticker=pa.int64(),source_row_id=pa.int64())
    table=pa.table({k:pa.array(v,type=schema.get(k)) for k,v in columns.items()})
    pq.write_table(table,path,row_group_size=3,use_dictionary=False,compression='zstd')
    st=path.stat()
    md=pq.read_metadata(path)
    groups={}
    excluded=[]
    for i in range(md.num_row_groups):
        g=md.row_group(i)
        chunks={}
        for j in range(g.num_columns):
            c=g.column(j)
            r=dict(column=c.path_in_schema,offset=c.data_page_offset,compressed_bytes=c.total_compressed_size)
            if c.path_in_schema not in COLS:excluded.append(r)
            else:chunks[c.path_in_schema]=r
        groups[i]={'row_group':i,'rows':g.num_rows,'chunks':[chunks[k] for k in COLS]}
    return dict(path=str(path),kind='typed',bucket=bucket,bytes=st.st_size,mtime_ns=st.st_mtime_ns,rows=len(records),row_groups=md.num_row_groups),groups,excluded


def verify():
    sys.addaudithook(audit)
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    am=freeze(A/'delivery_manifest.json','dc0ba1484fbbf896a01f6ba972fa9fce5cfa0670a3e87defd541fdd0c1efda5e')
    check('A61_manifest_11_member_sizes',len(am['files'])==11 and all((A/r['path']).stat().st_size==r['bytes'] for r in am['files']))
    a63=N/'A_共享投影完成状态修复_v63'
    rm=freeze(a63/'delivery_manifest.json','be6c39466e6b30a6796139085baaadd3195e7ffcc1792b805134ab4375beca4f')
    ACCEPTED.add(A/'projection.py')
    m=load(a63/'projection.py',member(rm,'projection.py'))
    legacy=load(G/'legacy_stocks.py',{'sha256':'af4afce82773ddd106e4a821c215342ef8d65b713de5b70cad4bf2d69920c633'})
    ranges=load(N/'A_四ID决策资格单RG投影_v34/project.py',{'sha256':'d8f98a41919badd8addb47a4933b9c0c8b39bf5dde25c462888330546e87b17a'})
    dm=freeze(G/'source_descriptor.json','4672ac12721d4ec08c5e04e5870fd3b1472fb27685adbbcd0c389ed114257674')
    a60=freeze(A60/'delivery_manifest.json','b0f702a1a4e3abaefb7bbf1fb92f97636079e403f3570c5c3155e7ad5c6dcda5')
    ap=member(a60,'first61_exact_price_readset.json')
    plan_real=json.loads(control(A60/ap['relative_path'],ap['sha256'],ap['bytes']))
    supplement=A60/'metadata_skip_addendum_v1'
    proof_manifest=freeze(supplement/'delivery_manifest.json','06062d8245ec7af365b4e74da2828b8d85deea685d3e2863268477a5394d383e')
    pp=member(proof_manifest,'metadata_scope_proof.json')
    proof=json.loads(control(supplement/pp['relative_path'],pp['sha256'],pp['bytes']))
    ar=member(am,'future_input_binding.json')
    prior=json.loads(control(A/ar['path'],ar['sha256'],ar['bytes']))['planned_parts']
    bound=m.bind_a60_plan(plan_real,dm,proof,prior)
    check('15_archived_SHA_bindings_metadata_only',bound==prior and len(bound)==15)
    wrong=deepcopy(proof)
    wrong['overlay_actual_native_scope'].append(proof['selected_native_ids'][0])
    try:m.bind_a60_plan(plan_real,dm,wrong,prior)
    except ValueError as e:check('overlap_overlay_exclusion_rejected','outside its proved native scope' in str(e))
    else:check('overlap_overlay_exclusion_rejected',False)
    check('exact_13_columns',m.COLUMNS==COLS)

    past='2021-06-09T20:30:00Z'
    later='2021-06-10T20:30:00Z'
    d1,d2,d3,d4='2021-06-01','2021-06-02','2021-06-03','2021-06-04'
    a,ga,xa=fixture(H/'bucket_05.parquet',5,[
       (69,d1,0,0,past,{}),(69,d2,7,128,past,{'volume':0.0}),(197,d2,11,0,past,{}),
       (69,d2,13,0,past,{'close':999.0}),(69,d3,15,0,past,{}),(69,d4,16,0,past,{}),
       (69,d3,22,32,later,{'closeadj':None}),(69,d4,39,256,None,{'close':-1.0}),(197,d4,41,0,past,{})])
    b,gb,xb=fixture(H/'bucket_07.parquet',7,[
       (71,d1,42,0,past,{}),(71,d2,51,0,past,{'closeadj':float('nan')}),(199,d2,52,0,past,{}),
       (71,d3,58,0,past,{'volume':-2.0}),(71,d4,59,512,past,{}),(199,d4,60,0,past,{})])
    plan={'logical_columns':list(COLS),'input_range':[d1,d4],'physical_parts':[
      {'source':a,'selected_native_ids':[69],'row_groups':[ga[0],ga[2]]},
      {'source':b,'selected_native_ids':[71],'row_groups':[gb[0],gb[1]]}]}
    desc=deepcopy(dm)
    desc['parts']=[a,b]
    desc['source'].update(source_rows=70,source_snapshot_id='PUBLIC_C62_SNAPSHOT',source_file_id='PUBLIC_C62_FILE',source_path='PUBLIC_C62_ORIGINAL')
    desc['source_row_group_prefix']=[0,10,30,48,70]
    # Synthetic no-op markers are never opened; importing the module does not construct the reader.
    desc['overlay_identity']=str(H/'forbidden_overlay.parquet')
    desc['preunit_candidates']=str(H/'forbidden_preunit.parquet')

    def query(candidate,ids=(69,71),batch_size=2,**kw):
        ledger=kw.pop('ledger',{})
        return m.iter_projection(candidate,kw.pop('descriptor',desc),legacy,ranges,native_ids=ids,start=d2,end=d4,
                 model_id=desc['availability_model_id'],as_of=CLOCK,limits=BOUNDS,ledger=ledger,batch_size=batch_size,**kw)

    def consume(name,candidate=plan,ids=(69,71),batch_size=2):
        ledger={}
        start=len(OPENS)
        batches=list(query(candidate,ids,batch_size,ledger=ledger))
        IO[name]={'opens':OPENS[start:],'ledger':ledger}
        return pa.Table.from_batches(batches) if batches else None

    one=consume('batch_1',batch_size=1)
    wide=consume('batch_8',batch_size=8)
    def exact(table):
        return [dict(r,closeadj='NaN' if isinstance(r['closeadj'],float) and math.isnan(r['closeadj']) else r['closeadj']) for r in table.to_pylist()]
    check('different_batch_sizes_same_values',one.schema==wide.schema and exact(one)==exact(wide))
    combined=pa.concat_tables([consume('native_69',ids=(69,)),consume('native_71',ids=(71,))])
    check('native_partition_same_values',exact(one)==exact(combined))
    check('empty_ID_zero_open',consume('empty_id',ids=()) is None and not IO['empty_id']['opens'] and IO['empty_id']['ledger']['complete'])
    empty=deepcopy(plan)
    for entry in empty['physical_parts']:entry['row_groups']=[]
    check('empty_RG_zero_open',consume('empty_rg',empty) is None and not IO['empty_rg']['opens'] and IO['empty_rg']['ledger']['complete'])
    rows={r['source_row_id']:r for r in one.to_pylist()}
    expected={7:(69,0,7),22:(69,1,12),39:(69,2,9),51:(71,3,3),58:(71,3,10),59:(71,3,11)}
    located={o:(r['native_security_id'],r['source_row_group'],r['source_row_offset']) for o,r in rows.items()}
    check('native_date_filter_and_original_RG_locator',located==expected and all(r['parquet_physical_ordinal']==o and r['security_id']==f"SHARADAR:{r['native_security_id']}" and r['source_file_id']=='PUBLIC_C62_FILE' for o,r in rows.items()),located)
    check('true_availability_and_assumed_clock_separate',all(r['published_at'] is None and r['available_at'] is None for r in rows.values()) and one.schema.field('published_at').type==pa.timestamp('ns','UTC') and one.schema.field('available_at').type==pa.timestamp('ns','UTC') and
          [(rows[i]['assumed_available_at'],rows[i]['assumed_ready_by_request']) for i in (7,22,39)]==[(dt(past),True),(dt(later),False),(None,None)])
    check('late_and_unknown_not_ready_for_use',rows[22]['high_usable_by_request'] is False and rows[39]['high_usable_by_request'] is False and rows[39]['assumed_ready_by_request'] is None)
    check('mask_and_raw_domains_independent',
          [rows[o]['field_issue_mask'] for o in (7,22,39,51,58,59)]==[128,32,256,0,0,512]
          and rows[7]['volume']==0 and rows[7]['volume_usable_by_request'] is True
          and rows[7]['high_purpose_quality_ready'] is False and rows[7]['close_purpose_quality_ready'] is True
          and rows[22]['closeadj'] is None and rows[22]['closeadj_domain_ready'] is None
          and rows[39]['close']==-1.0 and rows[39]['close_domain_ready'] is False
          and math.isnan(rows[51]['closeadj']) and rows[51]['closeadj_domain_ready'] is False
          and rows[58]['volume']==-2.0 and rows[58]['volume_domain_ready'] is False
          and rows[59]['volume_purpose_quality_ready'] is False)
    check('no_ordinary_or_publication_inference',all(r['native_key_state']=='EXACT_SNAPSHOT_JOIN' and r['ordinary_observation_ready'] is None for r in rows.values()))

    for name in ('batch_1','batch_8','native_69','native_71'):
        receipt=IO[name]
        ledger=receipt['ledger']
        expected_groups={a['path']:[ga[0],ga[2]],b['path']:[gb[0],gb[1]]}
        expected_files=[a['path'],b['path']] if name.startswith('batch') else [a['path'] if name=='native_69' else b['path']]
        check(name+'_one_open_per_selected_file',receipt['opens']==expected_files,receipt['opens'])
        for f in ledger['files']:
            groups=expected_groups[f['path']]
            exact_rg=[x['row_group'] for x in groups]==[x['row_group'] for x in f['row_groups']]
            check(name+'_RGs_and_columns_'+Path(f['path']).name,exact_rg and all(x['columns']==list(COLS) and x['calls']==1 and x['decoded_rows']==3 for x in f['row_groups']))
            # Verify exact on-disk byte coverage as disjoint byte intervals, independent of A34's guard.
            spans=[(c['offset'],c['offset']+c['compressed_bytes'])for x in groups for c in x['chunks']]
            got=[(x['offset'],x['offset']+x['bytes'])for x in f['reads']if x['phase']=='BODY']
            by_byte=lambda pairs:Counter(i for lo,hi in pairs for i in range(lo,hi))
            check(name+'_no_prefetch_or_repeat_'+Path(f['path']).name,by_byte(got)==by_byte(spans))
    def reject(name,candidate,descriptor,word):
        ledger={}
        start=len(OPENS)
        try:list(query(candidate,ledger=ledger,descriptor=descriptor))
        except ValueError as ex:check(name,word in str(ex) and not ledger.get('complete'),str(ex))
        else:check(name,False)
        IO[name]={'opens':OPENS[start:],'ledger':ledger}
    wrong=deepcopy(plan);wrong['physical_parts'][0]['row_groups'][0]['chunks'][0]['offset']+=1
    reject('footer_range_drift',wrong,desc,'Typed footer column-range drift')
    check('footer_drift_without_BODY_read',IO['footer_range_drift']['ledger']['counts']['body']==0)
    wrong=deepcopy(plan);wd=deepcopy(desc)
    wrong['physical_parts'][0]['source']['mtime_ns']-=1;wd['parts'][0]['mtime_ns']-=1
    reject('bound_stat_drift',wrong,wd,'Typed part stat drift')
    check('stat_drift_before_open',not IO['bound_stat_drift']['opens'])

    def cancel(name,ledger):
        start=len(OPENS)
        it=query(plan,ledger=ledger,batch_size=1)
        next(it)
        it.close()
        IO[name]={'opens':OPENS[start:],'ledger':deepcopy(ledger)}
        check(name,not ledger.get('complete',False),{'complete':ledger.get('complete'),'selected':ledger['counts']['selected']})
    cancel('aborted_fresh_ledger_not_complete',{})
    cancel('aborted_reused_ledger_not_complete',deepcopy(IO['batch_1']['ledger']))
    shared={'complete':True,'empty_selection':True}
    unstarted=query(plan,ledger=shared,batch_size=1)
    check('A63_synchronous_reset_before_next',shared.get('complete') is False and 'empty_selection' not in shared and bool(shared.get('run_id')))
    unstarted.close()
    check('A63_unstarted_closed_never_complete',shared.get('complete') is False)
    older=query(plan,ledger=shared,batch_size=1)
    next(older)
    old_id=shared['run_id']
    newer=query(plan,ledger=shared,batch_size=2)
    list(newer)
    new_id=shared['run_id']
    older.close()
    check('A63_old_stream_cannot_publish_over_new_success',old_id!=new_id and shared['run_id']==new_id and shared.get('complete') is True)
    return {'fixture_rows':a['rows']+b['rows'],'selected_rows':len(rows),'filesystem_stat_only_real':True,
            'fresh_archive_body_sha':False,'real_body_reads':0,'overlay_body_reads':0,'labels_reads':0,'math_calls':0}


if __name__=='__main__':
    start=time.monotonic()
    print(json.dumps({'stage':'START','pid':os.getpid()}),flush=True)
    summary={}
    try:
        summary=verify()
    except Exception:
        summary['exception']=traceback.format_exc()
    rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
    failures=[x['name'] for x in CHECKS if not x['passed']]
    code=2 if failures or 'exception' in summary or rss>1024**3 else 0
    result={**summary,'status':'ISSUES' if code else 'PASS_ARTIFICIAL_ONLY','native_exit':code,'pid':os.getpid(),
            'checks':len(CHECKS),'failures':failures,'rss_peak_bytes':rss,'elapsed_s':time.monotonic()-start,
            'control_bytes':sum(r['bytes']for r in CONTROL)}
    for name,body in [('result',result),('checks',CHECKS),('read_ledger',{'control':CONTROL,'runs':IO,'all_observed_artificial_parquet_read_opens':OPENS})]:
        with (H/(os.environ.get('C62_ATTEMPT','')+name+'.json')).open('x')as f:json.dump(body,f,ensure_ascii=False,indent=2,default=str)
    print(json.dumps(result,ensure_ascii=False),flush=True)
    sys.exit(code)
