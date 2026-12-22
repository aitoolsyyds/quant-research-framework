"""Artificial bounded I/O and transaction checks for frozen B55_1."""
from collections import Counter
from copy import deepcopy
from datetime import date
from hashlib import sha256
from importlib import util
import json
import math
import os
from pathlib import Path
import resource
import struct
import sys
from time import monotonic
import traceback
from types import ModuleType

import pyarrow as pa
import pyarrow.parquet as pq

HERE=Path(__file__).resolve().parent
ROOT=HERE.parent
PROJECT=ROOT.parents[1]
B55=ROOT/'B_PRICE265_open窄表物化_v55'
NEW=ROOT/'B_PRICE265_open窄表恢复候选_v55_1'
PINS={B55:'94cb1fd7287deb72ad58285779f1767aba51a4871318ab431068fffe2e15700e',
      NEW:'72ea9c0131907342390eeb8dc2d27297685c6153f70921aa011469bf2707e8f5'}
ATTEMPT=os.environ.get('C72_ATTEMPT','')
OLD_BYTES=6_131_734
LIMIT=16*2**20
SOURCE_COLS=('open','source_row_id','permaticker','date')
CACHE_COLS=('native_security_id','date','source_row_id')
CHECKS,READS,DETAILS={},[],{}
ALLOWED={p/'delivery_manifest.json' for p in PINS}
CONTROL=0
A,B,C=41007,42003,43009


def observe(event,args):
    global CONTROL
    if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):return
    p=Path(os.fsdecode(args[0])).resolve()
    if not p.is_relative_to(PROJECT) or p.is_relative_to(HERE):return
    if p not in ALLOWED or p.suffix not in {'.py','.json','.diff'}:
        raise RuntimeError('C72_UNLISTED_PROJECT_OPEN:'+str(p))
    size=p.stat().st_size
    if CONTROL+size>32*2**20:raise ValueError('C72_CONTROL_CAP')
    CONTROL+=size
    READS.append(dict(path=str(p),bytes=size))


def digest(b):return sha256(b).hexdigest()


def mark(name,ok,evidence=None):
    CHECKS[name]=dict(ok=bool(ok),evidence=evidence)


def bound(path,sha,n=None):
    ALLOWED.add(path)
    b=path.read_bytes()
    assert (n is None or n==len(b)) and digest(b)==sha,path
    return b


def pinread(root,files,name):
    ref=files[name]
    return bound(root/name,ref['sha256'],ref['bytes'])


def bootstrap():
    sys.addaudithook(observe)
    maps={root:{r['relative_path']:r for r in json.loads(bound(root/'delivery_manifest.json',sha))['files']}
          for root,sha in PINS.items()}
    mark('candidate_11_controls_and_fixture_member_stats', len(maps[NEW])==11 and all(
        (NEW/name).stat().st_size==r['bytes'] for name,r in maps[NEW].items()))
    raw=pinread(NEW,maps[NEW],'project_open.py')
    old=pinread(B55,maps[B55],'project_open.py')
    prior=json.loads(pinread(B55,maps[B55],'failure.json'))
    mark('previous_native_attempt_read_only_6131734_footer_bytes',
         prior['counters']==dict(source_footer=0,source_body=0,cache_physical=OLD_BYTES,decoded_cache_keys=0,decoded=0)
         and not prior['ledger']['complete'] and 'TypeError' in prior['error'],
         {'pid':prior['pid'],'run_id':prior['run_id'],'left_bytes':LIMIT-OLD_BYTES})
    path=NEW/'project_open.py'
    spec=util.spec_from_file_location('c72_b55_1',path)
    m=util.module_from_spec(spec)
    exec(compile(raw,str(path),'exec'),vars(m))
    ALLOWED.update({m.B54/'delivery_manifest.json',m.B54/'open_projection_plan.json',
        m.B51/'delivery_manifest.json',m.B51/'prepared_input_v1/input_manifest.json',
        m.B51/'prepared_input_v1/completion.json',m.A34})
    public_dir=HERE/(ATTEMPT+'public_checks')
    public_dir.mkdir()
    rec=m.Records(public_dir)
    try:a34,plan,parent=m.bind_public(rec)
    finally:rec.log.close()
    mark('real_B51_control_only_declares_integer_1314_rg_46114_rows',
         m.declared_cache_groups(parent)==1314 and parent['row_counts']['selected']==46114
         and sum(r['compressed_bytes'] for f in plan['files'] for r in f['row_groups'])==78_581_244)
    DETAILS.update(candidate_sha256=digest(raw),old_sha256=digest(old),public_control_manifest_count=len(rec.control))
    return m,a34,raw


def d(i):return date(2024,3,i)


def physical(md,group,columns):
    rg=md.row_group(group)
    cols={rg.column(i).path_in_schema:rg.column(i) for i in range(rg.num_columns)}
    slots=[]
    for name in columns:
        c=cols[name]
        lo=min(x for x in (c.dictionary_page_offset,c.data_page_offset) if x is not None and x>0)
        slots.append(dict(column=name,offset=lo,compressed_bytes=c.total_compressed_size))
    return slots


def span(rows):
    out=[]
    for a,b in sorted(rows):
        if out and out[-1][1]==a:out[-1]=(out[-1][0],b)
        else:
            assert not out or out[-1][1]<=a
            out.append((a,b))
    return out


def fixtures(m,run):
    nan=struct.unpack('>d',bytes.fromhex('7ff800000000012d'))[0]
    rows=[
       (A,d(21),851,123.),(C,d(4),852,127.),(B,d(1),853,255.),
       (A,d(3),854,71.),(C,d(8),855,83.),(B,d(27),856,69.),
       (A,d(8),857,None),(A,d(12),858,nan),(B,d(11),859,54.875),
       (B,d(16),860,-0.0),(B,d(29),861,972.),(C,d(6),862,772.),
    ]
    source=run/'artificial_typed.parquet'
    cache=run/'artificial_cache.parquet'
    tab=pa.table(dict(open=pa.array([r[3] for r in rows],type=pa.float64()),
         close_witness=banned(range(12)),date=pa.array([r[1] for r in rows],type=pa.date32()),
         source_row_id=[r[2] for r in rows],volume_witness=banned(range(12,24)),
         permaticker=[r[0] for r in rows]))
    pq.write_table(tab,source,row_group_size=3,compression='zstd')
    pseudo=tab.select(['permaticker','close_witness','date','source_row_id']).rename_columns(
                      ['native_security_id','close_witness','date','source_row_id'])
    pq.write_table(pseudo,cache,row_group_size=4,compression='zstd')
    source_meta = pq.read_metadata(source)
    cache_meta = pq.read_metadata(cache)
    st=source.stat()
    groups=[dict(row_group=g,rows=3,chunks=physical(source_meta,g,SOURCE_COLS),usable_native_ids=[A,B]) for g in (0,2,3)]
    plan=dict(files=[dict(source=dict(path=str(source),rows=12,row_groups=4,bytes=st.st_size,mtime_ns=st.st_mtime_ns),
                         row_groups=groups)],source_input_ranges={str(A):[d(8).isoformat(),d(12).isoformat()],
                                                                  str(B):[d(9).isoformat(),d(16).isoformat()]})
    parent=dict(parquet=dict(bytes=cache.stat().st_size),row_counts=dict(selected=12),parquet_output_row_groups=3)
    expect={(A,d(8)):857,(A,d(12)):858,(B,d(11)):859,(B,d(16)):860}
    return source,cache,source_meta,cache_meta,plan,parent,expect


def banned(vals):return [f'ARTIFICIAL WITNESS {i}'*7 for i in vals]


def counters(prior=0):
    return dict(source_footer=0,source_body=0,cache_physical=prior,decoded_cache_keys=0,decoded=0)


def logs(folder):
    return [json.loads(line) for line in (folder/'range_ledger.jsonl').read_text().splitlines()]


def compare_read_spans(events,kind,md,groups,columns):
    rgs=[(r['rg'],r['columns']) for r in events if r['event']=='row_group' and r['kind']==kind]
    bytes_by_rg={}
    for group in groups:
        chunks=physical(md,group,columns)
        allowed=span((r['offset'],r['offset']+r['compressed_bytes']) for r in chunks)
        events_for_rg=[x for x in events if x['event']=='read' and x['kind']==kind and x['phase']=='BODY' and x['rg']==group]
        found=span((x['offset'],x['offset']+x['bytes']) for x in events_for_rg)
        if found!=allowed:return False,{'rg':group,'observed':found,'expected':allowed}
        bytes_by_rg[group]=sum(x['bytes'] for x in events_for_rg)
    return rgs==[(rg,list(columns)) for rg in groups],bytes_by_rg


def physical_tests(m,a34,run,cache,source_meta,cache_meta,plan,parent,expected):
    bounds={int(k):tuple(map(date.fromisoformat,v)) for k,v in plan['source_input_ranges'].items()}
    stage=run/'component'
    stage.mkdir()
    rec=m.Records(stage)
    n=counters()
    wire=dict(run_id='c72-artificial-stage',complete=False)
    try:
        received=m.cache_keys(a34,cache,parent,bounds,rec,n)
        mark('cache_projects_integer_footer_and_exact_per_native_keys', received==expected)
        table=m.source_project(a34,plan,bounds,received,rec,n,wire)
    finally:rec.log.close()
    literal=[
        (A,d(8),857,None),(A,d(12),858,'7ff800000000012d'),
        (B,d(11),859,'404b700000000000'),(B,d(16),860,'8000000000000000')]
    wanted=[(pid,day,o,val) for pid,day,o,val in literal]
    def hexfloat(v):return None if v is None else struct.pack('>d',v).hex()
    actual=[(r['permaticker'],r['date'],r['source_row_id'],hexfloat(r['open'])) for r in table.to_pylist()]
    mark('exact_physical_ordinals_early_late_bounds_NULL_NaN_signed_zero',actual==wanted
         and table.schema==m.OPEN_SCHEMA and wire==dict(run_id='c72-artificial-stage',complete=True,selected=4),
         {'rows':[(pid,day.isoformat(),o,x) for pid,day,o,x in actual]})
    ev=logs(stage)
    for kind,md,rg,columns in (('source',source_meta,(0,2,3),SOURCE_COLS),('cache',cache_meta,(0,1,2),CACHE_COLS)):
        ok,evidence=compare_read_spans(ev,kind,md,rg,columns)
        mark(kind+'_exact_selected_column_bytes_and_each_planned_RG_once',ok,evidence)
    empty=[x['selected_rows'] for x in ev if x['event']=='selection' and x['rg']==0]
    mark('empty_selected_RG_does_not_stop_or_add_rows',empty==[0] and n['decoded']==9
         and len(table)==4 and all(not (x.get('kind')=='source' and x.get('rg')==1) for x in ev))
    mark('physical_one_open_per_artificial_cache_and_source',Counter(x['kind'] for x in ev if x['event']=='file_start')
         ==Counter(cache=1,source=1))
    # Single-failure cases use a fresh fixture output directory. Numeric source
    # bytes never get remapped into the real open plan.
    for i,(case,mutate,key,reason) in enumerate([
        ('wrong_ordinal',plan,expected|{(A,d(8)):999},'SOURCE_NOT_EXACT_B51_NEEDED_KEY'),
        ('empty_plan_with_required_keys',{'files':[]},expected,'EXACT_B51_NEEDED_KEYS_NOT_EXHAUSTED'),
        ('empty_actual_and_declared_set',{'files':[]},{},'Must pass at least one table'),
    ]):
        path=run/f'expected_failure_{i}'
        path.mkdir()
        r=m.Records(path)
        c=counters()
        ledger=dict(run_id='c72-artificial-negative-'+case,complete=True)
        error=None
        try:m.source_project(a34,mutate,bounds,key,r,c,ledger)
        except (ValueError,pa.ArrowInvalid) as exc:error=f'{type(exc).__name__}: {exc}'
        finally:r.log.close()
        mark(case+'_has_no_completion',error is not None and reason in error and ledger['complete'] is False
             and not (path/'prepared_open_v1').exists() and (i==0 or c['source_footer']==c['source_body']==0),
             {'actual_exception':error,'counters':c})
    for raw in (True,[],0,'3',-1):
        try:m.declared_cache_groups(dict(parquet_output_row_groups=raw))
        except ValueError as exc:ok=str(exc)=='B51_CACHE_ROW_GROUP_COUNT_CONTROL_SCHEMA'
        else:ok=False
        mark('row_group_count_rejects_'+repr(raw),ok)

    normal=n['cache_physical']
    prior_cap=m.CAP['cache_physical']
    for label,cap in [('exact_room',OLD_BYTES+normal),('one_byte_short',OLD_BYTES+normal-1)]:
        path=run/f'artificial_budget_{label}';path.mkdir()
        r=m.Records(path);batch=counters(OLD_BYTES)
        m.CAP['cache_physical']=cap
        err=None
        try:loaded=m.cache_keys(a34,cache,parent,bounds,r,batch)
        except ValueError as exc:err=str(exc)
        finally:m.CAP['cache_physical']=prior_cap;r.log.close()
        ok=(batch['cache_physical']==cap and loaded==expected and err is None) if label=='exact_room' else (
           err=='PRE_READ_BYTE_CAP:BODY' and batch['cache_physical']<=cap)
        mark('cache_meter_honors_carried_budget_'+label,ok,dict(start=OLD_BYTES,cap=cap,
              newly_read=batch['cache_physical']-OLD_BYTES,error=err))

    # A false count with correct types must stop after footer, before any keys.
    p=run/'wrong_cache_rg_count';p.mkdir()
    r=m.Records(p);cap=counters();caught=None
    try:m.cache_keys(a34,cache,dict(parent,parquet_output_row_groups=2),bounds,r,cap)
    except ValueError as exc:caught=str(exc)
    finally:r.log.close()
    mark('different_integer_footer_count_stops_before_key_pages',caught=='B51_CACHE_FOOTER_SHAPE'
         and cap['cache_physical']>0 and not any(x.get('phase')=='BODY' for x in logs(p)),cap)
    DETAILS['component_physical_io']=n
    return table


def exercised_main(m,a34,run,source,cache,plan,parent,raw,baseline):
    text=raw.decode()
    gate="counters['source_body']==78_581_244"
    origin="receipt=dict(state='EXHAUSTED_SUCCESS',origin='REAL'"
    need=sum(c['compressed_bytes'] for f in plan['files'] for g in f['row_groups'] for c in g['chunks'])
    assert text.count(gate)==text.count(origin)==1
    adapted=text.replace(gate,f"counters['source_body']=={need}").replace(origin,origin.replace("'REAL'","'ARTIFICIAL_C72'"))
    art=ModuleType('c72_artificial_cli_lifecycle')
    art.__file__=str(m.__file__)
    exec(compile(adapted,str(m.__file__),'exec'),vars(art))
    art.CAP=dict(art.CAP,decoded=9)
    child=run/'artificial_parent'
    (child/'prepared_input_v1').mkdir(parents=True)
    (child/'prepared_input_v1/observed_prices.parquet').write_bytes(cache.read_bytes())
    art.B51=child
    art.bind_public=lambda rec:(a34,plan,parent)

    class ReadCarry:
        def __init__(self,real):
            self.real=real
            self.start=None
        def __call__(self,a34,path,parent,bounds,rec,count):
            self.start=count['cache_physical']
            return self.real(a34,path,parent,bounds,rec,count)
    carry=ReadCarry(art.cache_keys)
    art.cache_keys=carry

    def shell(label,selected_plan):
        out=run/label;out.mkdir()
        art.H=out
        art.bind_public=lambda rec:(a34,selected_plan,parent)
        try:return out,art.main(),None
        except ValueError as exc:return out,None,str(exc)

    stage,result,err=shell('adapted_main_success',plan)
    submit=stage/'prepared_open_v1'
    finish=json.loads((submit/'completion.json').read_bytes())
    start=json.loads((stage/'started.json').read_bytes())
    content=(submit/'open_observed.parquet').read_bytes()
    loaded=pq.read_table(pa.BufferReader(content),use_threads=False)
    mark('successful_lifecycle_single_current_run_and_readback',
         err is None and json.loads(m.encode(result))==finish and finish['projection_run_id']==start['run_id']
         and finish['origin']=='ARTIFICIAL_C72' and finish['state']=='EXHAUSTED_SUCCESS'
         and finish['open_parquet_sha256']==digest(content) and m.open_digest(loaded)==m.open_digest(baseline)
         and not (stage/'uncommitted').exists() and not (stage/'failure.json').exists(),
         {'run_id':start['run_id'],'typed_keys':len(loaded),'open_content_sha256':finish['open_content_sha256']})
    prior_seen=carry.start
    wrong=deepcopy(plan)
    wrong['files'][0]['row_groups'][-1]['chunks'][0]['offset']+=1
    bad,_,err=shell('adapted_main_failed_source',wrong)
    failed=json.loads((bad/'failure.json').read_bytes())
    mark('exception_after_started_never_commits_completion_and_uses_same_run',
         err=='FROZEN_ROW_GROUP_LAYOUT_DRIFT'
         and failed['run_id']==json.loads((bad/'started.json').read_bytes())['run_id']
         and failed['run_id']!=start['run_id']
         and failed['ledger']['complete'] is False and not (bad/'prepared_open_v1').exists()
         and not (bad/'uncommitted/completion.json').exists(),
         {'run_id':failed['run_id'],'exception':err})
    mark('post_completion_reentry_is_refused_without_new_commit',
         _reentry(art,stage,start['run_id']))
    # Expected recovery requirement. Candidate documents the carry as future
    # work; this check explicitly records the missing wiring in its own CLI.
    mark('candidate_CLI_carries_previous_footer_budget_on_its_own',
         prior_seen==OLD_BYTES,{'observed_inbound_prior_bytes':prior_seen,'required_for_recovery':OLD_BYTES,
                              'allowed_future_cache_bytes':LIMIT-OLD_BYTES,
                              'interpretation':'B55_1 recovery candidate does not initialize carry; helpers accept it'})
    DETAILS['synthetic_main_contract_changes']=['replace exact real source compressed-byte target with fixture total',
       'use ARTIFICIAL_C72 receipt origin','fixture-only output, input locations and binding','fixture decoded row cap']


def _reentry(module,stage,run_id):
    module.H=stage
    try:module.main()
    except ValueError as exc:return str(exc)=='B55_ALREADY_STARTED_PRESERVE_AND_DIAGNOSE' and json.loads(
         (stage/'started.json').read_bytes())['run_id']==run_id
    return False


def main():
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    m,a34,raw=bootstrap()
    run=HERE/(ATTEMPT+'trial_artificial')
    run.mkdir()
    source,cache,smd,cmd,plan,parent,expected=fixtures(m,run)
    table=physical_tests(m,a34,run,cache,smd,cmd,plan,parent,expected)
    exercised_main(m,a34,run,source,cache,plan,parent,raw,table)
    DETAILS.update(artificial_result_rows=len(table),published_real_quote_bytes=0,
                   real_B51_value_reads=0,real_factor_calculations=0,labels_or_effects=0)


def write(n,value):
    with (HERE/(ATTEMPT+n)).open('x') as f:json.dump(value,f,indent=2,ensure_ascii=False,allow_nan=False)


if __name__=='__main__':
    t=monotonic()
    print(json.dumps(dict(stage='C72_STARTED',pid=os.getpid())),flush=True)
    try:main()
    except Exception:DETAILS['exception']=traceback.format_exc()
    rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
    failed=[name for name,e in CHECKS.items() if not e['ok']]
    code=2 if failed or 'exception' in DETAILS or rss>512*2**20 else 0
    result=dict(status='ISSUES' if code else 'PASS_LIMITED_ARTIFICIAL',pid=os.getpid(),exit=code,
                checks=len(CHECKS),failures=failed,wall_s=monotonic()-t,peak_rss_bytes=rss,control_bytes=CONTROL,details=DETAILS)
    write('result.json',result);write('checks.json',CHECKS);write('read_ledger.json',READS)
    print(json.dumps(result,ensure_ascii=False),flush=True)
    sys.exit(code)
