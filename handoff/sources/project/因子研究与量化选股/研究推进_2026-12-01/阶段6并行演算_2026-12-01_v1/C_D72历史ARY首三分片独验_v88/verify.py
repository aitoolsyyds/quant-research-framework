"""Independent one-pass first-three G5 input QA. Limit physical I/O to D71 column chunks."""
from collections import Counter
from datetime import date
from decimal import Decimal
from hashlib import sha256
from importlib.util import module_from_spec,spec_from_file_location
import io
import json
import os
from pathlib import Path
import resource
import shutil
import sys
import time
import traceback
import zipfile

for env in ('OPENBLAS_NUM_THREADS','OMP_NUM_THREADS','VECLIB_MAXIMUM_THREADS','MKL_NUM_THREADS','POLARS_MAX_THREADS','NUMEXPR_NUM_THREADS'):
    os.environ[env]='2'
import pyarrow as pa
import pyarrow.parquet as pq
from selection import disposition,ORD

H=Path(__file__).resolve().parent
N=H.parent
BOARD=N.parents[1]
D72=N/'D_历史ARY首三分片输入_v72'
D71=N/'D_历史ARY二十二页脚补齐_v71'
D68=N/'D_历史收入研发ARY共享准备_v68'
D57=N/'D_财报四锚点事实质量物化_v57'
PIN72='abe3ee2145e99df547d9e6cda537842c252525ece5eece799e2fb754d7fd96ee'
PIN71='9dae3cdaad643a18a39e7869b2e2833fdc409d442d128ea3fd511ae1bb5bb631'
PLAN='a5077ac11b4b05034579b0e02fb2a86e9e1288d88ecddaf0c7fb7eb4d188c405'
D57_PIN='f6fac6d4d92129e6c04b89969397e92f48151f667a7435bec8d7730927143515'
IDS=('7715ade76f1440b8babf9c5af0355f60','11ea14b083414b04965b1512ce6369a2','3752117c7dd64a09bd40b1d8109bb275')
LANES=('facts','quality','keys')
NUM=('revenue','revenueusd','rnd')
MIB=2**20
CAP=dict(body=2435646,owned_footer=1127108,prepared=8*MIB,decodedArrow=128*MIB,
         control=64*MIB,output=32*MIB,rss=1024*MIB,disk=8*1024*MIB)
OUT=dict(checks={},part_results={},differences={},caps=CAP)
USED=Counter()
LEDGER={}
SOURCE={}
RAW_OPEN=None
DIRECT_OPEN=None
METER=None
pa.set_cpu_count(2)
pa.set_io_thread_count(2)


def sha(b):return sha256(b).hexdigest()


def current(p):
    s=p.stat()
    return [s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns]


def rss():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)


def check(k,ok,e=None,*,fatal=True):
    OUT['checks'][k]=dict(pass_=bool(ok),evidence=e)
    if not ok and fatal:
        raise AssertionError(k)


def audit(event,args):
    if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):return
    path=Path(os.fsdecode(args[0])).resolve()
    if not path.is_relative_to(BOARD) or path.is_relative_to(H) or '.venv' in path.parts or '.venv-qlib' in path.parts:
        return
    if args[2]&(os.O_WRONLY|os.O_RDWR|os.O_CREAT|os.O_TRUNC):
        OUT.setdefault('denied',[]).append(str(path))
        raise RuntimeError('write outside C88')
    if path==DIRECT_OPEN:return
    if path==RAW_OPEN and str(path) in SOURCE:
        e=SOURCE[str(path)]
        e['actual_opens']+=1
        if e['actual_opens']!=1:raise RuntimeError('reopen typed body')
        return
    OUT.setdefault('denied',[]).append(str(path))
    raise RuntimeError('outside C88 physical whitelist')


def own(pin,kind='control'):
    global DIRECT_OPEN
    p=Path(pin['path'])
    given=current(p)
    if (p.resolve()!=p or str(p) in LEDGER or str(p) in SOURCE or
        'bytes' in pin and pin['bytes']!=given[2] or 'mtime_ns' in pin and pin['mtime_ns']!=given[3]):
        raise ValueError('invalid or repeated local input '+p.name)
    if USED[kind]+given[2]>CAP[kind]:raise ValueError('local input cap '+kind)
    entry=dict(path=str(p),kind=kind,opens=0,bytes=0)
    LEDGER[str(p)]=entry
    DIRECT_OPEN=p
    try:
        with p.open('rb') as f:
            entry['opens']=1
            b=f.read(given[2]+1)
    finally:
        DIRECT_OPEN=None
    entry.update(bytes=len(b),sha256=sha(b))
    USED[kind]+=len(b)
    if len(b)!=given[2] or current(p)!=given or entry['sha256']!=pin['sha256']:
        raise ValueError('local input SHA changed '+p.name)
    return b


def known(p,digest,size=None):
    return own(dict(path=str(p),sha256=digest,**({} if size is None else {'bytes':size})))


def json_save(p,value):
    body=(json.dumps(value,ensure_ascii=False,indent=2,default=str)+'\n').encode()
    if USED['output']+len(body)>CAP['output']:raise ValueError('local output cap')
    with p.open('xb') as f:f.write(body)
    USED['output']+=len(body)


def track_arrow(t):
    USED['decodedArrow']+=t.nbytes
    if USED['decodedArrow']>CAP['decodedArrow'] or rss()>CAP['rss']:
        raise ValueError('decoded data or RSS cap')
    return t


def preflight():
    check('local_free_reserve',shutil.disk_usage(H).free>=CAP['disk'])
    d72=json.loads(known(D72/'delivery_manifest.json',PIN72,8266))
    d71=json.loads(known(D71/'delivery_manifest.json',PIN71,3132))
    pre=json.loads(own(d72['members']['preflight.json']))
    manifest_plan=next(x for x in d71['linked_outputs'] if x['path'].endswith('/projection_completed.json'))
    check('D71_D72_completed_scope_pins',manifest_plan['sha256']==PLAN and
          pre['release']['completed_sha256']==PLAN and tuple(pre['release']['part_ids'])==IDS
          and pre['release']['rows_per_lane']==39343 and pre['release']['body_cap']==CAP['body'])
    plan=json.loads(own(manifest_plan))
    spec=json.loads(own(plan['exact_G5_spec']))
    units={x['name']:x for x in spec['fields'] if x['name'] in NUM}
    bases={'revenue':'NATIVE_REPORTING_CURRENCY_NOT_ROW_CERTIFIED','revenueusd':'USD',
           'rnd':'NATIVE_REPORTING_CURRENCY_NOT_ROW_CERTIFIED'}
    check('frozen_typed_units_and_scale0_USD_native_distinct',set(units)==set(NUM) and
        all(units[x]['scale_power10']==0 and units[x]['decimal_precision']==76 and units[x]['decimal_scale']==18
            and units[x]['currency_basis']==bases[x] for x in NUM))
    parts={r['part_id']:r for r in plan['source_parts'] if r['part_id'] in IDS}
    check('exact_3_existing_parts_not_other174',set(parts)==set(IDS) and len(plan['source_parts'])==177
          and sum(x['rows'] for x in parts.values())==39343)
    authorized=[]
    for pid in IDS:
        p=parts[pid]
        for lane in LANES:
            v=p['roles'][lane]
            source=v['source']
            path=Path(source['path'])
            spans=[(g['rg'],*s) for g in v['groups'] for s in g['spans']]
            if path.resolve()!=path or current(path)!=source['identity'] or path.parent.name!=pid or len(spans)!=len(set(spans)):
                raise ValueError('typed projection physical preflight')
            if any(x[1]<4 or x[2]<=0 or x[1]+x[2]>source['bytes'] for x in spans):
                raise ValueError('range outside file')
            SOURCE[str(path)]=dict(path=str(path),part_id=pid,lane=lane,actual_opens=0,
                      stat_before=source['identity'],planned_pages=len(spans),planned_bytes=sum(x[2] for x in spans))
            authorized.extend(spans)
    check('exact_nine_physical_pins_and_315_pages_under_cap',
          len(SOURCE)==9 and len(authorized)==315 and sum(x[2] for x in authorized)==CAP['body'])
    links={x['path']:x for x in d72['linked_outputs']}
    check('exact_D72_created_outputs',len(links)==17 and
          sum(x['bytes'] for x in links.values())==201806 and not d72['formula_effects_released'])
    footers={v['metadata']['local']['path']:v['metadata']['local']
             for p in parts.values() for v in p['roles'].values()}
    check('exact_known_footer_containers',len(footers)==3 and sum(x['bytes'] for x in footers.values())==CAP['owned_footer']
          and footers==pre['footer_cache_stat_pins'])
    return plan['columns'],parts,links,footers


class Footers:
    def __init__(self,pins):
        self.data={key:own(pin,'owned_footer') for key,pin in pins.items()}
        self.archives={}
    def metadata(self,tag):
        path=tag['local']['path']
        if tag['mode']=='KEY_PACK':
            packed=self.data[path][tag['offset']:tag['offset']+tag['bytes']]
        elif tag['mode']=='CACHED_ZIP_FOOTER':
            if path not in self.archives:
                self.archives[path]=zipfile.ZipFile(io.BytesIO(self.data[path]))
            packed=self.archives[path].read(tag['member'])
        elif tag['mode']=='A45_CACHED_FOOTER':
            packed=self.data[path]
        else:
            raise ValueError('original footer path forbidden')
        if len(packed)!=tag['bytes'] or sha(packed)!=tag['sha256']:
            raise ValueError('cached footer content mismatch')
        return pq.read_metadata(pa.BufferReader(packed))


def load_d57():
    b=known(D57/'materialize.py',D57_PIN)
    spec=spec_from_file_location('_c88_frozen_d57_page_reader',D57/'materialize.py')
    m=module_from_spec(spec)
    sys.modules[spec.name]=m
    exec(compile(b,str(D57/'materialize.py'),'exec'),vars(m))
    m.BODY_CAP=CAP['body']
    return m


def page_plan(item,columns,metadata):
    names=[metadata.schema.column(j).name for j in range(metadata.num_columns)]
    if set(columns)-set(names):raise ValueError('missing named source column')
    order=[names.index(n) for n in columns]
    for g in item['groups']:
        rg=metadata.row_group(g['rg'])
        actual=[]
        for j in order:
            col=rg.column(j)
            start=min(x for x in (col.dictionary_page_offset,col.data_page_offset) if x is not None and x>0)
            actual.append([start,col.total_compressed_size,col.total_uncompressed_size])
        if rg.num_rows!=g['rows'] or actual!=g['spans']:
            raise ValueError('independent cached physical spans differ')
    return item['groups']


def read_projection(d57, lane, item, columns, md, groups, meter):
    global RAW_OPEN
    pin=item['source']
    path=Path(pin['path'])
    ledger=SOURCE[str(path)]
    if current(path)!=pin['identity']:
        raise ValueError('typed source stat drift before open')
    RAW_OPEN=path
    try:
        raw=d57.SelectedPages(path,{'source_pin':pin,'kind':lane},meter)
    finally:
        RAW_OPEN=None
    with raw:
        s=os.fstat(raw.src.fileno())
        if [s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns]!=pin['identity']:
            raise ValueError('opened bytes have different identity')
        tables=[]
        with pq.ParquetFile(pa.PythonFile(raw,mode='r'),metadata=md,pre_buffer=False) as f:
            for g in groups:
                raw.rg=g['rg']
                raw.remaining={(pos,n) for pos,n,_ in g['spans']}
                t=track_arrow(f.read_row_group(g['rg'],columns=columns,use_threads=False).select(columns))
                start,stop=g['ordinal']
                if raw.remaining or len(t)!=g['rows'] or t[ORD].type!=pa.int64() or t[ORD].to_pylist()!=list(range(start,stop+1)):
                    raise ValueError('projected group missing pages or ordinals')
                tables.append(t)
    ledger['stat_after']=current(path)
    if ledger['stat_after']!=pin['identity']:
        raise ValueError('typed source stat drift after open')
    return pa.concat_tables(tables)


def prepared(bind):
    raw=own(bind,'prepared')
    if bind['path'].endswith('.json'):
        return json.loads(raw)
    t=track_arrow(pq.ParquetFile(pa.BufferReader(raw),pre_buffer=False).read(use_threads=False))
    LEDGER[bind['path']].update(decodes=1,rows=len(t),decoded_arrow=t.nbytes)
    return t


def compare_tables(pid,lane,source,output):
    dif={}
    if not source.schema.equals(output.schema,check_metadata=False):
        dif['field_types_or_order']=True
    if len(source)!=len(output):
        dif['row_count']=[len(source),len(output)]
    checked=0
    for n in source.column_names:
        if n not in output.column_names:
            continue
        a,b=source[n].to_pylist(),output[n].to_pylist()
        mismatches=[]
        invalid=0
        for j,(u,v) in enumerate(zip(a,b)):
            same=u==v and (not isinstance(u,Decimal) or isinstance(v,Decimal) and u.as_tuple()==v.as_tuple())
            if not same:
                invalid+=1
                if len(mismatches)<6:mismatches.append(j)
        if invalid:
            dif[n]={'differences':invalid,'example_retained_positions':mismatches}
        checked+=min(len(a),len(b))
    OUT['differences'][pid+':'+lane]=dif
    check(pid+':'+lane+':all_expected_typed_cells',not dif,
          {'rows':len(source),'columns':len(source.column_names),'cells':checked},fatal=False)
    return checked


def main(run):
    global METER
    columns,parts,links,fps=preflight()
    d57=load_d57()
    footers=Footers(fps)
    # Rebuild named physical column ranges from all nine cached metadata records before any source open.
    bounds={}
    for pid in IDS:
        for lane,item in parts[pid]['roles'].items():
            md=footers.metadata(item['metadata'])
            bounds[pid,lane]=(md,page_plan(item,columns[lane],md))
    check('all_cached_footers_and_physical_pages_validated_before_source',
          USED['owned_footer']==CAP['owned_footer'] and len(bounds)==9
          and sum(x['actual_opens'] for x in SOURCE.values())==0)
    meter=METER=d57.Meter()
    selected={}
    total_cells=0
    raw_axis=set()
    row_class=Counter()
    for pid in IDS:
        started=time.monotonic()
        src={}
        for lane in LANES:
            m,g=bounds[pid,lane]
            src[lane]=read_projection(d57,lane,parts[pid]['roles'][lane],columns[lane],m,g,meter)
        f,q,k=(src[x] for x in LANES)
        lo,hi=parts[pid]['ordinal']
        ids=f[ORD].to_pylist()
        check(pid+':full_physical_axis_three_lanes',
              ids==q[ORD].to_pylist()==k[ORD].to_pylist()==list(range(lo,hi+1)) and not raw_axis.intersection(ids))
        raw_axis.update(ids)
        selection=[]
        kept_state=[]
        agree_state=[]
        counts=Counter()
        for i,(r,s,t) in enumerate(zip(f.to_pylist(),q.to_pylist(),k.to_pylist(),strict=True)):
            cls,agree=disposition(r,s,t)
            counts[cls]+=1
            if cls.startswith('PRESERVED'):
                selection.append(i)
                kept_state.append(cls)
                agree_state.append(agree)
        row_class.update(counts)
        idx=pa.array(selection,pa.int64())
        keep={lane:tab.take(idx) for lane,tab in src.items()}
        keep['keys']=keep['keys'].append_column('d68_selection_state',pa.array(kept_state,pa.string()))
        keep['keys']=keep['keys'].append_column('source_key_context_equal',pa.array(agree_state,pa.bool_()))
        selected[pid]=(keep,counts)
        print(f'C88 source part {IDS.index(pid)+1} rows {len(f)} retained {len(selection)} bytes {meter.body}',flush=True)
        OUT['part_results'][pid]=dict(physical_rows_per_lane=len(f),retained=len(selection),selection_counts=counts,
                               own_selection_elapsed_seconds=time.monotonic()-started)
    check('exact_physical_IO_once_before_any_comparison_outputs',
          meter.body==CAP['body'] and len(meter.pages)==315 and len(raw_axis)==39343
          and all(v['actual_opens']==1 for v in SOURCE.values()) and not meter.footers)
    planned_read={k:(v['planned_pages'],v['planned_bytes']) for k,v in SOURCE.items()}
    actual_read={k:(sum(p[0]==k for p in meter.pages),sum(p[4] for p in meter.pages if p[0]==k)) for k in SOURCE}
    check('source_pages_and_bytes_align_with_each_lane',actual_read==planned_read)
    check('retained_and_dropped_exact_scope',sum(v for k,v in row_class.items() if k.startswith('PRESERVED'))==2209
          and sum(row_class.values())==39343)
    json_save(H/f'{run}_independent_scope_before_comparison.json',dict(status='ALL_3_EXPECTED_BEFORE_D72_BODY',
      per_part=OUT['part_results'],total_selection_counts=row_class,all_planned_source_chunks_consumed=True))
    products={path:prepared(p) for path,p in links.items()}
    small_by_name={Path(k).name:v for k,v in products.items() if k.endswith('.json') and Path(k).name!='part_commit.json'}
    authority=small_by_name['run_binding.json']
    check('producer_source_scope_final_receipt_bound',
          authority['completed_sha256']==PLAN and tuple(authority['part_ids'])==IDS
          and any(v.get('new_exact_columns_bytes')==CAP['body'] and v.get('actual_source_page_reads')==315
              and v.get('source_footer_body_reads')==0 for v in small_by_name.values()))
    all_types={}
    all_candidate_binding_states=Counter()
    total_null=Counter()
    for pid,(tables,expected_counts) in selected.items():
        comp_path=next(path for path in links if Path(path).parent.name==pid and Path(path).name=='part_commit.json')
        c=products[comp_path]
        check(pid+':independent_selection_reason_counts_equal_commit',c['status']=='COMPLETE_INPUT_TAPE'
              and c['part_id']==pid and c['counts']==expected_counts)
        expected_facts=tables['facts']
        expected_keys=tables['keys']
        actual={}
        for lane in LANES:
            p=c['files'][lane]
            t=products[p['path']]
            check(pid+':'+lane+':commit_bijection_pin',Path(p['path']).parent.name==pid
                  and all(links[p['path']][k]==p[k] for k in ('bytes','sha256')) and len(t)==p['rows'])
            actual[lane]=t
            total_cells+=compare_tables(pid,lane,tables[lane],t)
        check(pid+':final_ordinal_and_historical_context_null_not_invented',
              actual['keys'][ORD].to_pylist()==actual['quality'][ORD].to_pylist()==actual['facts'][ORD].to_pylist()
              and 'actual_published_at' not in actual['facts'].schema.names
              and 'actual_available_at' not in actual['facts'].schema.names)
        check(pid+':all_three_amounts_precise_Decimal256_76_18',all(
            expected_facts[n].type==actual['facts'][n].type==pa.decimal256(76,18) for n in NUM))
        breakdown={}
        for n in NUM:
            vals=actual['facts'][n].to_pylist()
            parses=actual['quality'][n].to_pylist()
            domains=actual['quality']['domain__'+n].to_pylist()
            breakdown[n]=dict(null_count=vals.count(None),quality_parse=Counter(parses),quality_domain=Counter(domains),
                numeric_zero_count=sum(v==0 for v in vals if v is not None),
                decimal_with_nonzero_fraction=sum(v!=v.to_integral_value() for v in vals if v is not None))
            total_null[n]+=vals.count(None)
        all_types[pid]=breakdown
        all_candidate_binding_states.update(actual['facts']['native_key_state'].to_pylist())
        check(pid+':no_ARY_key_claim_shortcuts',len(expected_keys)==len(actual['keys']) and
            len(kept_unique:=set(actual['keys'][ORD].to_pylist()))==len(expected_keys))
    OUT.update(summary=dict(raw_physical_rows=len(raw_axis),raw_three_lanes_rows=len(raw_axis)*3,
        exact_value_and_metadata_cells=total_cells,selection_counts=row_class,retained_rows=2209,
        native_snapshot_binding_states=all_candidate_binding_states,retained_numeric_nulls=total_null,
        exported_history_formula_or_actual_intraday_verified=False),money_by_part=all_types)
    check('all_linked_output_bodies_once_verified',
          len([l for l in LEDGER.values() if l['kind']=='prepared'])==17 and USED['prepared']==201806
          and all(LEDGER[p]['opens']==1 and LEDGER[p]['sha256']==v['sha256'] for p,v in links.items()))
    check('post_source_range_scope_budget',len(SOURCE)==9 and len(meter.pages)==315 and meter.body==2435646
        and meter.footer_bytes==0 and USED['owned_footer']==1127108)


if __name__=='__main__':
    run=sys.argv[1] if len(sys.argv)>1 else 'run1'
    if not run.isalnum() or (H/f'{run}_result.json').exists():raise ValueError('unique run ID')
    t0=time.monotonic()
    print(f'C88 START PID {os.getpid()}',flush=True)
    sys.addaudithook(audit)
    code=1
    try:
        main(run)
        code=0 if all(v['pass_'] for v in OUT['checks'].values()) else 2
    except BaseException as e:
        OUT['exception']=repr(e)
        traceback.print_exc()
    finally:
        if rss()>CAP['rss']:code=2
        OUT.update(pid=os.getpid(),exit=code,elapsed_seconds=time.monotonic()-t0,peak_rss_bytes=rss(),
            source_ledger=SOURCE,source_page_ledger=[] if METER is None else METER.pages,
            original_source_body_bytes=0 if METER is None else METER.body,
            original_source_footer_bytes=0 if METER is None else METER.footer_bytes,
            local_ledger=LEDGER,resources=dict(USED),threads=2,
            other_174_original_body_opens=0,formula_calls=0,efficacy=0)
        json_save(H/f'{run}_result.json',OUT)
        print(f'C88 END PID {os.getpid()} exit {code} checks {len(OUT["checks"])} raw_bytes {OUT["original_source_body_bytes"]} RSS {rss()}',flush=True)
    sys.exit(code)
