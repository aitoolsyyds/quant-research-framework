"""D92 full A66 pool ARY-only input binding. REAL is inactive without exact future receipt."""
import argparse
from bisect import bisect_right
from collections import Counter,defaultdict
from datetime import date,datetime,timedelta
from decimal import Decimal
from fractions import Fraction
import gzip
import hashlib
import json
import os
from pathlib import Path
import resource
import shutil
import sys
from types import FunctionType,ModuleType,SimpleNamespace
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq

H=Path(__file__).resolve().parent
B=H.parent
CTL=B.parents[1]/'中控/新中控接手_2026-12-01'
D60=B/'D_财报原生版本证据修复_v60'
D51=B/'D_财报非依赖通知解除修复_v51'
ORD='parquet_physical_ordinal'
TIME=pa.timestamp('us',tz='UTC')
CLOCK_SCHEMA=pa.schema([(ORD,pa.int64()),('research_assumed_available_at',TIME),('actual_published_at',TIME),
                        ('actual_available_at',TIME),('availability_model_status',pa.string())])
NY=ZoneInfo('America/New_York')


def require(ok,reason):
    if not ok:
        raise ValueError(reason)


def digest(data):
    return hashlib.sha256(data).hexdigest()


def raw_pin(p):
    body=p.read_bytes()
    return dict(path=str(p),bytes=len(body),sha256=digest(body)),body


def pinned(pin):
    path=Path(pin['path'])
    require(path.resolve()==path,'EXACT_PIN_PATH')
    now,body=raw_pin(path)
    require(now==pin,'PINNED_INPUT_CHANGED')
    return body


def module(p,name,plan):
    source=pinned(plan['frozen_code_entry_pins'][str(p)])
    m=ModuleType(name)
    m.__file__=str(p)
    exec(compile(source,str(p),'exec'),m.__dict__)
    return m


def stack(plan):
    bridge=module(D60/'bridge.py','_d92_D60_bridge',plan)
    saved=sys.modules.get('bridge')
    sys.modules['bridge']=bridge
    try:
        legacy=module(D60/'runner.py','_d92_D60_runner',plan)
    finally:
        if saved is None:sys.modules.pop('bridge',None)
        else:sys.modules['bridge']=saved
    with legacy.pure_source_loading():
        n=module(D60/'native_supply.py','_d92_D60_native_supply',plan)
        d51=module(D51/'adapter.py','_d92_D51_selector',plan)
    base=d51.base
    for card in plan['operator_cards']:
        sid=card['source_id']
        s=base.B36.SPECS[sid]
        u=base.UNITS[sid]
        require(list(s['dimensions'])==['ARY'] and u['source_version']==card['source_version']
                and u['project_version']==card['project_version'] and u['output_unit']==card['output_unit']
                and set(base.EFFECTIVE[sid])==set(card['effective_numeric_fields']),
                'EXACT_D60_ARY_VERSION_ROLE_DISAGREEMENT')
    return SimpleNamespace(native=n,d51=d51,bridge=bridge,legacy=legacy)


def clone(fn,**env):
    return FunctionType(fn.__code__,{**fn.__globals__,**env},fn.__name__,fn.__defaults__,fn.__closure__)


def rss():
    value=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return value if sys.platform=='darwin' else value*1024


def jsonline(value):
    def encode(x):
        if isinstance(x,(Decimal,Fraction,date)):
            return str(x)
        raise TypeError(type(x))
    return (json.dumps(value,ensure_ascii=False,default=encode,separators=(',',':'))+'\n').encode()


class PreparedReader:
    """Identical real/artificial bytes->same-buffer SHA->decode contract."""
    def __init__(self,pins,log,cap):
        self.pins={p['path']:p for p in pins}
        require(len(self.pins)==len(pins),'D92_DUPLICATE_PREPARED_PIN')
        self.seen=set()
        self.bytes=0
        self.log=log
        self.cap=cap

    def read(self,pin):
        name=pin['path']
        require(self.pins.get(name)==pin and name not in self.seen,'D92_EXACT_PREPARED_READ_ONCE')
        p=Path(name)
        st=p.stat()
        before=(st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns)
        require(p.resolve()==p and st.st_size==pin['bytes'] and self.bytes+st.st_size<=self.cap,
                'D92_PREPARED_SCOPE_OR_CAP')
        self.seen.add(name)
        self.log(dict(event='PREPARED_STARTED',path=name,bytes=st.st_size))
        with p.open('rb') as f:b=f.read(st.st_size)
        self.bytes+=len(b)
        got=digest(b)
        self.log(dict(event='PREPARED_RETURNED',path=name,bytes=len(b),sha256=got))
        st=p.stat()
        require(before==(st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns) and got==pin['sha256']
                and len(b)==pin['bytes'],'D92_FILE_CHANGED_OR_WRONG_HASH')
        return b


def reference_context(raw):
    obj=json.loads(gzip.decompress(raw))
    require(not obj['qualification_asserted'] and not obj['report_catalog_complete']
            and obj['origin']=='REFERENCE_SNAPSHOT_ONLY','D92_SNAPSHOT_SCOPE')
    days=tuple(date.fromisoformat(a) for a,t in obj['calendar'])
    clocks=tuple(datetime.fromisoformat(t) for a,t in obj['calendar'])
    require(days==tuple(sorted(set(days))) and all(d==t.date() and t.tzinfo for d,t in zip(days,clocks,strict=True)),
            'D92_REFERENCE_CLOCK_AXIS')
    mapped=defaultdict(list)
    unresolved=defaultdict(list)
    for n in obj['notices']['selected']:
        sid=n['snapshot_notice_native_id']
        if sid is None:
            continue
        loc='D55:NOTICE:'+str(n['source_csv_record_number'])
        try:d=date.fromisoformat(n['source_fields']['filing_date'])
        except (ValueError,TypeError):d=None
        i=bisect_right(days,d) if d else len(days)
        if i<len(days):
            mapped[sid].append(dict(native_id=sid,locator=loc,filing_day=d,available_at=clocks[i].isoformat()))
        else:
            unresolved[sid].append(dict(locator=loc,filing_day=d))
    return (days,clocks),mapped,unresolved


def wrap_notice_validation(native,unresolved):
    old=native.visible_field
    def visible(rows,field,unit,signal,selector,exact_notices=(),scope_notices=()):
        cell=old(rows,field,unit,signal,selector,exact_notices,scope_notices)
        if not rows or not cell['version_ordinals']:
            return cell
        ns=unresolved.get(rows[0]['target'],())
        ref={r['ordinal']:r for r in rows}
        filing=[ref[o]['filing'] for o in cell['version_ordinals']]
        cut=signal.astimezone(NY).date()
        affected=[n['locator'] for n in ns if n['filing_day'] is None or (
                  n['filing_day']<cut and any(d is None or d<n['filing_day'] for d in filing))]
        if not affected:
            return cell
        return dict(cell,value=None,state='HELD_UNKNOWN',reason='UNRESOLVED_NONRELIANCE_NOTICE_CLOCK',
                    notice_locators=sorted(set(cell['notice_locators'])|set(affected)),selection_clock=None)
    return SimpleNamespace(**(vars(native)|{'visible_field':visible}))


def report_quality_columns(numeric):
    base=('ticker','dimension','date','reportperiod','fiscalperiod')
    return [ORD]+[k for f in (*base,*numeric) for k in (f,'domain__'+f)]


def load_part(reader,part,numeric,targets,origin):
    r=part['files']
    raw=reader.read(r['keys'])
    keys=pq.read_table(pa.BufferReader(raw),columns=[ORD,'k0','k1','k2','k3',
                      'd90_selection_state','source_key_context_equal'],use_threads=False)
    ebuf=reader.read(r['report_context'])
    with gzip.GzipFile(fileobj=pa.BufferReader(ebuf),mode='rb') as z:
        evidence=[json.loads(line) for line in z]
    keyrows=keys.to_pylist()
    expected_axis=[a[ORD] for a in keyrows]
    require(len(evidence)==len(keyrows)==part['rows'] and expected_axis==sorted(set(expected_axis))
            and expected_axis==[e[ORD] for e in evidence],'D92_PREPARED_EVIDENCE_AXIS')
    picks=[]; kept=[]
    for ix,(k,e) in enumerate(zip(keyrows,evidence,strict=True)):
        require(not e['qualification_asserted'] and not e['report_catalog_complete'] and
                e['actual_published_at'] is e['actual_available_at'] is None and
                e['report_origin']==origin+'_TYPED_PREPARED_ONLY'
                and e['selection_state']==k['d90_selection_state'] and
                e['source_key_context_equal']==k['source_key_context_equal'],'D92_SCOPE_OR_ORIGIN_MISMATCH')
        if k['d90_selection_state']=='PRESERVED_ARQ':
            continue
        require(k['d90_selection_state'] in ('PRESERVED_ARY','PRESERVED_KEY_CONFLICT','PRESERVED_UNKNOWN_DIMENSION'),
                'D92_UNRECOGNIZED_PREPARED_DIMENSION_STATE')
        loc=e['source_key_locator']
        require(loc.get('part_id')==part['part_id'] and all(loc[a]==k[a] for a in ('k0','k1','k2','k3')),
                'D92_KEY_EVIDENCE_REPORT_LINEAGE')
        dec=e['decoded_native_id']
        can=e['candidate_native_states']
        # Keep the complete candidate set. Dropping off-axis claims could make an
        # unresolved security falsely appear to have a uniquely scoped identity.
        if dec not in targets and not any(c['requested_native_id'] in targets for c in can):
            continue
        if dec in targets and not any(c['requested_native_id']==dec for c in can):
            can=[*can,dict(requested_native_id=dec,relation_state='HELD_NATIVE_REPORT_ENTITY_SCOPE',
                    current_snapshot_ticker_match=False,snapshot_currency=None,snapshot_cik_candidate=None)]
        picks.append(ix)
        kept.append(dict(e,origin=origin,candidate_native_states=can))
    facts=['ticker','dimension','date','reportperiod','fiscalperiod','public_date','revision_state',
           'history_use_restriction','row_issue_mask','native_security_id','native_key_state','source_row_group','source_row_offset',ORD,*numeric]
    pick=pa.array(picks,type=pa.int64())
    tabs=[]
    for role,cols in (('facts',facts),('quality',report_quality_columns(numeric))):
        tab=pq.read_table(pa.BufferReader(reader.read(r[role])),columns=cols,use_threads=False)
        require(tab[ORD].to_pylist()==expected_axis,'D92_SOURCE_THREE_LANES_MATCH')
        tabs.append(tab.take(pick))
    require(all(tabs[0].schema.field(f).type==pa.decimal256(76,18) for f in numeric),'D92_EXACT_AMOUNT_BITS')
    clocks=pa.Table.from_pylist([{
        ORD:e[ORD],'research_assumed_available_at':datetime.fromisoformat(e['research_assumed_available_at'])
            if e['research_assumed_available_at'] else None,
        'actual_available_at':None,'actual_published_at':None,'availability_model_status':e['availability_model_status']}
        for e in kept],schema=CLOCK_SCHEMA)
    return (*tabs,clocks),kept


def load_pool(plan,reader,k,origin,cap):
    require(origin in ('ARTIFICIAL','REAL'),'EXACT_INTERNAL_INPUT_ORIGIN')
    targets=set(plan['targets'])
    sessions,mapped,unresolved=reference_context(reader.read(plan['reference_snapshot']))
    decision=datetime.fromisoformat(plan['decision_at'])
    report_index=defaultdict(dict)
    diagnostics=defaultdict(list)
    count=Counter()
    for part in plan['prepared_reads']['parts']:
        tables,ev=load_part(reader,part,plan['numeric_fields'],targets,origin)
        groups,diag=k.bridge.grouped_index(k.native,tables,ev,sessions,origin)
        for sid,reports in groups.items():
            if sid in targets:
                for (dim,rp),rows in reports.items():
                    if dim=='ARY':
                        report_index[sid].setdefault((dim,rp),[]).extend(rows)
        for sid,rows in diag.items():
            if sid in targets:
                diagnostics[sid].extend(rows)
        count.update(parts=1,selected=len(ev),physical_prepared_rows=part['rows'])
        require(rss()<=cap,'D92_NATIVE_INDEX_RSS_CAP')
    invalid={}
    for sid,rows in diagnostics.items():
        relevant=[]
        for r in rows:
            er=r['source_evidence']
            cc=er['candidate_native_states']
            same=r['decoded_native_id']==sid or (
                r['decoded_native_id'] is None and len(cc)==1 and cc[0]['current_snapshot_ticker_match'] is True)
            known=r['clock']<=decision if r['clock'] else (r['filing'] is None or r['filing']<=decision.date())
            if not same or not known or r['state']=='BOUND_CANDIDATE_CLOCKED':
                continue
            keys=k.native.report_keys(r['dim'],r['rp'],er,er['source_key_context_equal'])
            if not any(d=='ARY' for d,p in keys):
                relevant.append(r['ordinal'])
        if relevant:
            invalid[sid]=sorted(set(relevant))
    return SimpleNamespace(sessions=sessions,mapped=mapped,unresolved=unresolved,reports=report_index,
                           diagnostics=diagnostics,uncertain_report_axis=invalid,counts=dict(count))


def calculate_pool(plan,k,data,origin,commit):
    native=wrap_notice_validation(k.native,data.unresolved)
    u={f:k.d51.base.UNIT_FIELDS for f in plan['numeric_fields']}
    expected={(s,n,plan['period']) for s in plan['sources'] for n in plan['targets']}
    done=set()
    statuses=Counter()
    with k.legacy.pure_source_loading():
        for n in plan['targets']:
            req=[dict(source_id=s,security_id=n,period_id=plan['period'],signal_at=plan['decision_at'])
                 for s in plan['sources']]
            reports={n:data.reports.get(n,{})}
            diagnostics={n:data.diagnostics.get(n,[])}
            # D60's own branch selectors, result envelope, clock maxima and exact
            # formulas run on an already-partitioned copy of its original index.
            if n in data.uncertain_report_axis:
                reports[n]={}
            calculate=clone(k.bridge.calculate,grouped_index=lambda *_:(reports,diagnostics))
            rows,_=calculate(native,k.d51,None,(),data.sessions,req,u,origin=origin,complete_native_catalogs=(),
                             scope_notices=data.mapped.get(n,()),exact_notices=())
            for r in rows:
                key=r['source_id'],r['security_id'],r['period_id']
                require(key in expected and key not in done and r['origin']==origin,'D92_EXACT_UNIQUE_OUTPUT_KEY')
                done.add(key)
                if n in data.uncertain_report_axis:
                    require(r['state']=='HELD' and r['raw_exact'] is None,'D92_CANNOT_RESOLVE_UNSCOPED_CATALOG')
                    r['reason']='NATIVE_REPORT_AXIS_UNPROVED'
                    r['native_held_candidate_ordinals']=data.uncertain_report_axis[n]
                statuses[r['state']]+=1
            commit(n,rows)
    require(done==expected,'D92_FULL_POOL_COMPLETE_KEYS')
    return dict(statuses)


def official_shape(plan):
    require(plan['expected_keys']==len(plan['targets'])*len(plan['sources'])==72520
            and len(plan['targets'])==len(set(plan['targets']))==2590
            and len(plan['sources'])==len(set(plan['sources']))==28
            and plan['period']=='202012' and plan['decision_at']=='2021-01-04T21:00:01+00:00',
            'EXACT_A66_NEXT_SESSION_CLOSE_PLUS_ONE')
    require(len(plan['prepared_reads']['parts'])==177,'EXACT_D91_COMPLETE_PREPARED_PART_SET')


def write_json(path,obj):
    p=path.with_name(path.name+'.pending')
    with p.open('xb') as f:f.write(jsonline(obj));f.flush();os.fsync(f.fileno())
    p.rename(path)


def released(plan,args):
    q=args.release
    require(q is not None and q.parent==CTL and q.resolve()==q and args.release_sha256,
            'NO_D92_REAL_READ_WITHOUT_EXACT_FUTURE_RELEASE')
    pin,b=raw_pin(q)
    require(pin['sha256']==args.release_sha256,'D92_RELEASE_SHA')
    r=json.loads(b)
    expect=raw_pin(H/'execution_plan.json')[0]
    own=raw_pin(H/'delivery_manifest.json')[0]
    require(r['status']=='D92_EXACT_FULL_POOL_ARY28_CALCULATION_RELEASED'
         and r['execution_plan']==expect and r['D92_manifest']==own
         and r['D91_index']==plan['d91_index'] and r['expected_keys']==72520
         and r['effects'] is r['future_labels'] is r['original_source_reads'] is False
         and r['prepared_files']==709 and r['prepared_bytes']==plan['prepared_reads']['full_prepared_file_bytes']
         and r['caps']==plan['prospective_caps'],'D92_EXACT_FUTURE_INPUT_AND_OUTPUT_SCOPE')
    fm=json.loads(pinned(own))['members']
    for f in ('runner.py','artificial_result.json','execution_plan.json','sample_preregistration.json','transitive_public_controls.json'):
        require(raw_pin(H/f)[0]==fm[f],'D92_FROZEN_PRODUCER_MEMBER_DRIFT')
    trace=json.loads(pinned(fm['transitive_public_controls.json']))
    control=sum(p['bytes']*p['observed_opens'] for p in trace['observed_members'])
    for entry in trace['observed_members']:
        public={k:entry[k] for k in ('path','bytes','sha256')}
        pinned(public)
        control+=entry['bytes']
    require(control<plan['prospective_caps']['control_bytes'],'D92_PROSPECTIVE_PUBLIC_CONTROL_CAP')
    return pin


def real(plan,k,release):
    caps=plan['prospective_caps']
    out=H/'full202012_run_v1'
    require(not out.exists() and shutil.disk_usage(H).free>=caps['disk_reserve_bytes']+caps['output_bytes'],
            'D92_EXCLUSIVE_NEW_RUN_AND_RESERVE')
    pa.set_cpu_count(caps['threads']);pa.set_io_thread_count(caps['threads'])
    out.mkdir()
    allpins=[plan['reference_snapshot'],*(p for part in plan['prepared_reads']['parts'] for p in part['files'].values())]
    def check_resources():
        require(rss()<=caps['rss_bytes'] and sum(p.stat().st_size for p in out.iterdir() if p.is_file())<=caps['output_bytes'],
                'D92_RESOURCE_CAP')
    with (out/'read_ledger.jsonl').open('xb') as log:
        def event(r):
            log.write(jsonline(r));log.flush()
        reader=PreparedReader(allpins,event,plan['prepared_reads']['full_prepared_file_bytes'])
        event(dict(event='D92_REAL_START',pid=os.getpid(),release=release,definition_count=28,pool=2590))
        print('D92_REAL_START',os.getpid(),flush=True)
        try:
            d=load_pool(plan,reader,k,'REAL',caps['rss_bytes'])
            require(len(reader.seen)==709 and reader.bytes==plan['prepared_reads']['full_prepared_file_bytes'],
                    'EXACT_709_PREPARED_CONSUMPTION')
            write_json(out/'premath.json',dict(status='PREPARED_POOL_BEFORE_FORMULA',counts=d.counts,
                target_count=len(plan['targets']),source_count=28,qualified_keys=72520,
                unknown_report_axis=d.uncertain_report_axis,complete_native_catalogs=0,
                original_prepared_sources_reopened=0,exact_sample=raw_pin(H/'sample_preregistration.json')[0]))
            writers={}
            paths={}
            try:
                def commit(sid,rows):
                    j=int(sid.split(':')[1])%64
                    if j not in writers:
                        tmp=out/f'bucket{j:02d}.jsonl.gz.pending'
                        fp=tmp.open('xb')
                        writers[j]=(fp,gzip.GzipFile(filename='',mode='wb',compresslevel=4,fileobj=fp,mtime=0))
                        paths[j]=tmp
                    fp,gz=writers[j]
                    for r in rows:gz.write(jsonline(r))
                    gz.flush();fp.flush()
                    check_resources()
                status=calculate_pool(plan,k,d,'REAL',commit)
            finally:
                for fp,gz in writers.values():
                    gz.close();fp.flush();os.fsync(fp.fileno());fp.close()
            for p in paths.values():
                p.rename(p.with_suffix(''))
            result=dict(status='D92_FORMAL_FIRST_MONTH_ARY28_REAL_OUTPUT_PENDING_QA',states=status,
                      actual_keys=sum(status.values()),prepared_objects=len(reader.seen),
                      prepared_bytes=reader.bytes,original_data_reopens=0,effect_calls=0,
                      peak_rss_bytes=rss(),parts=[raw_pin(p.with_suffix(''))[0] for p in paths.values()])
            write_json(out/'result.json',result)
            check_resources()
            event(dict(event='D92_COMPLETE',keys=result['actual_keys']))
        except BaseException as e:
            event(dict(event='D92_FAILED_RETAINED',error=repr(e),prepared_opened=len(reader.seen),
                       prepared_bytes_returned=reader.bytes,auto_retry=False))
            raise


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--execute',action='store_true')
    ap.add_argument('--release',type=Path)
    ap.add_argument('--release-sha256')
    a=ap.parse_args()
    plan=json.loads((H/'execution_plan.json').read_bytes())
    official_shape(plan)
    if a.execute:
        release=released(plan,a)
        real(plan,stack(plan),release)
    else:
        from test_public import go
        go(plan,stack(plan))


if __name__=='__main__':
    main()
