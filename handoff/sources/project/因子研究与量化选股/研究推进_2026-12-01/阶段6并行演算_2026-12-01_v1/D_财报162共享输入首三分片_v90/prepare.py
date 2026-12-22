"""Input-only, exact first-three-part FISCAL162 typed preparation."""
import argparse
import ast
from bisect import bisect_right
from collections import Counter, defaultdict
import csv
from datetime import date, datetime, timezone
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import re
import resource
import shutil
import sys
import time
from types import SimpleNamespace
import zipfile

import pyarrow as pa
import pyarrow.parquet as pq

H=Path(__file__).resolve().parent
B=H.parent
D89=B/'D_财报162正式计算扩展排程_v89'
CTL=B.parents[1]/'中控/新中控接手_2026-12-01'
TOKEN=CTL/'D90财报162共享输入首三分片准备放行_v1.json'
TOKEN_SHA='687381cddde6c0e41f2dd751032ff3afb1f62fb70fed44b9296e5dc95030584c'
D89_SHA='57f054f90446f8c654d6f11fcab0ab2a3dd1dda309695da76666e20e4a9342e5'
ORD='parquet_physical_ordinal'
ROLES=('facts','quality','keys')
AR={'ARY','ARQ'}
OTHER={'ART','MRY','MRQ','MRT'}
MIB=1<<20


def require(ok, message):
    if not ok:
        raise ValueError(message)


def stat(p):
    x=Path(p).stat()
    return [x.st_dev,x.st_ino,x.st_size,x.st_mtime_ns]


def sha(b):
    return hashlib.sha256(b).hexdigest()


def rss():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)


def control(path,ledger,pin=None):
    p=Path(path)
    prior=stat(p)
    require(p.resolve()==p and sum(x['bytes'] for x in ledger)+prior[2]<=32*MIB,'CONTROL_PATH_OR_CAP')
    if pin:
        require(pin['path']==str(p) and prior[2]==pin['bytes'] and
                ('mtime_ns' not in pin or prior[3]==pin['mtime_ns']), 'CONTROL_PIN_STAT')
    with p.open('rb') as f:
        raw=f.read(prior[2]+1)
    h=sha(raw)
    ledger.append(dict(path=str(p),bytes=len(raw),sha256=h))
    require(stat(p)==prior and len(raw)==prior[2] and (not pin or h==pin['sha256']),'CONTROL_PIN_BYTES')
    return raw


def install_json(path,item):
    payload=(json.dumps(item,ensure_ascii=False,separators=(',',':'))+'\n').encode()
    tmp=path.with_name(path.name+'.pending')
    with tmp.open('xb') as f:
        f.write(payload);f.flush();os.fsync(f.fileno())
    os.replace(tmp,path)


def hash_file(path):
    with path.open('rb') as f:
        h=hashlib.file_digest(f,'sha256').hexdigest()
    return dict(path=str(path),bytes=path.stat().st_size,sha256=h)


def library(raw,path,names,env):
    tree=ast.parse(raw,filename=str(path))
    defs=[n for n in tree.body if isinstance(n,(ast.ClassDef,ast.FunctionDef)) and n.name in names]
    require({n.name for n in defs}==set(names),'REUSE_FROZEN_PUBLIC_FUNCTION_SET')
    exec(compile(ast.Module(body=defs,type_ignores=[]),str(path),'exec'),env)
    return SimpleNamespace(**{n:env[n] for n in names})


def obtain_code(plan,ledger,caps):
    pins={p['path']:p for p in plan['reuse_code_pins']}
    paths=[B/'D_财报四锚点事实质量物化_v57/materialize.py',
           B/'D_历史收入研发ARY共享准备_v68/prepare_history.py',
           B/'D_财报四锚点真实键恢复_v55/run_keys_v2.py']

    d55_manifest=B/'D_财报四锚点真实键恢复_v55/delivery_manifest.json'
    dm=control(d55_manifest,ledger)
    require(sha(dm)=='7fa6d69c0540e5be5bad2e9efc5a905a33d55a7819f64933bfda79ee70b5ba23','D55_FROZEN_MANIFEST')
    entries=json.loads(dm)['files']
    selected=next(p for p in entries if Path(p['path']).name=='run_keys_v2.py')
    pins[str(paths[2])]=dict(selected,path=str(paths[2]))
    d57=library(control(paths[0],ledger,pins[str(paths[0])]),paths[0],
        ('SelectedPages','calendar','next_model','lex','identity_report'),
        dict(io=io,csv=csv,gzip=gzip,date=date,datetime=datetime,timezone=timezone,bisect_right=bisect_right,
             need=require,ORD=ORD,BODY_CAP=caps['typed_body_bytes']))
    d68=library(control(paths[1],ledger,pins[str(paths[1])]),paths[1],
        ('FooterInputs','scan_projection','commit_part','jsondump'),
        dict(ORD=ORD,Path=Path,MAX_RSS=caps['rss_cap'],bounded_control=control,sha=sha,io=io,zipfile=zipfile,
             require=require,stat_pin=checked_stat,st=stat,os=os,rss=rss,json=json))
    d55=library(control(paths[2],ledger,pins[str(paths[2])]),paths[2],
        ('rows','token_list','identity','notice_candidates'),
        dict(csv=csv,io=io,re=re,need=require,defaultdict=defaultdict))
    return d57,d68,d55


def checked_stat(path,pin):
    actual=stat(path)
    require(actual[2:]==[pin['bytes'],pin['mtime_ns']],'SOURCE_STAT_DRIFT')
    return actual


def preflight(token,ledger):
    require(token==TOKEN and token.resolve()==token,'EXACT_CONTROLLER_TOKEN_PATH')
    raw=control(token,ledger)
    require(sha(raw)==TOKEN_SHA,'CONTROLLER_RELEASE_SHA')
    cap=json.loads(raw)
    require(cap['status']=='D90_FIRST3_SHARED_FISCAL_PREPARATION_IMPLEMENT_AND_EXECUTE'
            and Path(cap['output_directory'])==H and cap['shared_union_columns_once'] is True
            and cap['retained_original_ordinals'] is cap['remaining174_not_released'] is True
            and cap['formula_calls'] is cap['effects'] is False and cap['threads']==2,'RELEASE_SCOPE')
    raw=control(D89/'delivery_manifest.json',ledger)
    require(sha(raw)==D89_SHA,'EXACT_D89_VERSION')
    manifest=json.loads(raw)['members']
    op=manifest['first_batch_plan.json']
    require(op['path']==cap['plan_path'] and op['sha256']==cap['plan_sha256'],'RELEASE_PLAN_BINDING')
    plan=json.loads(control(Path(op['path']),ledger,op))
    pp=manifest['shared_physical_ceiling.json']
    full=json.loads(control(Path(pp['path']),ledger,pp))
    parts=full['parts'][:3]
    refs=full['exact_existing_reference_pins']
    require([p['part_id'] for p in parts]==cap['part_ids']==plan['phases'][1]['first_three_exact_part_ids']
            and len(full['parts'])==177 and len(refs)==3,'EXACT_THREE_OF_177')
    n=sum(g[1] for p in parts for x in p['roles'].values() for q in x['groups'] for g in q['spans'])
    m=sum(r['bytes'] for r in refs)
    require((n,m,n+m)==(cap['typed_body_bytes'],cap['references_once_bytes'],cap['total_input_bytes'])
            ==(16738848,14687360,31426208),'EXACT_BODY_AND_REFERENCES')
    require({r:len(col) for r,col in full['columns'].items()}==dict(keys=5,facts=46,quality=75),'EXACT_COLUMNS')
    numeric=[name for name in full['columns']['facts'] if 'domain__'+name in full['columns']['quality']
             and name not in ('ticker','dimension','calendardate','date','reportperiod','fiscalperiod','lastupdated')]
    require(len(numeric)==30,'EXACT_SHARED_30')
    for p in parts:
        for role,v in p['roles'].items():
            s=v['source']; q=Path(s['path'])
            require(q.resolve()==q and q.parent.name==p['part_id'] and q.name==role+'.parquet'
                    and stat(q)==s['identity'],'PART_STAT_OR_ROLE')
    for v in refs:
        q=Path(v['path'])
        require(q.resolve()==q and checked_stat(q,v)[2]==v['bytes'],'REFERENCE_STAT_OR_ROLE')
    d57,d68,d55=obtain_code(plan,ledger,cap)
    return SimpleNamespace(cap=cap,parts=parts,refs=refs,columns=full['columns'],numeric=numeric,
        source_plan=pp,d57=d57,d68=d68,d55=d55)


def reference_tables(raw,b):
    rs=list(b.d55.rows(raw['security_master_native.csv'],{'security_id','permaticker'}))
    targets={r['security_id'] for _,r in rs if re.fullmatch(r'[1-9]\d*',r['permaticker'] or '')
             and r['security_id']=='SHARADAR:'+r['permaticker']}
    routes,master=b.d55.identity(raw['security_master_native.csv'],targets)
    tickers=defaultdict(set)
    for sid,r in routes.items():
        for ticker in r['tickers']:
            tickers[ticker].add(sid)
    notices=b.d55.notice_candidates(raw['financial_nonreliance_notices.csv'],targets,tickers)
    by_native=defaultdict(list)
    for note in notices['selected']:
        for sid in set(note['candidate_security_ids'])|{note['snapshot_notice_native_id']}:
            if sid is not None:
                by_native[sid].append(note)
    days,clocks=b.d57.calendar(raw['XNAS_alias_schedule_1971_2026.csv.gz'])
    return SimpleNamespace(routes=routes,master=master,tickers=tickers,notices=notices,
         notes_by_native=by_native,days=days,clocks=clocks,source_master_rows=len(rs))


def dimension_choice(f,q,k,lex):
    typed=tuple(lex(f[field]) for field in ('ticker','dimension','date','reportperiod'))
    lexical=tuple(k[f'k{i}'] for i in range(4))
    same=typed==lexical
    trusted=q['dimension']==q['domain__dimension']==0
    if same and trusted and typed[1] in OTHER:
        return 'EXCLUDED_CONFIRMED_OTHER_DIMENSION',same
    if same and trusted and typed[1] in AR:
        return 'PRESERVED_'+typed[1],same
    return ('PRESERVED_KEY_CONFLICT' if not same else 'PRESERVED_UNKNOWN_DIMENSION'),same


def project(b,refs,pid,tables,key_groups,context_write):
    facts,quality,keys=tables
    axis=[table[ORD].to_pylist() for table in tables]
    require(all(table.schema.field(ORD).type==pa.int64() for table in tables)
         and axis[0]==axis[1]==axis[2] and axis[0]==sorted(set(axis[0]))
         and all(type(x) is int and x>=0 for x in axis[0]),'EXACT_THREE_LANE_ORDINALS')
    require(all(facts.schema.field(n).type==pa.decimal256(76,18) for n in b.numeric),'EXACT_DECIMAL256_NO_RESCALE')
    chosen=[]
    codes=[]
    equality=[]
    primary=Counter()
    binding=Counter()
    clocks=Counter()
    candidate_claims=Counter()
    key_ends=[w['ordinal'][1] for w in key_groups]
    for i,(f,q,k) in enumerate(zip(facts.to_pylist(), quality.to_pylist(), keys.to_pylist(),strict=True)):
        state,match=dimension_choice(f,q,k,b.d57.lex)
        primary[state]+=1
        if state.startswith('EXCLUDED_'):
            continue
        ordinal=f[ORD]
        raw_id=f['native_security_id']
        sid=f'SHARADAR:{raw_id}' if type(raw_id) is int and raw_id>0 else None
        route=set().union(*(refs.tickers.get(name,set()) for name in {f['ticker'],k['k0']} if name))
        candidates=route|({sid} if sid in refs.master else set())
        bound=key_groups[bisect_right(key_ends,ordinal-1)]
        require(bound['ordinal'][0]<=ordinal<=bound['ordinal'][1],'SOURCE_KEY_RG_LOCATOR')
        loc=dict(part_id=pid,physical_ordinal=ordinal,key_row_group=bound['rg'],
                 key_row_offset=ordinal-bound['ordinal'][0],candidate_security_ids=sorted(candidates),
                 **{f'k{a}':k[f'k{a}'] for a in range(4)})
        notes={n['source_csv_record_number']:n for candidate in candidates|({sid} if sid else set())
               for n in refs.notes_by_native.get(candidate,())}
        report=b.d57.identity_report(f,q,loc,refs.master,list(notes.values()),refs.days,refs.clocks)
        require(report['source_key_context_equal']==match,'FACT_LEXEME_REUSED_COMPARATOR')
        claimant=[x for x in report['candidate_native_states'] if x['requested_native_id']==sid]
        require(len(claimant)<=1 and all(x['historical_currency_and_identity_proven'] is False
                                       for x in report['candidate_native_states']),'SNAPSHOT_CANDIDATE_ONLY')
        direct=(claimant[0]['relation_state'] if claimant else
                'UNTIED_DECODED_NATIVE' if sid else 'UNRESOLVED_DECODED_NATIVE')
        binding[direct]+=1
        clocks[report['availability_model_status']]+=1
        candidate_claims.update(x['relation_state'] for x in report['candidate_native_states'])
        report.update(selection_state=state,report_origin='REAL_TYPED_PREPARED_ONLY',
                      revision_state=f['revision_state'],history_use_restriction=f['history_use_restriction'],
                      source_row_group=f['source_row_group'],source_row_offset=f['source_row_offset'],
                      direct_evidence_state=direct,native_namespace='SHARADAR',
                      report_catalog_complete=False,qualification_asserted=False,amount_consumer_scale_power10=0,
                      amount_role='NATIVE_REPORTING_CURRENCY_SNAPSHOT_CONDITIONAL')
        context_write(report)
        chosen.append(i);codes.append(state);equality.append(match)
    pick=pa.array(chosen,type=pa.int64())
    result=(facts.take(pick),quality.take(pick),keys.take(pick).append_column(
        'd90_selection_state',pa.array(codes,type=pa.string())).append_column(
        'source_key_context_equal',pa.array(equality,type=pa.bool_())))
    return result,dict(primary=dict(primary),direct_binding=dict(binding),model_clock=dict(clocks),
                       nested_candidate_claims=dict(candidate_claims),retained=len(chosen),physical_rows=len(facts))


def compact_json(value):
    return (json.dumps(value,ensure_ascii=False,separators=(',',':'))+'\n').encode()


class Events:
    def __init__(self,stream):
        self.stream=stream
    def write(self,event):
        self.stream.write(compact_json(event))
        self.stream.flush()


class Meter:
    def __init__(self,events):
        self.body=0
        self.pages=self
        self.events=events
        self.returned=0
    def append(self,row):
        p,role,rg,offset,amount=row
        self.returned+=1
        self.events.write(dict(event='PAGE_RETURNED',path=p,role=role,rg=rg,offset=offset,bytes=amount))


def wrap_page_start(d57,events):
    page_reader=d57.SelectedPages
    class ExactPageReader(page_reader):
        def read(self,n=-1):
            if n>0 and (self.tell(),n) in self.remaining:
                events.write(dict(event='PAGE_STARTED',path=self.base,role=self.role,rg=self.rg,
                                  offset=self.tell(),requested_bytes=n))
            return super().read(n)
    return SimpleNamespace(SelectedPages=ExactPageReader)


def source_references(b,events):
    read={}
    for p in b.refs:
        q=Path(p['path'])
        require(q.name not in read,'SINGLE_REFERENCE_OPEN')
        bef=checked_stat(q,p)
        events.write(dict(event='REFERENCE_STARTED',path=str(q),bytes=p['bytes'],stat=bef))
        with q.open('rb') as f:
            raw=f.read(p['bytes'])
        aft=stat(q)
        digest=sha(raw)
        events.write(dict(event='REFERENCE_RETURNED',path=str(q),bytes=len(raw),sha256=digest,stat=aft))
        require(len(raw)==p['bytes'] and digest==p['sha256'] and aft==bef,'REFERENCE_PIN_OR_SHORT_READ')
        read[q.name]=raw
    tables=reference_tables(read,b)
    return tables,sum(len(v) for v in read.values())


def out_bytes(path):
    return sum(f.stat().st_size for f in path.rglob('*') if f.is_file())


def check_budget(cap,control_ledger,out):
    require(rss()<=cap['rss_cap'],'OBSERVED_RSS_CAP')
    require(out_bytes(out)<=cap['output_cap'],'OBSERVED_OUTPUT_CAP')
    require(sum(x['bytes'] for x in control_ledger)<=cap['control_cap'],'OBSERVED_CONTROL_CAP')
    require(shutil.disk_usage(out).free>=cap['reserve_bytes'],'DISK_RESERVE')


def execute(b,ledger,out):
    cap=b.cap
    require(out==H/'run_v1' and not out.exists() and shutil.disk_usage(H).free>=cap['reserve_bytes']+cap['output_cap'],
            'EXCLUSIVE_OUTPUT_AND_DISK_RESERVE')
    pa.set_cpu_count(cap['threads'])
    pa.set_io_thread_count(cap['threads'])
    out.mkdir()
    (out/'committed').mkdir()
    (out/'staging').mkdir()
    t0=time.monotonic()
    install_json(out/'launch.json',dict(status='NATIVE_D90_LAUNCHED',pid=os.getpid(),
                  exact_release_sha256=TOKEN_SHA,launcher=hash_file(H/'prepare.py'),argv=sys.argv,
                  typed_body_counter_before=0,references_counter_before=0))
    with (out/'read_ledger.jsonl').open('xb') as stream:
        events=Events(stream)
        meter=Meter(events)
        events.write(dict(event='STARTED',pid=os.getpid(),part_ids=cap['part_ids'],source_consumption_once=True))
        print('D90_STARTED',os.getpid(),flush=True)
        receipts=[]
        ref_count=0
        try:
            refs,ref_count=source_references(b,events)
            rp=out/'reference_snapshot.json.gz'
            with rp.open('xb') as f:
                with gzip.GzipFile(fileobj=f,filename='',mode='wb',mtime=0,compresslevel=4) as z:
                    z.write(compact_json(dict(origin='REFERENCE_SNAPSHOT_ONLY',master=refs.master,routes=refs.routes,
                         notices=refs.notices,calendar=[(d.isoformat(),t.isoformat()) for d,t in zip(refs.days,refs.clocks,strict=True)],
                         existing_reference_pins=b.refs,current_identity_or_currency_is_not_historical_proof=True,
                         qualification_asserted=False,report_catalog_complete=False)))
            ref_pin=hash_file(rp)
            check_budget(cap,ledger,out)
            footers=b.d68.FooterInputs(ledger)
            d57=wrap_page_start(b.d57,events)
            for p in b.parts:
                pid=p['part_id']
                tables=[]
                for role in ROLES:
                    r=p['roles'][role]
                    events.write(dict(event='LANE_STARTED',part_id=pid,role=role,source=r['source']))
                    before=meter.body
                    table=b.d68.scan_projection(pa,pq,d57,footers,role,dict(r,metadata=r['footer_metadata']),
                              b.columns[role],meter,dict(body_cap=cap['typed_body_bytes']))
                    expected=sum(s[1] for g in r['groups'] for s in g['spans'])
                    require(meter.body-before==expected,'EXACT_LANE_BODY')
                    events.write(dict(event='LANE_RETURNED',part_id=pid,role=role,rows=len(table),bytes=expected))
                    check_budget(cap,ledger,out)
                    tables.append(table)
                ctx0=out/'staging'/(pid+'.context.pending')
                with ctx0.open('xb') as f:
                    with gzip.GzipFile(fileobj=f,filename='',mode='wb',compresslevel=4,mtime=0) as gz:
                        projected,counts=project(b,refs,pid,tables,p['roles']['keys']['groups'],
                                                 lambda row:gz.write(compact_json(row)))
                    f.flush();os.fsync(f.fileno())
                del tables
                # Keep all four artifacts private until the complete per-part commit.
                _,pins=b.d68.commit_part(pq,out/'staging',pid,projected,counts,
                                          cap['output_cap']-out_bytes(out))
                stage=out/'staging'/pid;dest=out/'committed'/pid
                ctx=stage/'report_context.jsonl.gz'
                ctx0.rename(ctx)
                pins['report_context']=dict(hash_file(ctx),rows=counts['retained'])
                pins={r:dict(v,path=str(dest/Path(v['path']).name)) for r,v in pins.items()}
                receipt=dict(status='COMPLETE_SHARED_FISCAL_INPUT_TAPE',part_id=pid,
                             ordinal_range=p['ordinal'],files=pins,counts=counts,qualification_asserted=False,
                             report_catalog_complete=False)
                install_json(stage/'part_commit.json',receipt)
                check_budget(cap,ledger,out)
                require(not dest.exists(),'EXCLUSIVE_PART_COMMIT')
                stage.rename(dest)
                receipts.append(receipt)
                events.write(dict(event='PART_COMMITTED',part_id=pid,rows=counts['retained'],rss_bytes=rss()))
                print('D90_PART_COMMITTED',pid,counts['retained'],flush=True)
                del projected
            require(meter.body==cap['typed_body_bytes'] and ref_count==cap['references_once_bytes'],
                    'EXACT_COMPLETE_SOURCE_READ')
            result=dict(status='D90_INPUT_PREFIX_COMPLETE_NO_FORMULA',actual_threads=pa.cpu_count(),
                        actual_io_threads=pa.io_thread_count(),typed_body_bytes=meter.body,references_once_bytes=ref_count,
                        actual_source_total=meter.body+ref_count,control_bytes=sum(p['bytes'] for p in ledger),
                        control_ledger=ledger,paid_source_footer_reads=0,parts=receipts,reference_snapshot=ref_pin,
                        body_pages=meter.returned,remaining_174_executed=False,formula_calls=0,effect_calls=0,
                        catalog_complete=False,qualification_asserted=False,peak_rss_bytes=rss(),
                        seconds=time.monotonic()-t0)
            install_json(out/'result.json',result)
            events.write(dict(event='COMPLETE',body=meter.body,references=ref_count,parts=len(receipts)))
            check_budget(cap,ledger,out)
        except BaseException as e:
            events.write(dict(event='FAILED_RETAINED',error=str(e),body=meter.body,
                              returned_reference_bytes=ref_count,commits=len(receipts),auto_retry=False))
            raise


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--release',type=Path,required=True)
    ap.add_argument('--execute',action='store_true')
    args=ap.parse_args()
    ledger=[]
    b=preflight(args.release,ledger)
    if args.execute:
        release=json.loads(control(H/'CODE_READY.json',ledger))
        require(release['status']=='D90_PUBLIC_ARTIFICIAL_AND_EXACT_RANGE_FROZEN'
                and release['producer']==hash_file(H/'prepare.py')
                and release['readset']==hash_file(H/'exact_first3_readset.json')
                and release['artificial']==hash_file(H/'artificial_result.json')
                and release['release_sha256']==TOKEN_SHA,'PUBLIC_RUN_PIN')
        launch_plan=json.loads(control(H/'exact_first3_readset.json',ledger,release['readset']))
        require(launch_plan['parts']==b.parts and launch_plan['refs']==b.refs and
                launch_plan['columns']==b.columns,'EXACT_PRESERVED_READSET')
        execute(b,ledger,H/'run_v1')
    else:
        from test_public import verify
        verify(b,ledger)


if __name__=='__main__':
    main()
