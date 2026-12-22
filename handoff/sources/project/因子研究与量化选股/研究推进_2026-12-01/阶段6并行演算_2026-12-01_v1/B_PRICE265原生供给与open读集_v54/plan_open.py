"""Read only accepted input/control metadata and physical Parquet headers/footers."""
from hashlib import sha256
from pathlib import Path
from types import ModuleType
from datetime import date
import json
import os
import resource
import sys

H=Path(__file__).resolve().parent;N=H.parent;BOARD=N.parents[1]
A60=N/'A_试点网格与物理读集_v60';B51=N/'B_首批61真实行情输入物化_v51'
A61=N/'A_首批61共享行情投影_v61';A62=N/'A_PRICE265跨日期人工供给_v62'
B52=N/'B_正式供给采用与参考准备_v52'
G2=N.parent/'阶段5顺序数据验收/G2_既有行情注册适配_v1'
RANGES=N/'A_四ID决策资格单RG投影_v34/project.py'
COLUMNS=['open','source_row_id','permaticker','date']
FOOT_CAP=4*2**20
CONTROL_CAP=64*2**20
pinned_paths={}
allowed_footers=set()
opened_footers={}
control_bytes=0
footer_bytes=0
reads=[]

def check(v,msg):
    if not v:raise ValueError(msg)
def sha(data):return sha256(data).hexdigest()
def audit(event,args):
    global control_bytes
    if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):return
    path=Path(os.fsdecode(args[0])).absolute()
    if not path.is_relative_to(BOARD) or path.is_relative_to(H):return
    check(not args[2]&(os.O_CREAT|os.O_WRONLY|os.O_RDWR|os.O_TRUNC),'WRITE_OUTSIDE_B54')
    if path in allowed_footers:
        check(path not in opened_footers,'FOOTER_REOPEN')
        opened_footers[path]=1
        return
    check(path in pinned_paths,'OUTSIDE_PUBLIC_CONTROL_AND_FOOTER_SCOPE')
    n=path.stat().st_size
    control_bytes+=n;check(control_bytes<=CONTROL_CAP,'CONTROL_CAP')
sys.addaudithook(audit)

def read(path,pin):
    path=Path(path)
    check(path not in pinned_paths,'CONTROL_REOPEN')
    pinned_paths[path]=pin
    b=path.read_bytes()
    check(sha(b)==(pin if isinstance(pin,str) else pin['sha256']),'CONTROL_SHA_DRIFT:'+str(path))
    if isinstance(pin,dict):check(len(b)==pin['bytes'],'CONTROL_SIZE_DRIFT')
    reads.append(dict(path=str(path),bytes=len(b),sha256=sha(b)))
    return b

def jsonp(p,expect):return json.loads(read(p,expect))
def mf(path,digest):
    return {r.get('relative_path',r.get('path')):r for r in jsonp(path,digest)['files']}

def w(name,obj):
    with (H/name).open('x') as f:json.dump(obj,f,ensure_ascii=False,indent=2);f.write('\n')

def minmax(group,name):
    by={group.column(i).path_in_schema:group.column(i) for i in range(group.num_columns)}
    s=by[name].statistics
    return (s.min,s.max) if s is not None and s.has_min_max else None

def fp_descriptor():
    a=mf(A60/'delivery_manifest.json','b0f702a1a4e3abaefb7bbf1fb92f97636079e403f3570c5c3155e7ad5c6dcda5')
    q=mf(B51/'delivery_manifest.json','4bbad48be93231a5b6973776e14e5cf3711c97b98504524552a3eb942fc8148b')
    old=mf(A61/'delivery_manifest.json','dc0ba1484fbbf896a01f6ba972fa9fce5cfa0670a3e87defd541fdd0c1efda5e')
    begin=jsonp(A60/'first61_exact_price_readset.json',a['first61_exact_price_readset.json'])
    grid=jsonp(A60/'grid_and_counts.json',a['grid_and_counts.json'])
    inp=jsonp(B51/'prepared_input_v1/input_manifest.json',q['prepared_input_v1/input_manifest.json'])
    archived=jsonp(A61/'future_input_binding.json',old['future_input_binding.json'])
    a62=mf(A62/'delivery_manifest.json','cb07e3034c4b8f2631b4dbafeaee16efba9ba17adbc96ea9604bee52e60070b1')
    desc=jsonp(G2/'source_descriptor.json','4672ac12721d4ec08c5e04e5870fd3b1472fb27685adbbcd0c389ed114257674')
    return begin,grid,inp,archived,desc,a62

def schedules(begin,grid):
    anchor={q['period_id']:q for q in grid['monthly_grid']}
    out=[]
    for s in begin['samples']:
        g=anchor[s['period_id']]
        check(s['decision_at']==g['primary_decision_at'] and set(s['native_ids'])==set(grid['sample_ids'][g['decision_date']]),'A60_DECISION_ELIGIBILITY')
        out.append(dict(origin_scope_month=s['period_id'],period_id=g['last_session'],observation_endpoint=g['last_session'],
                        signal_at=g['primary_decision_at'],output_ids=['SHARADAR:'+str(p) for p in s['native_ids']]))
    check(len(out)==4 and sum(len(q['output_ids']) for q in out)==16,'EXACT_SCOPE')
    return out

def main():
    global footer_bytes
    begin,grid,inp,archived,desc,a62=fp_descriptor()
    expected=schedules(begin,grid)
    latest={}
    for q in expected:
        for p in q['output_ids']:
            pid=int(p.split(':')[-1]);latest[pid]=max(latest.get(pid,''),q['observation_endpoint'])
    check(len(latest)==14 and 197642 not in latest,'PRICE_NATIVE_SCOPE_NO_ALXN')
    b51_rows=inp['rows_by_native_id']
    bounds={pid:(date.fromisoformat(b51_rows[str(pid)]['first']),
                 date.fromisoformat(min(d,b51_rows[str(pid)]['last']))) for pid,d in latest.items()}
    check(all(a<=b for a,b in bounds.values()),'PRICE_NATIVE_WITHOUT_DATA_WINDOW')
    # Pin old A34 footer-only reader; never create its main/run scope.
    runtime=ModuleType('_b54_footer');runtime.__file__=str(RANGES)
    exec(compile(read(RANGES,'d8f98a41919badd8addb47a4933b9c0c8b39bf5dde25c462888330546e87b17a'),str(RANGES),'exec'),vars(runtime))
    files=[];footers=[];dropped=[];total_body=total_decode=nrgs=0
    for entry in begin['physical_parts']:
        src=entry['source'];p=Path(src['path'])
        natives=[pid for pid in entry['selected_native_ids'] if pid in bounds]
        if not natives:
            dropped.append(dict(path=str(p),reason='ALXN_ONLY_NOT_PRICE265',groups=len(entry['row_groups'])))
            continue
        stored=archived['planned_parts'][str(p)]
        def stat():
            v=p.stat()
            check((v.st_size,v.st_mtime_ns)==(stored['bytes'],stored['mtime_ns']),'ARCHIVED_SOURCE_STAT_DRIFT')
            return v.st_dev,v.st_ino,v.st_size,v.st_mtime_ns
        before=stat();allowed_footers.add(p)
        with p.open('rb',buffering=0) as f:
            v=os.fstat(f.fileno())
            check((v.st_dev,v.st_ino,v.st_size,v.st_mtime_ns)==before,'SOURCE_HANDLE_DRIFT')
            class Meter(runtime.Guarded):
                def read(self,size=-1):
                    offset=self.tell();check(self.phase=='FOOTER','NO_BODY_PHASE_IN_PLAN')
                    data=super().read(size)
                    receipt.append(dict(offset=offset,bytes=len(data),sha256=sha(data)))
                    return data
            receipt=[]
            meter=Meter(f,before[2],FOOT_CAP-footer_bytes,0)
            md,summary=runtime.footer(meter)
            footer_bytes+=summary['physical_footer_read']
        check(stat()==before and md.num_rows==src['rows'] and md.num_row_groups==src['row_groups'],'A60_SOURCE_FOOTER_BOUND')
        floor=src['bytes']-8-md.serialized_size
        feet=[[x['offset'],x['bytes']] for x in receipt]
        check(feet==[[0,4],[src['bytes']-8,8],[floor,md.serialized_size]],'NON_FOOTER_IO')
        footers.append(dict(path=str(p),stat=list(before),filesize=src['bytes'],ranges=receipt,footer_start=floor,body_reads=0))
        retained=[]
        for g in entry['row_groups']:
            i=g['row_group'];rg=md.row_group(i)
            check(rg.num_rows==g['rows'],'A60_RG_COUNT_DRIFT')
            d=minmax(rg,'date');pids=minmax(rg,'permaticker')
            fits=[pid for pid in natives
                  if (not pids or pids[0]<=pid<=pids[1]) and (not d or d[0]<=bounds[pid][1] and d[1]>=bounds[pid][0])]
            if not fits:
                dropped.append(dict(path=str(p),row_group=i,reason='RG_STATS_DISJOINT_FROM_NEEDED_NATIVE_HISTORY'))
                continue
            cols={rg.column(j).path_in_schema:rg.column(j) for j in range(rg.num_columns)}
            chunks=[]
            for col in COLUMNS:
                c=cols[col]
                off=min(a for a in (c.dictionary_page_offset,c.data_page_offset) if a and a>0)
                end=off+c.total_compressed_size
                check(4<=off<end<=floor,'PRICE_OPEN_CHUNK_BOUND')
                chunks.append(dict(column=col,offset=off,compressed_bytes=c.total_compressed_size))
            body=sum(c['compressed_bytes'] for c in chunks)
            total_body+=body;total_decode+=rg.num_rows;nrgs+=1
            retained.append(dict(row_group=i,rows=rg.num_rows,compressed_bytes=body,chunks=chunks,
                                 usable_native_ids=fits,date_min_max=[str(x) for x in d] if d else None))
        if retained:files.append(dict(source=src,archive_evidence=stored,selected_native_ids=natives,row_groups=retained))
    count_est=sum(b51_rows[str(i)]['rows'] for i in latest)
    out=dict(status='EXACT_METADATA_BOUND_OPEN_INCREMENT_PROPOSAL_NO_BODY_RELEASE',origin='REAL_SOURCE_PLAN',
        scope=expected,source_count=265,components=316,expected_keys=5056,native_ids=sorted(latest),
        source_input_ranges={str(k):[x.isoformat() for x in v] for k,v in bounds.items()},
        columns=COLUMNS,files=files,physical_row_groups=nrgs,physical_decode_rows_upper=total_decode,
        compressed_read_bytes=total_body,footers_read=len(footers),footer_bytes_measured=footer_bytes,
        selected_rows_upper_reused_B51_manifest=count_est,estimated_raw_narrow_bytes_upper=count_est*28,
        existing_B51_13column_compressed_bytes=begin['compressed_numeric_price_projection_bytes'],
        drop_rg_evidence=dropped,original_cache_pin=dict(sha256=inp['parquet']['sha256'],bytes=inp['parquet']['bytes'],
          logical_arrow_sha256=inp['canonical_arrow_sha256'],original_run_id=inp['run_id']),
        identity_join='exact (native_security_id,session_date,original_source_row_id). Only B51-known observed rows for requested history.',
        quality_authority='Use existing B51 common mask and physical binding. open specific bit0, relation bit7, date bit8, modeled-clock bit9. Preserve zero/nonfinite rejected roles, clock/state source.',
        historical_scope='Per-native begin with B51 accepted first observation, end with latest assigned actual observation endpoint. Other fields reuse B51 alone.',
        future_open_value_reads_authorized=False,original_body_reads=0,old_factor_results_reads=0)
    w('open_projection_plan.json',out)
    w('footer_receipt.json',dict(pid=os.getpid(),source_body_bytes=0,footer_bytes=footer_bytes,
                               footer_objects=footers,control_reads=reads,control_bytes=control_bytes,
                               peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss))
    print(json.dumps({k:out[k] for k in ('physical_row_groups','physical_decode_rows_upper','compressed_read_bytes','footers_read','footer_bytes_measured','selected_rows_upper_reused_B51_manifest')},ensure_ascii=False))

if __name__=='__main__':main()
