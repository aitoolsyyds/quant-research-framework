"""One immutable cache pass with per-part checkpoints; no original stock sources."""
from pathlib import Path
from fractions import Fraction as F
import collections,csv,dataclasses,datetime as dt,hashlib,importlib.util,json,math,os,resource,struct,sys,time
import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow.compute as pc
H=Path(__file__).resolve().parent;B=H.parents[2];A=H.parent/'A_完整总体与市场余项_v9/MomVol_full_decision_population_v1';R=A/'metadata_recovery_v2'
def read(p):return json.loads(p.read_text())
def bind(p):return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def save(p,x):p.write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')

def main():
    if (H/'cache_pass_started.json').exists():raise RuntimeError('NO_REPLAY:retain checkpoints; do not reread64cache')
    c=read(A/'contract.json');rc=read(R/'contract.json')
    for n,pin in read(A/'READY.json')['files'].items():assert bind(A/n)==pin
    for n,pin in read(R/'READY.json')['files'].items():assert bind(R/n)==pin
    for pin in rc['inputs'].values():assert bind(Path(pin['path']))==pin
    for k in ['accepted_two_class_typed_handoff','two_class_root_acceptance']:assert bind(Path(rc[k]['path']))==rc[k]
    metadata=[A/'contract.json',A/'READY.json',R/'contract.json',R/'READY.json',R/'run_result.json']+[Path(v['path'])for k,v in c.items()if isinstance(v,dict)and 'path'in v]+[Path(rc[k]['path'])for k in ['accepted_two_class_typed_handoff','two_class_root_acceptance']]
    metadata=list(dict.fromkeys(metadata));before=[bind(p)for p in metadata]
    for k,v in c.items():
        if isinstance(v,dict)and 'path'in v:assert bind(Path(v['path']))['sha256']==v['sha256']
    stage=B/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1';sys.path.insert(0,str(stage));s=importlib.util.spec_from_file_location('C_full_MomVol_guard',stage/'reader.py');mod=importlib.util.module_from_spec(s);s.loader.exec_module(mod);rd=mod.Stage5Reader();assert rd.guard_identity()==c['stage5_identity'];guard=[]
    for role,fields in [('ret',['stocks.closeadj','stocks.date']),('vol',['stocks.volume'])]:
        result=rd.read_for_use(c['source_id'],role,purpose='stage6_numeric_validation',**c['stage5_identity'],stage5_approval=c['stage5_approval'],binding={'fields':fields});assert result.allowed;guard.append(dataclasses.asdict(result))
    save(H/'guard_before_decode.json',dict(status='PASS_REAL_RET_VOL_GUARD',decisions=guard,before_any_packet_decode=True))
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    pool=pq.read_table(c['decision_eligible']['path'],columns=['permaticker']).to_pylist();target={int(r['permaticker'])for r in pool};assert len(target)==len(pool)==2590
    with Path(c['namespace_calendar']['path']).open()as f:calendar=list(csv.DictReader(f))
    dates=sorted(r['session_date'][:10]for r in calendar);months={m:[d for d in dates if d.startswith(m)]for m in sorted({d[:7]for d in dates})};positions={d:i for m in months.values()for i,d in enumerate(m)}
    new2=set(read(Path(c['population_report']['path']))['new_decision_only_ids']);assert new2=={119352,192918};score=dt.datetime.fromisoformat(c['rank_reference_clock'])
    assert len(c['parts'])==64 and sum(p['bytes']for p in c['parts'])==66117009 and sum(p['rows']for p in c['parts'])==1478286
    save(H/'cache_pass_started.json',dict(pid=os.getpid(),at_utc=dt.datetime.now(dt.timezone.utc).isoformat(),max_parts=64,source_passes_allowed=1,original_source_reads=0))
    totalrows=totalbytes=totalRG=0;partlogs=[];cols=['date','native_security_id','volume','field_issue_mask','native_key_state','ordinary_observation_ready','quarantine_reason','parquet_physical_ordinal','assumed_available_at','published_at','available_at','source_snapshot_id','source_file_id']
    for pin in c['parts']:
        path=Path(pin['path']);bucket=int(path.stem.split('_')[-1]);stat=path.stat();payload=path.read_bytes();digest=hashlib.sha256(payload).hexdigest();assert len(payload)==pin['bytes']and digest==pin['sha256']
        pf=pq.ParquetFile(pa.BufferReader(payload));assert pf.metadata.num_rows==pin['rows'];totalRG+=pf.metadata.num_row_groups;fields=cols+(['closeadj']if bucket in {p%64 for p in new2}else[]);agg={};presence=collections.defaultdict(set);prices=[];targetrows=0;clockmin=clockmax=None;nonordinary=0;decoded=0
        for batch in pf.iter_batches(batch_size=8192,columns=fields,use_threads=False):
            decoded+=len(batch);t=pa.Table.from_batches([batch]);t=t.filter(pc.is_in(t['native_security_id'],value_set=pa.array(sorted(target),pa.int64())))
            for r in t.to_pylist():
                targetrows+=1;pid=int(r['native_security_id']);assert pid%64==bucket and r['source_snapshot_id']=='sharadar-full-history-2026-12-01-fixed-snapshot';assert r['published_at']is None and r['available_at']is None
                assert r['native_key_state']in ['EXACT_SNAPSHOT_JOIN','EXACT_RECONCILED_SNAPSHOT_CLASS']
                day=r['date'].isoformat();assert day in positions;month=day[:7];presence[pid].add(month);at=r['assumed_available_at'];assert at is not None and at.tzinfo is not None and at<=score;clockmin=min(clockmin,at)if clockmin else at;clockmax=max(clockmax,at)if clockmax else at
                ordinary=r['ordinary_observation_ready']is True
                if not ordinary:nonordinary+=1
                if pid in new2 and month in ['2020-06','2020-07','2020-08','2020-09','2020-10','2020-11']and day==months[month][-1]:
                    prices.append(dict(native_security_id=pid,month=month,date=day,closeadj=r['closeadj']if r['closeadj']is not None and math.isfinite(r['closeadj'])else None,mask=r['field_issue_mask'],ordinal=r['parquet_physical_ordinal'],ordinary=ordinary,assumed_at=at.isoformat(),source_file_id=r['source_file_id']))
                if month not in c['volume_months']:continue
                key=(pid,month)
                if key not in agg:agg[key]=dict(sum=F(0),finite=True,quality=True,ordinary=True,daybits=0,n=0,ordinals=[],latest=None,source_file_id=r['source_file_id'])
                g=agg[key];bit=1<<positions[day];assert not(g['daybits']&bit),'duplicate native-date';g['daybits']|=bit;g['n']+=1;g['ordinals'].append(r['parquet_physical_ordinal']);g['latest']=max(g['latest'],at)if g['latest']else at;g['ordinary']&=ordinary
                v=r['volume'];good=v is not None and math.isfinite(v)and v>=0;g['finite']&=good
                if good:g['sum']+=F.from_float(v)
                g['quality']&=r['field_issue_mask']is not None and not(r['field_issue_mask']&784)
        assert decoded==pin['rows'];totalrows+=decoded;totalbytes+=len(payload);groups=[]
        for (pid,month),g in agg.items():
            complete=g['n']==len(months[month])and g['daybits']==(1<<len(months[month]))-1;valid=g['finite']and g['quality']and g['ordinary']and complete
            groups.append(dict(native_security_id=pid,month=month,source_rows=g['n'],expected_rows=len(months[month]),complete=complete,finite=g['finite'],quality=g['quality'],ordinary=g['ordinary'],exact_sum=str(g['sum'])if g['finite']else None,volume=float(g['sum'])if valid else None,ordinals_sha256=hashlib.sha256(b''.join(struct.pack('<q',x)for x in g['ordinals'])).hexdigest(),latest=g['latest'].isoformat(),source_file_id=g['source_file_id']))
        assert (path.stat().st_size,path.stat().st_mtime_ns)==(stat.st_size,stat.st_mtime_ns)
        check=dict(part=path.name,path=str(path),source_pinned_sha=pin['sha256'],actual_payload_SHA=digest,end_binding='samepayloadSHA+filebytes/nsmtime unchanged;no second file read',bytes=len(payload),rows=decoded,target_rows=targetrows,groups=groups,presence={str(pid):sorted(ms)for pid,ms in presence.items()},new_prices=prices,nonordinary_target_rows=nonordinary,min_clock=clockmin.isoformat()if clockmin else None,max_clock=clockmax.isoformat()if clockmax else None)
        save(H/'part_checks'/(path.stem+'.json'),check);partlogs.append(dict(part=path.name,rows=decoded,bytes=len(payload),target_rows=targetrows,sha256=digest));save(H/'cache_progress.json',dict(parts_done=len(partlogs),rows=totalrows,bytes=totalbytes,pid=os.getpid(),state='RUNNING'))
        print(json.dumps(dict(stage='PART_CHECKPOINT',part=len(partlogs),rows=totalrows,bytes=totalbytes)),flush=True)
    assert totalrows==1478286 and totalbytes==66117009
    assert before==[bind(p)for p in metadata]
    save(H/'input_bindings.json',dict(metadata=before,after_equal=True,parts_verified_during_single_read=partlogs,real_source_file_reread_for_end_SHA=False))
    rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;rss=rss if sys.platform=='darwin'else rss*1024;assert rss<=1073741824
    save(H/'cache_pass_result.json',dict(status='COMPLETE_SINGLE_SOURCECACHE_PASS',parts=64,rows=totalrows,file_bytes=totalbytes,RG_decodes=totalRG,RSS_bytes=rss,threads=2,source_original_typed_ZIP_reads=0,A_existing_cache_parts=64,A_recovery_extra_parts=0,C_this_task_cache_parts=64,cumulative_A_plus_C_parts=128,at_utc=dt.datetime.now(dt.timezone.utc).isoformat()))
    print('COMPLETE_SINGLE_CACHE_PASS',flush=True)
if __name__=='__main__':main()
