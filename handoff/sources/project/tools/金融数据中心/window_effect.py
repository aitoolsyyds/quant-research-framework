"""Count actual historical input exposure on every stored model key. No signal arithmetic."""
import sys
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory
from center import M,V,check,guard,sha,read,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from normalize import connect
from window_inputs import OUT as INPUT
from window_zip_check import REPORT,FINAL,basis,POLICY as BASE
from transfer_trial import freeze
from usage import LIB,TASKS
from first_price_tape import OUT as TAPE

SCRIPT=Path(__file__)
OUT=WORK/'历史试算真实输入影响'/sha(SCRIPT)[:16]/FINAL.parents[1].name
POLICY=dict(BASE,目标='统计实际旧试算的价格窗口、更版后可用端点和数值差异。逐键比较已存标签，禁止重新算分。',
 范围='132 月四组 528 个批次绑定，日频 7265747 个同频键，月末 346942 个键。财报不以价格判定，只保留绑定。未核资格不移出。',
 判断规则='ROC 仅计当日及十个交易日前。NATR 依冻结的两段种子日期至观察日的 HLC 全前缀。动量取此前十二个月末的复权收盘。数值变化仅是重验范围，不能据此断言结果有错。',
 输入='全部旧试算摘要与候选、双版原始价格逐位回查、原始主档、交易日历。基准日两版缺首价与新主档缺失分别标记。',
 输出='逐年相同顺序键的旧状态、新版输入是否齐备、同窗字段不同、最近十五日连续报价和边界类型。不覆盖旧结果。',
 独立验收='复查旧标签及空值、范围、报告和对应历史键。原始行情、分区、旧试算三个来源逐位置核对。仅标明复查需求。',
 修复边界='最近 15 个交易日有数据只作诊断，不能替换递推起点，不授权用未来信息、变更公式、填补缺失或直接切换。')

def pin():
    c,_=basis()
    doc=read(REPORT)
    check(doc['binding']==sha(REPORT.parents[1]/'范围.json') and
          read(REPORT.parents[1]/'范围.json')['program']==sha(SCRIPT.with_name('window_zip_check.py')) and
          sha(FINAL/'数值位置.bin')==doc['file'] and doc['shape']==[21052,3018],'原包')
    hist=LIB/'公共输入/行情核对/full-daily-v1-r2'
    old=hist/'行情核对.json'
    meta=hist/'输入摘要.json'
    check(sha(old)=='2e9e7ebf8609f559eec8bbf54c5772597f968a37ddbb7e2889ec5f799d381c9d'
          and sha(meta)==read(old)['input_sha256'] and not any(read(old)['mismatches'].values())
          and all(sha(Path(k))==h for k,h in read(meta).items()),'试算价格输入')
    idx=TAPE/'计划.json'
    check(sha(idx)=='17193da401d9bfb793f0b4eb6023743f4ae745488f3cc0a1486293ccee271093','缺口绑定')
    trials=freeze()
    return c,dict(program=sha(SCRIPT),policy=POLICY,version=RULE,plan=sha(PLAN),snapshot=V,tasks=sha(TASKS),
       source=sha(REPORT),quotes=sha(old),boundary=sha(idx),files=trials,eligible=False)

def gaps(arr,seed):
    old=arr.translate(bytes(1 if not i&1 else 0 for i in range(256))).find(b'\x01',seed)
    new=arr.translate(bytes(1 if not i&2 else 0 for i in range(256))).find(b'\x01',seed)
    change=arr.translate(bytes(1 if i&12 else 0 for i in range(256))).find(b'\x01',seed)
    return tuple(len(arr) if i<0 else i for i in (old,new,change))

def export(counts):
    return {k:[[*p,v] for p,v in sorted(c.items())] for k,c in counts.items()}

def load(db,year,files):
    for lane in ('price188','price77','month56'):
        batch=[v for v in files.values() if v['lane']==lane and v['month'].startswith(year)]
        check(len(batch)==12,'月数')
        for name,f in (('trial_','output'),('ref_','scope')):
            paths=[r[f]['path'] for r in batch]
            db.read_parquet(paths,hive_partitioning=False).create_view(name+lane,replace=True)
        key='security_id,observation_date,cutoff_utc'
        db.execute(f"""create or replace temp table ok_{lane} as select {key} from trial_{lane}""")
        n=sum(r['scope']['rows'] for r in batch)
        check(db.execute(f"""select count(*), count(distinct(security_id,observation_date)),
               countif(release_state is distinct from 'HELD_CLOCK')
               from trial_{lane}""").fetchall()==[(n,n,0)] and
              not db.execute(f"""select * from ok_{lane} except all select {key} from ref_{lane} limit 1""").fetchall(),
              '试算范围 '+lane)
    check(not db.execute('select * from ok_price77 except all select * from ok_price188 limit 1').fetchall() and
          not db.execute('select * from ok_price188 except all select * from ok_price77 limit 1').fetchall(),'日频一致')

def examine(db,c,cfg,year,grid,flags):
    load(db,year,cfg['files'])
    days=c['days']
    ix={v:i for i,v in enumerate(days)}
    ends=sorted({d[:7]:j for j,d in enumerate(days)}.values())
    windows={i:ends[k-12:k] for k,i in enumerate(ends) if k>=12}
    seed=0 if year<'2018' else 1007
    old_tag='RESEARCH_SEED20140102_DAILY_v1' if not seed else 'PROJECT_STATE_SEED20180102_DAILY_v1'
    first={(v[0],v[3]) for v in read(TAPE/'计划.json')['boundary']}
    drop={(v[0],v[3]) for v in read(TAPE/'计划.json')['removed']}
    stats={n:Counter() for n in ('roc','natr','momentum','diagnostic','boundary')}
    daily=db.execute("""select split_part(r.security_id,':',2)::int id,r.observation_date,r.lag_day,
        r.lag_close is not null,r.current_close is not null,r.numerical_status,r.modeled_roc_pct is not null,
        t.seed_date,t.prefix_sessions,t.first_missing_day,t.numerical_status,t.modeled_natr_pct is not null,
        t.formula_version,t.close is not null,t.strict_known_at_proven or r.strict_known_at_proven,
        (r.lag_source_row_id is null)<>(r.lag_close is null) or (r.current_source_row_id is null)<>(r.current_close is null)
        from trial_price188 r join trial_price77 t using(security_id,observation_date,cutoff_utc)
        order by id,r.observation_date""")
    prior=None
    while batch:=daily.fetchmany(32768):
        for sid,d,lag,haslag,hascur,rst,rval,start,prefix,missing,nst,nval,tag,hasn,strict,bad in batch:
            if sid!=prior:
                arr,master=grid[sid]
                stop,newstop,change=gaps(arr,seed)
                prior=sid
            i=ix[d];a=arr[i];b=arr[i-10]
            ok=bool(a&b&1)
            if (bad or strict or lag!=days[i-10] or (haslag,hascur,hasn)!=(bool(b&1),bool(a&1),bool(a&1))
               or rst!=('VALID' if ok else 'MISSING_REQUIRED_ENDPOINT') or rval!=ok):
                raise ValueError('ROC 输入或状态差异 '+str((sid,d,rst,a,b)))
            ns=('MISSING_SEED' if stop==seed else 'BROKEN_PREFIX') if i>=stop else 'WARMUP' if i-seed<14 else 'VALID'
            if (start!=days[seed] or tag!=old_tag or prefix!=i-seed+1 or nst!=ns or nval!=(ns=='VALID')
                or missing!=(days[stop] if i>=stop else None)):
                raise ValueError('NATR 输入或状态差异 '+str((sid,d,nst,ns,missing)))
            rnow='NO_MASTER' if not master else 'MISSING' if not (a&b&2) else 'READY'
            nnow='NO_MASTER' if not master else ('MISSING_SEED' if newstop==seed else 'BROKEN_PREFIX') if i>=newstop else 'WARMUP' if i-seed<14 else 'READY'
            rdiff=int(bool((a|b)&4))
            ndiff=int(change<=i)
            stats['roc'][rst,rnow,rdiff]+=1
            stats['natr'][nst,nnow,ndiff]+=1
            if nst=='MISSING_SEED':
                recent=arr[i-14:i+1]
                stats['diagnostic'][year<'2018',all(v&1 for v in recent),all(v&2 for v in recent)]+=1
            kind=1 if (sid,d) in first else 2 if (sid,d) in drop else 0
            if kind:stats['boundary'][kind,rst,nst,rnow,nnow]+=1
            flags.extend([a,b,kind, int(change<=i)+2*int(i>=newstop)+4*int(i>=stop)+8*int(not master)])
    monthly=db.execute("""select split_part(security_id,':',2)::int id,observation_date,
          list_transform(closeadj,lambda x: x is not null),list_transform(source_row_ids,lambda x:x is not null),
          numerical_status,modeled_return is not null from trial_month56 order by id,observation_date""")
    for sid,d,present,ids,status,has in monthly.fetchall():
        arr,master=grid[sid]
        vals=[arr[j] for j in windows[ix[d]]]
        ok=all(v&1 for v in vals)
        if not (len(vals)==12 and ids==present==[bool(v&1) for v in vals] and has==ok and (status=='VALID')==ok):
            raise ValueError('月末输入或状态差异 '+str((sid,d,status)))
        current='NO_MASTER' if not master else 'READY' if all(v&2 for v in vals) else 'MISSING'
        stats['momentum'][status,current,int(any(v&16 for v in vals))]+=1
        flags.extend(vals)
    return stats

def run(years):
    guard(OUT,7<<30)
    c,cfg=pin()
    OUT.mkdir(exist_ok=True,parents=True)
    mark=save_new(OUT/'范围.json',cfg)
    matrix=(FINAL/'数值位置.bin').read_bytes()
    grid={sid:(matrix[i*3018:(i+1)*3018],new is not None) for i,(sid,_,new) in enumerate(c['mapping'])}
    all_years=list(map(str,range(2015,2026)))
    refs={};totals={}
    with connect() as db:
        for y in years or all_years:
            check(y in all_years,'范围')
            dest=OUT/y
            if not dest.exists():
                with TemporaryDirectory(dir=OUT) as tmp:
                    folder=Path(tmp)
                    flags=bytearray()
                    stats=examine(db,c,cfg,y,grid,flags)
                    file=folder/'输入标记.bin'
                    file.write_bytes(flags)
                    check(len(flags)==sum(stats['roc'].values())*4+sum(stats['momentum'].values())*12,'长度')
                    save_new(folder/'年度.json',dict(binding=mark,year=y,file=sha(file),stats=export(stats)))
                    folder.rename(dest)
            doc=read(dest/'年度.json')
            check(doc['binding']==mark and doc['year']==y and doc['file']==sha(dest/'输入标记.bin'),'回读')
            for name,items in doc['stats'].items():
                totals.setdefault(name,Counter()).update({tuple(r[:-1]):r[-1] for r in items})
            refs[y]=sha(dest/'年度.json')
            print(y,sum(totals['roc'].values()),flush=True)
    if set(refs)==set(all_years):
        check(sum(totals['roc'].values())==sum(totals['natr'].values())==7265747 and
              sum(totals['momentum'].values())==346942 and sum(totals['boundary'].values())==1680 and
              sha(SCRIPT)==cfg['program'],'覆盖')
        f=OUT/'窗口复查.json'
        print(f,save_new(f,dict(binding=mark,parts=refs,stats=export(totals),eligible=False,corrected=0)),export(totals))
if __name__=='__main__':
    with external_output_lock(M/'历史试算窗口追踪.lock'):
        run(sys.argv[1:])
