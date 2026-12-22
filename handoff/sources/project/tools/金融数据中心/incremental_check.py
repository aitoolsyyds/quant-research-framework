"""Validate inverse routing by enumerating forward input windows from the independent day matrix."""
from collections import Counter,defaultdict
from pathlib import Path
from center import check,sha,read,guard,M,V,external_output_lock
from governance import PLAN,RULE
from evidence import save_new
from normalize import connect
from incremental_inputs import OUT,FINAL_REPORT,SRC,FINAL,REPORT,GP,PROOF,VERSION,MANUAL
from window_inputs import OUT as GRID
SCRIPT=Path(__file__)
RESULT=OUT/('窗口逐键反查-'+sha(SCRIPT)[:16]+'.json')

def impact(b,fields):
    if b==1:return 1
    if b==2:return 2
    if b&fields:return 4
    return 0

def on_dates(arr,indices,fields):
    mask=0;first=None
    for j in indices:
        flag=impact(arr[j],fields)
        if flag and first is None:first=j
        mask|=flag
    return mask,first

def prefix(arr,start):
    stop=1007 if start==0 else len(arr)
    found=[]
    for code,flag in ((b'\x01',1),(b'\x02',2),(b'\x0b',4),(b'\x17',4),(b'\x1f',4)):
        idx=arr.find(code,start,stop)
        if idx>=0:found.append((idx,flag))
    return sorted(found)

def controls():
    b=bytearray(1024);b[0]=19;b[1]=11;b[1006]=1;b[1007]=2;b[1009]=31
    check(on_dates(b,[0,1],4)==(0,None) and on_dates(b,[0,1],16)==(4,0),'字段隔离')
    check(prefix(b,0)==[(1,4),(1006,1)] and prefix(b,1007)==[(1007,2),(1009,4)],'种子重置')
    check(on_dates(b,[1006,1007],4)==(3,1006) and on_dates(b,[1007,1009],4)==(6,1007),'新增删除')
    check(on_dates(b,[990,1006],4)==(1,1006) and on_dates(b,[990,997],4)==(0,None),'缺失状态未变')
    check(on_dates(b,[0,1,1006],16)==(5,0),'叠加')

def run():
    guard(OUT,3<<30);controls()
    expected=read(FINAL_REPORT);meta=read(OUT/'依据.json')
    check(sha(FINAL_REPORT)=='f67068149df908476891c808e7da394eaaa57df2aa5307a3d23d294b83906a44' and
        expected['binding']==sha(OUT/'依据.json') and meta['manual']==sha(MANUAL)==sha(M/MANUAL.name)==VERSION
        and meta['program']==sha(SCRIPT.with_name('incremental_inputs.py')) and meta['plan']==sha(PLAN)
        and all(sha(Path(f))==h for f,h in meta['sources'].items()),'执行版')
    ref=read(GRID/'范围.json');days=ref['days']
    check(sha(GRID/'范围.json')==read(GRID/'价格核对.json')['binding'] and
          sha(FINAL/'数值位置.bin')==read(REPORT)['file'] and
          sha(SRC/'范围.json')==read(SRC/'窗口复查.json')['binding'],'行情')
    data=(FINAL/'数值位置.bin').read_bytes()
    check(not set(data).difference([0,1,2,3,11,19,23,31]),'标记版本')
    idx={v:i for i,v in enumerate(days)}
    end=[i for i,v in enumerate(days) if i+1==len(days) or days[i+1][:7]!=v[:7]]
    months={i:end[k-12:k] for k,i in enumerate(end) if k>=12}
    mapping={sid:(n,8 if old!=new else 0) for n,(sid,old,new) in enumerate(ref['mapping'])}
    files=read(SRC/'范围.json')['files']
    check(all(sha(GP/f)==h for f,h in read(GP/'归档核对.json')['refs'].items()),'财报版本')
    diffs={(r['security_id'],r['ordinal']) for r in read(GP/'差异逐键.json')}
    conflicts={(r['security_id'],r['ordinal']) for r in read(GP/'冲突引用.json') if r['ordinal'] is not None}
    stats=defaultdict(Counter);examples=[]
    with connect() as db:
        for year,digest in expected['parts'].items():
            guard(OUT,3<<30)
            p=OUT/year;z=PROOF.parent/year
            check(sha(p/'回执.json')==digest and sha(p/'复验.parquet')==read(p/'回执.json')['file'] and
                 sha(z/'复核.json')==read(PROOF)['parts'][year] and sha(z/'影响.parquet')==read(z/'复核.json')['sha256'],'分区')
            old={(purpose,sid,d):diff for purpose,sid,d,diff in db.execute('select purpose,id,d,difference from read_parquet(?)',[str(z/'影响.parquet')]).fetchall()}
            results=db.execute('select * from read_parquet(?)',[str(p/'复验.parquet')]).fetchall()
            selected={(purpose,sid,d):(t,hit,mask) for purpose,sid,d,t,hit,mask in results}
            check(len(selected)==len(results) and old.keys()<=selected.keys(),'重复或漏掉原复核键')
            for purpose,lane in [('ROC10','price188'),('NATR14','price77'),('MOM12_1','month56'),('GP_AT','fiscal')]:
                chunk=[v for v in files.values() if v['lane']==lane and v['month'].startswith(year)]
                pointers=[x['output' if lane=='fiscal' else 'scope'] for x in chunk]
                check(len(chunk)==12 and all(sha(Path(x['path']))==x['sha256'] for x in pointers),'原始键')
                extra=',annual_ordinals,quarter_ordinals' if lane=='fiscal' else ''
                cur=db.execute(f"""select security_id,observation_date,cutoff_utc{extra}
                  from read_parquet(?,hive_partitioning=false) order by security_id,observation_date""",[[x['path'] for x in pointers]])
                count=stats[purpose];last=None;seen=0
                while rows:=cur.fetchmany(50000):
                    for r in rows:
                        sec,d,cut=r[:3];i=idx[d];sid=int(sec.split(':')[1]);key=(purpose,sid,d)
                        if sid!=last:
                            n,base=mapping[sid];arr=data[n*3018:(n+1)*3018];last=sid;prev=None
                            if lane=='price77':events=prefix(arr,0 if year<'2018' else 1007)
                        if prev is not None and prev>=i:raise ValueError('观察日顺序')
                        prev=i;seen+=1;first=None;flag=0
                        if lane=='price188':flag,first=on_dates(arr,(i-10,i),4)
                        elif lane=='month56':flag,first=on_dates(arr,months[i],16)
                        elif lane=='price77':
                            for j,b in events:
                                if j>i:break
                                if first is None:first=j
                                flag|=b
                        else:
                            for ordinal in (r[3] or [])+(r[4] or []):
                                if (sec,ordinal) in diffs:flag|=16
                                if (sec,ordinal) in conflicts:flag|=32
                        flag|=base
                        if not flag:continue
                        hit=None if first is None else days[first]
                        if selected.pop(key,None)!=(cut,hit,flag):raise ValueError(('路由差异',key))
                        count['flagged']+=1
                        if lane!='fiscal':
                            if bool(old.get(key,0))!=bool(flag&4):raise ValueError(('数值变化差异',key))
                            count['legacy']+=int(key in old)
                            if key not in old and flag&3:
                                count['additional_presence']+=1
                                if len(examples)<40:examples.append([*key,hit,flag])
                            if key not in old and flag==8:count['additional_symbol_only']+=1
                check(seen==sum(x['scope']['rows'] for x in chunk),'覆盖')
                count['rows']+=seen
            check(not selected,'多余键')
            print(year,flush=True)
    check(all(stats[k][f]==s[f] for k,s in expected['stats'].items() for f in ['flagged','rows']),'总量')
    print(save_new(RESULT,dict(source=sha(FINAL_REPORT),program=sha(SCRIPT),plan=sha(PLAN),version=RULE,manual=VERSION,
        snapshot=V,counts=dict(stats),examples=examples,eligible=False,applied=0)),dict(stats))
if __name__=='__main__':
    with external_output_lock(M/'增量反查.lock'):run()
