"""Rebuild top membership directly from all annual rank partitions and date replacements."""
import csv,re,statistics
from collections import defaultdict
from pathlib import Path
from center import M,sha,read,check,guard,external_output_lock
from trial_v32 import bind,record,task_check
from normalize import connect
from evidence import save_new
from history_members_v321 import REPORT,OUT,RANKS,RESULT,INDEX,PROOF
from show_issuer_history_v321 import PANEL
CODE=Path(__file__).resolve()
VERIFY=OUT/('底表独验-'+sha(CODE)[:12]+'.json')

def table(path):
    with path.open(encoding='utf-8-sig',newline='') as f:return list(csv.DictReader(f))
def segment(d):
    return 'development' if d[:4]<='2020' else 'comparison' if d[:4]<='2023' else 'retrospective'
def main(db):
    task_check()
    guard(OUT,2<<30)
    pins={}
    bind(REPORT,'4d7001d09fb17d12aa32c9a5b0284e4ca2e30521b3a6e96c9d7ce46f28d79849',pins)
    proof=read(REPORT)
    for k,h in proof['pins'].items():check(sha(Path(k))==h,k)
    for n,h in proof['files'].items():check(sha(OUT/n)==h,n)
    check(sha(PANEL)==read(RESULT)['pins'][str(PANEL)],'panel')
    pins[str(PANEL)]=sha(PANEL)
    def src(meta,n):
        return bind(meta.parent/n,read(meta)['files'][n],pins)
    db.read_parquet(src(RESULT,'patch.parquet')).create_view('patch')
    db.read_parquet(src(RANKS,'月末全榜.parquet')).create_view('annual')
    q=db.execute
    by=defaultdict(dict)
    for lane,name,kind,branches in [('long','月末','原年季混合',['cm','cg','eq']),('short','每日','日线',['up','down'])]:
        db.read_parquet([src(PANEL,str(y)+name+'.parquet') for y in range(2015,2026)]).create_view('base0',replace=True)
        cols=','.join(b+'_rank' for b in branches)
        q(f"""create or replace temp view patched as with updates as (select * from patch where freq='{lane}')
          select d,sid,{cols} from base0 where d not in (select d from updates)
          union all select d,sid,{cols} from updates""")
        check(q('select count(*)=(select count(*) from base0) from patched').fetchall()==[(True,)],'rows')
        for view,v in [('patched',kind)]+([('annual','年报直核')] if lane=='long' else []):
            for b in branches:
                for d,s,r in q(f'select d,sid,{b}_rank from {view} where {b}_rank between 1 and 20').fetchall():
                    group=by[v,b,str(d)]
                    check(r not in group,'duplicate')
                    group[r]=s
    check(len(by)==6324 and sum(map(len,by.values()))==126084,'full seats')
    for meta,n,field,ver in [(INDEX,'历史诊断前20.csv','永久ID','原年季混合'),(PROOF,'月末前20.csv','永久号','年报直核')]:
        for x in table(meta.parent/n):
            b=x['分支']
            if b in ('m','g'):continue
            v='日线' if b in ('up','down') else ver
            check(by[v,b,x['日期']][int(x['名次'])]==x[field],'rank')
    shifts=table(OUT/'相邻名单.csv')
    last={}
    totals=defaultdict(list)
    possible=defaultdict(int)
    check(len(shifts)==len({(r['版本'],r['分支'],r['日期']) for r in shifts})==len(by),'dates')
    for r in sorted(shifts,key=lambda z:z['日期']):
        v,b,d=r['版本'],r['分支'],r['日期']
        prev=last.get((v,b),'')
        cur=set(by[v,b,d].values())
        before=set(by[v,b,prev].values()) if prev else set()
        check(r['上期日期']==prev and r['样本段']==segment(d),'order')
        same=bool(prev and segment(prev)==segment(d))
        valid=same and len(before)==len(cur)==20
        check(int(r['同段可比'])==int(valid),'break')
        for e in (segment(d),'all'):
            possible[v,b,e]+=int(same)
            if valid:totals[v,b,e].append(20-len(cur.intersection(before)))
        if valid:
            check(r['新增永久号']=='|'.join(sorted(cur-before)) and r['移出永久号']=='|'.join(sorted(before-cur)),'identities')
            check(int(r['留存'])==len(cur&before) and int(r['新增'])==int(r['移出'])==len(cur-before) and int(r['新增占20席%'])==5*len(cur-before),'share')
        else:check(not r['新增'] and not r['移出'],'no fill')
        last[v,b]=d
    sums=table(OUT/'更替汇总.csv')
    check(len(sums)==len(totals)==32,'summaries')
    html=(OUT/'历史五榜对照.html').read_text()
    for row in sums:
        v,b,k,n,m,avg,pct,med,allnew,same,*cost=row.values()
        sample=totals[v,b,k]
        check((int(n),int(m),float(med),int(allnew),int(same))==(possible[v,b,k],len(sample),statistics.median(sample),sample.count(20),sample.count(0)),'counts')
        mu=sum(sample)/len(sample)
        check(abs(float(avg)-mu)<1e-6 and abs(float(pct)-5*mu)<1e-6,'mean')
        for rate,res in zip((5,10,25,50),cost,strict=True):
            check(abs(sum(x*2*rate/20 for x in sample)/len(sample)-float(res))<1e-6,'cost')
        check(f'{mu:.2f} 只' in html and f'{n if len(n)<4 else format(int(n),",")}</td>' in html,'page')
    check(all((OUT/x).is_file() for x in re.findall('href="([^"]+)"',html)),'links')
    db.read_parquet(src(RESULT,'combined.parquet')).create_view('original')
    db.read_parquet(src(RANKS,'同池窗口.parquet')).create_view('annual_w')
    q("""create temp view expected as select '年报直核' ver,* from annual_w union all
      select case freq when 'long' then '原年季混合' else '日线' end ver,* from original""")
    q('create temp table actual as select * from expected limit 0')
    q('copy actual from ? (format csv,header)',[str(OUT/'逐窗核对.csv')])
    for a,b in [('actual','expected'),('expected','actual')]:
        check(not q(f'select * from {a} except all select * from {b} limit 1').fetchall(),'windows')
    stats=defaultdict(list)
    for r in table(OUT/'逐窗核对.csv'):
        stats[tuple(r[k] for k in ('ver','branch','cohort','horizon','reason'))].append(r)
    for r in table(OUT/'分段与期限.csv'):
        *label,=r.values()
        block=stats.pop(tuple(label[:5]))
        def cnt(*ks):return sum(any(float(x[k])>0 for k in ks) for x in block)
        counts=[len(block),sum(float(x['seats'])<20 for x in block)]
        for p in ('','top_'):
            counts.extend(cnt(p+k) for k in ('missing','zero_volume','bad_open','bad_volume','large_diff','has_end_event'))
        counts.extend(cnt(p+'missing',p+'zero_volume') for p in ('','top_'))
        check(counts==list(map(int,label[5:])),'indicators')
    check(not stats,'coverage')
    result=dict(program=sha(CODE),pins=pins,boards=len(by),positions=sum(map(len,by.values())),windows=25296,changes=len(shifts),summary=len(sums),
            formal=False,returns_read=False,labels_released=0,scope='按底层名次和整日替换独立重建前列、名单差集、假设摩擦、分段统计及窗口标志。未核实收益。')
    print(VERIFY,save_new(VERIFY,result))
    record('05',VERIFY)
if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'),connect() as db:main(db)
