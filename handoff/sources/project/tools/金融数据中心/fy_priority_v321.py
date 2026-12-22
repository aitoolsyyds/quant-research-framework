"""05. Counterfactual ranks only to prioritize SEC filing review. No release or outcomes."""
from history_fy_scope_v321 import REPORT as SAMPLE,OUT as BASE,ARCH
from rank_direct_ary_v321 import RANKS,attach_data,ratio,twice,positions,win,a
from verify_trial_v32 import rows
from center import M,guard,external_output_lock,sha,read,write,check
from trial_v32 import bind,task_check,csvfile,record,clock
from normalize import connect
from sec_snapshot import RECEIPT,verify
from settlement_index_check import PACKAGE,filings
from fractions import Fraction
from itertools import groupby
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile
from collections import Counter,defaultdict
import re
SCRIPT=Path(__file__).resolve()
OUT=BASE/('原件优先级-'+sha(SCRIPT)[:12])
REPORT=OUT/'范围.json'
METH=['g','cm','cg','eq']
NAMES=['毛利','同池动量','同池毛利','同池等权']
def prep(db):
    task_check()
    pins={}
    bind(SAMPLE,'705e77c5b081282083cbf452a3397140e839e0ca61db04d301e7276a48b17640',pins)
    bind(RANKS,'8b998184de5775a54d41b874bc3bae331b44df89e137b41bc44c19ebf8767cdd',pins)
    for p in [SAMPLE,RANKS]:
        check(not read(p)['returns_read'] and not read(p)['labels_released'],'seal')
    for p,n,v in [(SAMPLE,'月份','monthkeys'),(RANKS,'月末全榜','baseline')]:
        db.read_parquet(bind(p.parent/(n+'.parquet'),read(p)['files'][n+'.parquet'],pins)).create_view(v)
    db.read_csv(bind(BASE/'财年标签.csv',read(SAMPLE)['files']['财年标签.csv'],pins),header=True,all_varchar=True).create_view('labels0')
    attach_data(db,pins)
    q=db.execute
    q("""create temp view cases0 as select b.*,k.diagnosis,k.diagnosis='金额对应，待查原件' as extra,board.x,board.y
        from baseline b join board using(d,sid) left join monthkeys k using(d,sid,idx,accession)""")
    check(q("""select count(*),count(distinct(d,sid)),countif(extra),count(distinct idx) filter(extra),countif(extra and
       (status!='ASSETS_NO_DIRECT_CONCEPT' or g_rank is not null or direct_gp!='NO_DIRECT_CONCEPT' or coalesce(try_cast(assets as bigint),0)<=0
        or accepted>cutoff or anchor>cutoff or first_close>cutoff or revisions!=0 or versions!=1 or origins!=1))
        from cases0""").fetchall()==[(346942,346942,3467,403,0)],'membership')
    check(q("""select count(*),countif(e.cik!=l.CIK or e.accession!=l.申报编号 or e.sid!=l.永久ID or e.reportperiod!=l.期末
       or e.fiscalperiod[:4]=l.SEC年度 or e.file_day!=l.文件日 or ltrim(l.毛利USD,chr(39))::bigint is distinct from try_cast(e.gp as bigint)
       or ltrim(l.资产USD,chr(39))::bigint is distinct from try_cast(e.assets as bigint)) from labels0 l join evidence e on e.idx=l.idx::bigint
       where l.结果='金额对应，待原件复核'""").fetchall()==[(405,0)],'original amounts')
    return pins

def calculate(db,eligible):
    q=db.execute
    values=q("""select d,sid,gp,assets,m_rank,x,y,idx,coalesce(extra,false),g_rank,cm_rank,cg_rank,eq_rank
           from cases0 where g_rank is not null or extra order by d,sid""").fetchall()
    entries=[]
    for d,batch in groupby(values,lambda v:v[0]):
        group=[v for v in batch if not v[8] or v[7] in eligible]
        gp={v[1]:Fraction(int(v[2]),int(v[3])) for v in group}
        mom={v[1]:ratio(v[5],v[6]) for v in group if v[4]}
        g=twice(gp)
        cm=twice(mom)
        cg=twice({s:gp[s] for s in mom})
        eq={s:cm[s]+cg[s] for s in mom}
        pts=[g,cm,cg,eq]
        order=[positions(v) for v in pts]
        for v in group:
            sid=v[1]
            r=[d,sid,v[7],v[8]]
            for j,(part,pos) in enumerate(zip(pts,order)):
                r.extend([pos.get(sid),part.get(sid),len(part)])
                if not eligible:check(pos.get(sid)==v[9+j],'baseline rank '+d)
            entries.append(r)
    cols=['d','sid','idx','added']+[k+'_'+field for k in METH for field in ['pos','mid','n']]
    types=['varchar','varchar','bigint','boolean']+['integer']*12
    q('create or replace temp table scan as select '+','.join('unnest(?::'+t+'[]) '+n for n,t in zip(cols,types)),[list(c) for c in zip(*entries)])
    q("""create or replace temp table changes as select c.d,c.sid,c.idx,c.ticker_hint,c.cik,c.accession,c.post_update,
        c.g_rank,c.cm_rank,c.cg_rank,c.eq_rank,s.* exclude(d,sid,idx)
        from cases0 c join scan s using(d,sid,idx)""")
    check(q("select count(*)=count(distinct(d,sid)),countif(not added),count(distinct d) from changes").fetchall()==[(True,89716,132)],'whole board')
    return q("""select count(*),countif(added),countif(added and eq_pos is not null),
       countif(added and g_pos<=20),countif(added and eq_pos<=20) from changes""").fetchall()[0]

def locate(db,pins):
    check(verify()=='1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0','sec package')
    bind(PACKAGE,'6afb3649c235d1d68e58e407c8221dd935b0c01888b09cb743f3281409195f31',pins)
    pins[str(RECEIPT)]=sha(RECEIPT)
    result=[]
    src=db.execute("""select e.idx,e.ticker,e.cik,e.accession,e.accepted,e.file_day,e.reportperiod,e.fiscalperiod,l.SEC年度,l.起日,e.gp,e.assets,
      countif(g_pos<=20 or eq_pos<=20) direct,countif(cm_pos<=20 or cg_pos<=20) paired,
      countif(added) observations,countif(post_update) updates
      from evidence e join labels0 l on l.idx::bigint=e.idx left join (select * from changes where added) c on e.idx=c.idx
      where l.结果='金额对应，待原件复核' group by all order by e.cik,e.idx""").fetchall()
    with ZipFile(PACKAGE) as z:
        for cik,group in groupby(src,lambda v:v[2]):
            docs={v[0]:v for v in filings(z,cik,'10-K')}
            for idx,t,cik,acc,ts,fd,rp,fy,fysec,start,gp,assets,direct,paired,n,u in group:
                entry=docs.get(acc)
                valid=entry and entry[1]=='10-K' and entry[3]==fd and entry[4]==rp and clock(entry[5])==ts and re.fullmatch(r'[\w.-]+\.(htm|txt)',entry[6])
                rel=str(int(cik))+'/'+acc.replace('-','')+'/'+entry[6] if valid else ''
                priority=1 if direct else 2 if paired else 3 if n else 4
                result.append([idx,t,cik,acc,fd,start,rp,fy,fysec,gp,assets,priority,direct or 0,paired or 0,n or 0,u or 0,rel])
    check(len(result)==405 and len({r[0] for r in result})==405,'405')
    return sorted(result,key=lambda v:(v[11],-v[12],-v[13],v[0]))
def run(db,tmp):
    pins=prep(db)
    calculate(db,set())
    n=calculate(db,{x[0] for x in db.execute('select distinct idx from cases0 where extra').fetchall()})
    queue=locate(db,pins)
    csvfile(tmp/'申报核查顺序.csv',['idx 代码 CIK 申报编号 披露日 起日 期末 年度 SEC年度 毛利USD 资产USD 优先级 单项或等权前20月 同池单项前20月 可能影响月 后更新月 原件路径'.split()]+queue)
    db.execute('copy (select * from changes where added order by d,sid) to ? (format parquet,compression zstd)',[str(tmp/'定位.parquet')])
    by=Counter(x[11] for x in queue)
    info=dict(code=sha(SCRIPT),pins=pins,files={p.name:sha(p) for p in tmp.iterdir()},counts=list(n),priority={str(k):v for k,v in by.items()},
       located=sum(bool(r[-1]) for r in queue),formal=False,returns_read=False,labels_released=0,
       scope='仅用于排定验证顺序。保留旧年度分支限制，未见独立原件前不提升质量。前20按每份年报覆盖月份去重，按原口径全月重排。')
    write(tmp/REPORT.name,info)
    if not OUT.exists():tmp.rename(OUT)
    check(read(REPORT)==info and all(sha(OUT/k)==v for k,v in info['files'].items()),'readback')
    record('05',REPORT)
    print(REPORT,sha(REPORT),by,n,info['located'])
if __name__=='__main__':
    guard(OUT,3<<30)
    with external_output_lock(M/'V3.2.lock'),connect() as db,TemporaryDirectory(dir=BASE) as tmp:run(db,Path(tmp))
