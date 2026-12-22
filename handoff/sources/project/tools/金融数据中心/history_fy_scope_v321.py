"""05. Scope the replicated year-label issue. No use of returns or retrospective edits."""
from annual_period_v321 import identify,clock,sha,read,write,check,guard,Path,bind,record,csvfile,task_check,external_output_lock,M,D,TemporaryDirectory
from verify_annual_period_v321 import AUDIT
from history_direct_ary_v321 import PROOF0,OUT as ARCH
from normalize import connect
from collections import defaultdict
from zipfile import ZipFile
import json
CODE=Path(__file__).resolve()
OUT=ARCH/('财年标签范围-'+sha(CODE)[:12])
REPORT=OUT/'影响范围.json'
def run(db,tmp):
    task_check()
    pins={}
    bind(AUDIT,'d67bac1f2bcceae56ab8713d41de26fb63d4614c1bbd626c771e1c4b16f6a99e',pins)
    bind(PROOF0,'a3d0f6572377d7b12ab23c4dc8ba1eebc45413578ab8c490484da7630c6b228f',pins)
    src=read(PROOF0)
    check(not src['returns_read'] and not src['labels_released'],'scope')
    for n in ('complete','evidence'):
        p=ARCH/(n+'.parquet')
        db.read_parquet(bind(p,src['files'][p.name],pins)).create_view(n)
    zpath,=[Path(k) for k in src['pins'] if k.endswith('/companyfacts.zip')]
    bind(zpath,'5a8acf04cd25239dbfe29fc63aef7ba7c2ab6bbbd831eb6c326f85370281473e',pins)
    q=db.execute
    q("""create temp table focus as select * from complete where status='ASSETS_NO_DIRECT_CONCEPT' and direct_gp='NO_DIRECT_CONCEPT'""")
    check(q('select count(*),count(distinct idx),count(distinct d),count(distinct cik) from focus').fetchone()==(10611,1026,132,393),'scope')
    check(not q("""select 1 from focus where accepted>cutoff or anchor>cutoff or first_close>cutoff or versions!=1
                   or revisions<>0 or origins<>1 or accession is null limit 1""").fetchall(),'no leakage')
    cur=q("""select * from evidence where idx in (select idx from focus) order by cik,idx""")
    keys=[x[0] for x in cur.description]
    by=defaultdict(list)
    for row in cur.fetchall():
        x=dict(zip(keys,row))
        check(x['currency']=='USD' and x['identity_ok'] and x['matches']==1 and not x['clock_conflict'],'key')
        by[x['cik']].append(x)
    output=['idx 永久ID 代码 CIK 申报编号 文件日 起日 期末 供应商年度 SEC年度 毛利USD 资产USD 结果'.split()]
    results=[]
    with ZipFile(zpath) as z:
        for cik,group in by.items():
            d=json.loads(z.read('CIK'+cik+'.json'),parse_float=D)
            check(int(d['cik'])==int(cik),'cik')
            for x in group:
                t=identify(d['facts'].get('us-gaap',{}),x)
                if not t:continue
                year,start,gp,assets=t
                match=bool(x['gp'] and x['assets'] and D(x['gp'])==gp and D(x['assets'])==assets>0)
                results.append((x['idx'],match))
                output.append([x['idx'],x['sid'],x['ticker'],cik,x['accession'],x['file_day'],start,x['reportperiod'],x['fiscalperiod'],
                     year,str(gp),str(assets),'金额对应，待原件复核' if match else '金额或正资产未对齐'])
    q('create temp table match0(idx bigint primary key,aligned boolean)')
    if results:db.executemany('insert into match0 values (?,?)',results)
    q("""create temp table slice0 as select f.*,case when aligned is null then '未取得同报年度标签对照'
            when not aligned then '金额或正资产未对齐' when route='ARY' and prior_period=reportperiod and g_rank is null then '旧年度分支限制保留'
            else '金额对应，待查原件' end diagnosis from focus f left join match0 using(idx)""")
    stats=q("""select diagnosis,count(distinct idx),count(distinct sid),count(distinct d),count(*),count(m_rank),countif(post_update)
       from slice0 group by 1 order by 1""").fetchall()
    check(sum(x[4] for x in stats)==10611,'no drop')
    csvfile(tmp/'财年标签.csv',output)
    csvfile(tmp/'历史影响.csv',['状态 申报键 证券 月份 股票月 其中动量有值 后更新'.split()]+stats)
    q("""copy (select d,sid,ticker_hint,idx,accession,diagnosis,post_update,m_rank is not null momentum,
           first_close,anchor,cutoff from slice0 order by d,sid) to ? (format parquet,compression zstd)""",[str(tmp/'月份.parquet')])
    check(q("""select count(*),count(distinct (d,sid)) from read_parquet(?)""",[str(tmp/'月份.parquet')]).fetchone()==(10611,10611),'readback')
    result=dict(code=sha(CODE),identify=sha(CODE.with_name('annual_period_v321.py')),pins=pins,files={p.name:sha(p) for p in tmp.iterdir()},
       labels=len(results),aligned=sum(int(x[1]) for x in results),stats=[list(x) for x in stats],formal=False,returns_read=False,labels_released=0,
       scope='仅限原 132 个月已过资格与版本检查但毛利资产均未命中直接概念键。SEC 与供应商财年标签不同，两项同一份年报且数额一致只用于定位，仍需核原件和下游影响，不能回填当时到达或直接修改历史榜。')
    write(tmp/REPORT.name,result)
    if not OUT.exists():tmp.rename(OUT)
    check(read(REPORT)==result and all(sha(OUT/k)==v for k,v in result['files'].items()),'check')
    record('05',REPORT)
    print(REPORT,sha(REPORT),len(results),result['aligned'],stats)
if __name__=='__main__':
    guard(OUT,2<<30)
    with external_output_lock(M/'V3.2.lock'),connect() as db,TemporaryDirectory(dir=ARCH) as td:run(db,Path(td))
