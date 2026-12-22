"""Classify every one-sided quote in the legacy research universe, without backfilling."""
from pathlib import Path
from collections import Counter
import csv,json,re,zipfile
from center import M,V,read,sha,check,guard,external_output_lock
from governance import WORK,RULE,PLAN
from evidence import save_new,acquisition
from normalize import connect
from sec_snapshot import PACKAGE,RECEIPT
from symbol_filings import RAW
from review_amounts import clean
from symbol_effective import OUT as EVENTS
from symbol_effective_check import OUT as ACT,official
from quote_check import checked_manifest
from first_price_review import OUT as REG
from window_effect_check import PROOF as PRIOR
from window_inputs import bind
from window_zip_check import REPORT as ORIGINAL
from window_effect import OUT as EFFECT
from first_price_review import POLICY as BASE

SCRIPT=Path(__file__)
OUT=WORK/'首批缺口与市场沿革'/sha(SCRIPT)[:16]/PRIOR.parent.parent.name
REPORT=OUT/'原件核查.json'
POLICY=dict(BASE,目标='按每只股票逐日核实 2014 至 2025 年在旧主档范围内仅一侧存在的报价，分开代码、停牌、转场与单位拆分。',
    业务边界='原申报日期仅用于事后判断。更名不授权拼接，原档证券、单位和后继公司不推定相同。缺有效当时报送继续待查。',
    判断规则='两版主档同一永久编号只作为匹配候选。7 组单侧差异分别追溯监管或公司证据，检查旧侧隔离行和试算真实键。',
    独立验收='从两版行情直接重建逐日缺口，与压缩原件和独立窗口影响对照，原始申报核实编号、受理时刻和正文。',
    修复方法='保存查证依据与影响范围。无历史同类证券、同口径行情及复权依据不补值。')
DOCS={
 'NLST':('1282631/000110465918058591/a18-35064_18k.htm','will commence trading on the OTCQX','September 27, 2018'),
 'SPDC':('911650/000143774916023733/spdc20160115_8k.htm','Following the suspension of trading','January 21, 2016'),
 'SVA':('1084201/000119312526258534/sva-20251231.htm','halted since February 22, 2019','Trading of Sinovac'),
 'FIGR':('2064124/000206412426000009/figr-20251231.htm','September 11, 2025 (first day of trading)','total shareholder return'),
 'TNT':('1558924/000106299321008992/formrw.htm','Request for Withdrawal','Peak Fintech Group Inc.'),
 'BKHA':('2000775/000182912625000801/blackhawkacq_10k.htm','May 13, 2024','separately trade the ordinary shares'),
 'MACI':('2016221/000110465924079240/tm2419243d1_ex99-1.htm','July 17, 2024','separately trade the Company')}
ALIASES={'BKHA':('VESI',641563,'2024-05-13'),'MACI':('EVRL',641950,'2024-07-17')}
def filing_evidence():
    check(sha(PACKAGE)==read(RECEIPT)['digest']=='6afb3649c235d1d68e58e407c8221dd935b0c01888b09cb743f3281409195f31','SEC 原包')
    result={}
    with zipfile.ZipFile(PACKAGE) as z:
        for code,(s,*phrases) in DOCS.items():
            cik,acc,name=s.split('/')
            p=RAW/s
            m=p.with_suffix('.htm.json')
            rec=read(m)
            check(rec['url']=='https://www.sec.gov/Archives/edgar/data/'+s and rec['sha256']==sha(p)
                and rec['bytes']==p.stat().st_size,'原件 '+code)
            text=clean(p.read_text(errors='replace'))
            profile=json.loads(z.read('CIK'+cik.zfill(10)+'.json'))
            history=profile['filings']['recent']
            i,=[i for i,key in enumerate(history['accessionNumber']) if key.replace('-','')==acc]
            record={k:history[k][i] for k in ('accessionNumber','filingDate','acceptanceDateTime','primaryDocument','form')}
            check(int(profile['cik'])==int(cik) and (record['primaryDocument']==name or
                  (code=='MACI' and record['primaryDocument']=='tm2419243d1_8k.htm' and name=='tm2419243d1_ex99-1.htm')),'主体')
            result[code]=dict(cik=cik.zfill(10),ref=record,source=rec,receipt=sha(m),index=i,
                positions=[text.lower().index(v.lower()) for v in phrases])
    return result

def run():
    guard(OUT,8<<30)
    tnt=REG/'独立核对1.json'
    events=EVENTS/'事件.json'
    act=ACT/'行动.json'
    verified=ACT/'边界复核.json'
    check(sha(tnt)=='97c34fa3e93fe39dfa272583133e04d3e064cbeb0f175bdea41c25f648203b12'
        and sha(ORIGINAL)=='dc05d932946cd898497fbceb428e9721ec1dc16e4e3881cb81e826755f6e26d8'
        and sha(PRIOR)=='c28892f02964fd48937511ba9a437bd435a6a545b39c7b1af73ad9be5003e336'
        and sha(events)=='456d5b1406007cc4ca5c2abe0119ec681d88d7fdba7fa7a931cb506d5cce3493'
        and sha(verified)=='629e4e7c6e98c3387af05d75de0aca1c85afe0c479e62392ed3582601f367ef0'
        and sha(act)==read(verified)['refs'][act.name],'核查链')
    docs=filing_evidence()
    actions=checked_manifest('actions',acquisition()['tables'])
    aliases={}
    affected={}
    with connect() as db:
        c=bind(db)
        q=db.execute
        db.read_parquet(list(actions),hive_partitioning=False).create_view('actions')
        q("""create temp table selected as select id,old_code,new_code from mapping
             where old_code in ('SPDC','TNT','SVA','NLST','VESI','EVRL','FIGR')""")
        q("""create temp table gaps as with a as (
            select id,date,close,volume from old_prices join selected on ticker=old_code where date between '2014-01-02' and '2025-12-31'),
           b as (select id,date,close,volume from new_prices join selected on ticker=new_code where date between '2014-01-02' and '2025-12-31')
           select id,date,if(a.date is null,2,1) side,coalesce(a.close,b.close) price,coalesce(a.volume,b.volume) qty
           from a full join b using(id,date) where a.date is null or b.date is null""")
        cases=q("""select side,id,old_code,new_code,count(*),min(date),max(date),count(distinct price),countif(qty::double=0)
             from gaps join selected using(id) group by all order by 1,2""").fetchall()
        check([list(v[:5]) for v in cases]==read(ORIGINAL)['only'],'逐证券分母')
        code_map={r[0]:(r[1],r[2]) for r in q('select id,old_code,new_code from selected').fetchall()}
        original=ORIGINAL.parent/'数值位置.bin'
        data=original.read_bytes()
        check(sha(original)==read(ORIGINAL)['file'],'原包位图')
        ids={x[0]:i for i,x in enumerate(c['mapping'])}
        days=c['days']
        slots={(k,d,data[ids[k]*len(days)+j]) for k in code_map for j,d in enumerate(days) if data[ids[k]*len(days)+j] in (1,2)}
        check(len(slots)==4452 and slots==set(q('select id,date,side from gaps').fetchall()),'全部单侧键')
        for row in cases:
            _,sid,old,new,n,lo,hi,values,zero=row
            original_code={'VESI':'BKHA','EVRL':'MACI'}.get(old,old)
            cik=docs[original_code]['cik']
            check(q('select current_company_cik_candidate from base_master where permaticker=?',[str(sid)]).fetchall()==[(cik,)],'主体匹配 '+old)
            if old=='SVA':check(lo=='2019-02-25' and n==zero and values==1,'停牌')
            if old in ('NLST','SPDC'):
                start={'NLST':'2018-09-27','SPDC':'2016-01-21'}[old]
                changes=q("""select action,contraname from actions where ticker=? and date=? and action in ('exchangefrom','exchangeto') order by 1""",[old,start]).fetchall()
                check(changes==[('exchangefrom','NASDAQ'),('exchangeto','OTC')] and start<=lo,'转场')
            if old=='TNT':check(lo=='2021-09-10' and hi=='2021-09-21','TNT')
            if old=='FIGR':check(lo==hi=='2025-09-11' and zero==0,'首次报价')
        for code,(current,num,start) in ALIASES.items():
            event=str(num)+'-2026-11-23'
            original_action=read(act)[event]['original']
            note=read(events)[event]
            check(official(note)=='2026-11-23' and original_action['contraticker']==code and original_action['ticker']==current and
                  q("select date from actions where ticker=? and action='spacunitseparation'",[current]).fetchall()==[(start,)],'换股/拆分')
            pairs=q("""with pairs as (
                select a.date d,a.volume oldvol,b.volume newvol,a.open=b.open and a.high=b.high and a.low=b.low and a.close=b.close
                and a.closeadj=b.closeadj and a.closeunadj=b.closeunadj same_price
                from old_prices a join new_prices b using(date)
                join gaps g on a.date=g.date and g.id=? where a.ticker=? and b.ticker=?)
                select d<?,count(*),countif(same_price),countif(oldvol::double<>newvol::double),
                countif(oldvol::double<>newvol::double and newvol::double=round(oldvol::double,-3)),min(d),max(d)
                from pairs group by 1 order by 1""",[num,code,current,start]).fetchall()
            check(sum(r[1] for r in pairs)==sum(1 for v in slots if v[0]==num) and len(pairs)==2,'历史对应')
            aliases[code]=dict(candidate=current,effective=official(note),evidence=note['notice']['original'],separation=start,
                columns=['before_separation','keys','price_text_matches','volume_diff','matches_nearest_1000','from','to'],
                counts=[list(v) for v in pairs])
        cfg=read(EFFECT/'范围.json')
        check(sha(EFFECT/'范围.json')==read(EFFECT/'窗口复查.json')['binding'] and
              sha(EFFECT/'窗口复查.json')==read(PRIOR.parent/'范围.json')['source'],'试算')
        for lane in ('price188','price77','month56','fiscal'):
            paths=[v['output'] for v in cfg['files'].values() if v['lane']==lane]
            check(len(paths)==132 and all(sha(Path(r['path']))==r['sha256'] for r in paths),'逐月键')
            db.read_parquet([r['path'] for r in paths],hive_partitioning=False).create_view('trial',replace=True)
            col='reason' if lane=='fiscal' else 'numerical_status'
            affected[lane]=[list(v) for v in q(f"""select old_code,{col},count(*),min(observation_date),max(observation_date)
              from trial join selected on 'SHARADAR:'||id=security_id group by all order by all""").fetchall()]
        paths=[]
        for y,x in read(PRIOR)['parts'].items():
            part=PRIOR.parent/y/'复核.json'
            file=part.parent/'影响.parquet'
            check(sha(part)==x and sha(file)==read(part)['sha256'],'影响清单')
            paths.append(str(file))
        db.read_parquet(paths).create_view('imp')
        q("""create temp table improved as select * from imp where present='READY' and previous<>'VALID'""")
        db.read_parquet([v['output']['path'] for v in cfg['files'].values() if v['lane']=='price188'],hive_partitioning=False).create_view('roc')
        roc=flat(q("""select i.old_code,count(*),countif(r.lag_day<a.date),countif(i.d<a.date)
              from improved i join roc r on 'SHARADAR:'||i.id=r.security_id and r.observation_date=i.d
              left join actions a on a.ticker=i.old_code and a.action='spacunitseparation'
              where i.purpose='ROC10' group by 1 order by 1"""))
        monthly=flat(q("""with ends as (select max(d) m from unnest(?::varchar[]) u(d) group by left(d,7)),
               x as (select i.old_code,i.d,count(*) n,min(m) firstday,a.date sep from improved i join ends
                 on datediff('month',m::date,i.d::date) between 1 and 12 join actions a on i.old_code=a.ticker and a.action='spacunitseparation'
                 where i.purpose='MOM12_1' group by all)
               select old_code,count(*),countif(firstday<sep),min(n),max(n) from x group by 1 order by 1""",[days]))
        check(sum(v[1] for v in roc)==781 and sum(v[1] for v in monthly)==17 and all(r[-2:]==[12,12] for r in monthly),'新增输入位置')
    report=dict(program=sha(SCRIPT),plan=sha(PLAN),snapshot=V,version=RULE,policy=POLICY,source=sha(PRIOR),archives=sha(ORIGINAL),
        documents=docs,action_files=actions,tnt=sha(tnt),cases=[list(r) for r in cases],aliases=aliases,model_coverage=affected,
        roc_total_prior_before_current_before=roc,month_total_first_before_min_max=monthly,
        limits=['合并前后的代码只能作为候选。交易单位、普通股、后继公司、复权和真实可用时点须分别查证。',
         '场外报价不证明 Nasdaq 历史资格。停牌期间零量记录不能证明成交。TNT 缺行继续保留。'],
        eligible=False,corrected=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(REPORT,save_new(REPORT,report),roc,monthly,[v['counts'] for v in aliases.values()],flush=True)
def flat(result):
    return [list(v) for v in result.fetchall()]
if __name__=='__main__':
    with external_output_lock(M/'单侧行情资格复查.lock'):
        run()
