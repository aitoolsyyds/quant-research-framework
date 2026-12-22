"""04. Public short-volume and Form 4 evidence against daily ranges only. Never a fill or an opening print."""
from quote_date_cluster_v321 import (DEST as PRIOR,AUDIT,DAYS,PROOF,SAVE,task_check,M,read,bind,sha,
    guard,Path,check,write,csvfile,record,connect,external_output_lock,TemporaryDirectory,K,STOCK,RAW,ACTIONS,FIXED,extract,mask,R,groupby,Counter)
from quote_triangle_v321 import RESULT
from opening_basis_v321 import TICK
from event_tape import ROOT as FIN,HEAD,URL
from insider_index import INDEX
from insider_sources import ROOT as INS
from collections import defaultdict
from datetime import date
import csv,re
CODE=Path(__file__).resolve()
DEST=PRIOR/('监管交叉-'+sha(CODE)[:12])
REPORT=DEST/'监管交叉.json'
SEC=INDEX/'索引对账.json'
def seed(db):
    pins={}
    task_check()
    for p,h in [(AUDIT,'4cfe99ab390193bc455b122eaa7e7287365d84a69e2056969e6303b7d45d0f03'),
                (RESULT,'7cf5ab28c4caf5c74a09b414323315619c01701618a2a031611a62534d7c2965'),
                (SEC,'818a8e3300a8b525cb7293e337cb35045f4342a54e465f169840784b6d371a27')]:
        bind(p,h,pins)
    for m in (K/'规则与范围.json',K/'raw.json',STOCK,ACTIONS,TICK):bind(m,FIXED[m],pins)
    for p,n,v in [(AUDIT,'同日逐项.csv','panel'),(RESULT,'短线前20主期限.csv','front')]:
        db.read_csv(bind(p.parent/n,read(p)['files'][n],pins),sample_size=-1).create_view(v)
    for m,v in [(STOCK,'s'),(ACTIONS,'corp'),(TICK,'master')]:
        files=[bind(Path(k),h,pins) for k,h in read(m)['files'].items() if m!=STOCK or any('year='+str(y)+'/' in k for y in range(2015,2024))]
        db.read_parquet(files,hive_partitioning=False).create_view(v)
    db.read_parquet(bind(K/'raw.parquet',read(K/'raw.json')['sha256'],pins)).create_view('r')
    q=db.execute
    q("""create temp table keys0 as with fixed as (select ticker,dt,bits from panel qualify count(bits) over(partition by ticker)=5),
       targets as (select ticker,dt,bits,bits is not null control,sid prior_id,coalesce(front,false) affected
                   from fixed full join front using(ticker,dt))
       select k.*,m.permaticker::bigint sid,split_part(secfilings,'CIK=',2) cik
       from targets k left join master m on k.ticker=m.ticker and m."table"='stocks'""")
    check(q("""select count(*),count(distinct(ticker,dt)),countif(control),countif(affected),countif(affected and control),
        countif(prior_id<>sid),countif(sid is null) from keys0""").fetchall()==[(7886,7886,7310,595,19,0,0)],'key union')
    return pins

def cnms(days,pins):
    lookup={}
    for d in sorted(days):
        f=FIN/('CNMSshvol'+d.replace('-','')+'.txt')
        if not f.exists():continue
        meta=f.with_suffix('.json')
        bind(meta,sha(meta),pins)
        data=read(meta)
        check(data['url']==URL+f.name and data['path']==str(f),'daily path')
        bind(f,data['sha256'],pins)
        lines=f.read_text(encoding='ascii').splitlines()
        check(lines[0].split('|')==HEAD and int(lines[-1])==len(lines)-2,'FINRA footer '+d)
        keep={}
        for i,line in enumerate(lines[1:-1],2):
            day,t,short,exempt,volume,fac=line.split('|')
            check(day==d.replace('-','') and int(volume)>=0,'FINRA date')
            if t not in days[d]:continue
            check(t not in keep,'FINRA duplicates')
            keep[t]=(int(volume),i)
        lookup[d]=keep
    return lookup

def quotes(db,td,pins):
    q=db.execute
    data=q("""select k.ticker,k.dt::varchar,k.sid,k.cik,k.control,k.affected,k.bits,r.ordinal,r.flags,
       s.open,s.high,s.low,s.close,s.volume,s.closeunadj from keys0 k join s on k.ticker=s.ticker and k.dt::varchar=s.date
       join r on r.ticker=k.ticker and r.date=s.date order by 1,2""").fetchall()
    check(len(data)==7886,'joined')
    splits=defaultdict(list)
    for t,d,v in q("""select ticker,date,value from corp where action='split' and ticker in (select ticker from keys0) order by 2""").fetchall():
        splits[t].append((d,R(v)))
    dates=defaultdict(set)
    for t,d,*_ in data:dates[d].add(t)
    tape=cnms(dates,pins)
    catalog=read(K/'规则与范围.json')['sources']['raw']
    bykey={}
    rows=[]
    for t,g in groupby(data,lambda r:r[0]):
        p=RAW.parent/'raw'/(t+'.csv')
        bind(p,catalog[t]['sha256'],pins)
        lines=p.read_bytes().splitlines()
        for sym,d,sid,cik,control,top,old,i,flags,o,h,l,c,v,u in g:
            z=extract(lines,i,d)
            vol=R(lines[i-1].decode('ascii').split(',')[-1])
            mult=R(1)
            for dt,f in splits[t]:
                if dt>d:mult*=f
            x=[R(n)*mult for n in (o,h,l,c)]
            b=mask(x,z)
            check(not (flags&15) and (not control or (old==b and mult==1)),'control match')
            bykey[t,d]=(x,z,cik,control,top,b,sid,mult)
            value,ln=tape.get(d,{}).get(t,(None,None))
            status='NO_FILE' if d not in tape else 'NO_EXACT_SYMBOL' if value is None else 'LINK_ONLY'
            primary=None if value is None or mult!=1 else value>R(v)
            ref=None if value is None else value>vol
            rows.append([t,d,sid,cik,control,top,b,str(mult),status,ln,primary,ref])
    check(len(bykey)==7886,'quote duplicates')
    csvfile(td/'全键量价索引.csv',[('ticker dt sid cik control front bits multiplier cnms cnms_row over_primary over_ref').split()]+rows)
    db.read_csv(str(td/'全键量价索引.csv'),sample_size=-1).create_view('volume_cmp')
    volume=q("""select dt::varchar,count(*),count(cnms_row),countif(over_primary),countif(over_ref),
           countif(over_ref and bits%2=1),countif(over_ref and front and bits%2=1) from volume_cmp
           where control group by all order by 1""").fetchall()
    csvfile(td/'同组监管量对照.csv',[['行情日','固定代码','FINRA有同码','报送量大于主源','报送量大于参考源','后者且开盘超限','其中前20']]+volume)
    status=q("""select cnms,count(*),count(over_primary),countif(over_primary),countif(over_ref),
           countif(over_ref and bits%2=1) from volume_cmp where front group by all order by 1""").fetchall()
    return bykey,dict(tape_files=len(tape),requested_dates=len(dates),volume=[list(r) for r in volume],
        front_volume=[list(r) for r in status],front_columns='报送状态 键数 无后续净倍率可比较 其中主源量更低 参考量更低 其中开盘有分歧'.split())

def insider(db,td,pins,bykey):
    q=db.execute
    files=defaultdict(list)
    for part,h in sorted(read(SEC)['quarters'].items()):
        m=INDEX/part/'manifest.json'
        bind(m,h,pins)
        r=read(m)
        check(r['quarter']==part,'quarter')
        for table in ('SUBMISSION','NONDERIV_TRANS'):
            files[table].append(bind(m.parent/(table+'.parquet'),r['tables'][table]['sha256'],pins))
    for n,paths in files.items():db.read_parquet(paths,hive_partitioning=False,filename=True).create_view(n)
    q("""create temp table found as with tr as
        (select *,try_strptime(TRANS_DATE,'%d-%b-%Y')::date dealday,split_part(filename,'/',-2) part
         from NONDERIV_TRANS where TRANS_CODE in ('S','P')),
        issuer as (select *,split_part(filename,'/',-2) part from SUBMISSION)
        select k.ticker,k.dt::varchar trade_day,tr.part,tr.accession_number,issuer.issuercik,issuer.filing_date,
        issuer.document_type,tr.nonderiv_trans_sk,tr.security_title,tr.trans_code,tr.trans_pricepershare,
        tr.trans_pricepershare_fn,tr.trans_shares_fn,tr.trans_date_fn,tr.trans_shares
        from tr join issuer using(part,accession_number) join keys0 k on k.dt=tr.dealday and k.ticker=upper(issuer.issuertradingsymbol)
        order by k.dt,k.ticker,tr.accession_number,tr.nonderiv_trans_sk""")
    rows=[]
    for t,d,part,acc,cik,filing,form,num,title,kind,px,pnote,snote,dnote,size in q('select * from found').fetchall():
        x,z,expected,control,top,b,sid,mult=bykey[t,d]
        known=bool(cik and expected and cik.isdigit() and expected.isdigit() and int(cik)==int(expected))
        p=R(px) if px and re.fullmatch(r'[0-9]+(?:[.][0-9]+)?',px) else None
        if not p:which='NO_PRICE'
        else:which={ (True,True):'BOTH',(True,False):'PRIMARY_ONLY',(False,True):'REFERENCE_ONLY',(False,False):'NEITHER'}[x[2]<=p<=x[1],z[2]<=p<=z[1]]
        rows.append([t,d,sid,control,top,b,part,acc,cik,known,filing,form,num,title,kind,pnote,snote,dnote,which])
    csvfile(td/'监管申报范围.csv',['ticker dt sid control front bits part acc issuer_cik cik_match filed form row_id title kind price_note share_note date_note inside_range'.split()]+rows)
    db.read_csv(str(td/'监管申报范围.csv'),sample_size=-1,header=True).create_view('ranges')
    check(q("select count(*),count(distinct(part,acc,row_id)) from ranges").fetchall()==[(len(rows),len(rows))],'SEC rows')
    summary=q("""select dt::varchar,count(*),count(distinct ticker),countif(cik_match),countif(inside_range='PRIMARY_ONLY'),
        countif(inside_range='REFERENCE_ONLY'),countif(inside_range='NEITHER'),countif(inside_range='NO_PRICE'),
        countif(inside_range='PRIMARY_ONLY' and bits%2=1) from ranges where control group by all order by 1""").fetchall()
    csvfile(td/'同组申报价格对照.csv',[['行情日','买卖记录','代码数','CIK相同','仅在主源内','仅在参考内','两者均不符','未定价','仅在主源内且开盘超限']]+summary)
    fs=q("""select inside_range,count(*),count(distinct(ticker,dt)),countif(cik_match),countif(bits%2=1) from ranges where front group by all order by 1""").fetchall()
    return dict(quarters=len(read(SEC)['quarters']),transactions=len(rows),form_daily=[list(r) for r in summary],front_forms=[list(r) for r in fs])

if __name__=='__main__':
    guard(DEST,4<<30)
    with external_output_lock(M/'V3.2.lock'),connect() as db,TemporaryDirectory(dir=PRIOR) as tmp:
        td=Path(tmp)
        pins=seed(db)
        keys,stats=quotes(db,td,pins)
        stats.update(insider(db,td,pins,keys))
        result=dict(code=sha(CODE),pins=pins,files={p.name:sha(p) for p in td.iterdir()},stats=stats,formal=False,
         returns_read=False,applied=0,labels_released=0,
         note='FINRA CNMS 日报按同代码对应，比较股数，仅为口径线索。SEC 季包按申报代码和交易日搜索非衍生 P/S，保留修订和重复披露，不视为独立成交。CIK 与当前目录对照。未确认证券、私人交易、成交时段或汇总价格。区间比较无容差，不能替代开盘证据。',
         unavailable='FINRA 官网列出 202104 月包。FNSQsh202104_1.zip HEAD 403，FNYXsh202104.zip GET 403 1010，未取得逐笔，不绕过或重复请求。')
        write(td/REPORT.name,result)
        if not DEST.exists():td.rename(DEST)
        check(read(REPORT)==result and all(sha(DEST/k)==h for k,h in result['files'].items()),'saved')
        record('04',REPORT)
        print(REPORT,sha(REPORT),stats)

