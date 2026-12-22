"""Dated filing industry and asset scale for the frozen development panel. No outcomes."""
import re
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from xml.etree import ElementTree as ET
from returns_v40 import M,guard,check,external_output_lock,connect,read,write,now,sha
from verify_returns_v40 import X
from long_common_v40 import OUT as L,RANKS,METAS
from fiscal_fsds import RAW
import fiscal_numeric as fn
from terminal_docs_v32 import RAW as DOCS,verify_doc

CODE=Path(__file__).resolve()
OUT=X/('行业与规模-'+sha(CODE)[:12])
COMMON='9bbffa6668cbda007ef803b53dfe3681b657b4accbec699ab4a9a3d31b96a8e8'
def filing(cik,acc,period,assets,pin):
    rel=str(int(cik))+'/'+acc.replace('-','')+'/'+acc+'.txt'
    p=DOCS/rel
    pin(p,verify_doc(rel)['sha256'])
    data=p.read_bytes()
    head=data.split(b'</SEC-HEADER>',1)[0]
    check(acc.encode() in head and re.search(rb'CENTRAL INDEX KEY:\s*'+cik.encode()+rb'\b',head),acc)
    sic=re.findall(rb'STANDARD INDUSTRIAL CLASSIFICATION:[^\n]*\[(\d{4})\]',head)
    stamp=re.search(rb'<ACCEPTANCE-DATETIME>(\d{14})',head)[1].decode()
    filed=re.search(rb'FILED AS OF DATE:\s*(\d{8})',head)[1].decode()
    check(len(sic)==1 and re.search(rb'CONFORMED SUBMISSION TYPE:\s*10-K\s',head)
        and re.search(rb'CONFORMED PERIOD OF REPORT:\s*'+period.replace('-','').encode(),head),acc)
    ins=[part.split(b'<XBRL>',1)[1].split(b'</XBRL>',1)[0].strip() for part in data.split(b'<DOCUMENT>')
         if b'<TYPE>EX-101.INS\n' in part[:250] and b'<XBRL>' in part]
    check(len(ins)==1 and b'<!DOCTYPE' not in ins[0],acc)
    root=ET.fromstring(ins[0])
    contexts={c.get('id') for c in root.findall('{*}context') if c.findtext('.//{*}identifier','').strip()==cik
              and c.findtext('.//{*}instant','').strip()==period and c.find('.//{*}segment') is None and c.find('.//{*}scenario') is None}
    units={u.get('id') for u in root.findall('{*}unit') if len(u)==1 and u.findtext('{*}measure','').strip().endswith(':USD')}
    facts=[a for a in root.findall('{*}Assets') if 'us-gaap' in a.tag and a.get('contextRef') in contexts and a.get('unitRef') in units]
    check({Decimal(a.text) for a in facts}=={assets},(acc,assets,[a.text for a in facts]))
    return (acc,sic[0].decode(),stamp,filed,','.join(a.get('contextRef') for a in facts))

def run(db,td):
    pins={}
    def pin(p,h):
        check(sha(p)==h,p)
        pins[str(p)]=h
        return str(p)
    pin(L/'复验.json',COMMON)
    pin(RANKS,METAS[RANKS])
    db.read_parquet(pin(L/'同池键与证据.parquet',read(L/'复验.json')['files']['同池键与证据.parquet'])).create_view('u')
    db.read_parquet(pin(RANKS.parent/'月末全榜.parquet',read(RANKS)['files']['月末全榜.parquet'])).create_view('m')
    v=RAW.parent/'derived/fsds_filing_sic_vintages.csv.gz'
    db.read_csv(pin(v,'ca51a75bc7b305ccbbff6ffbbb4a9d88a49c4057ed8411fa8250f082ee9e4ee9'),all_varchar=True,header=True).create_view('s')
    meta=fn.OUT/'金额原件.json'
    pin(meta,'b705e11f907323365e643476258d803bd41d00cb7fe49724e645575bb5cfd403')
    files=[]
    for name,h in read(meta)['parts'].items():
        if '2013q4.zip'<=name<='2020q3.zip':
            p=fn.OUT/Path(name).stem/'回读.json'
            pin(p,h)
            files.append(pin(p.parent/'hits.parquet',read(p)['files']['hits.parquet']))
    db.read_parquet(files).create_view('h')
    q=db.execute
    q("set timezone='America/New_York'")
    q("""create temp table t as select u.d,u.sid,u.ticker,u.cm,u.cg,u.eq,u.scored_n,u.tier,u.adv20,
        u.cik,u.accession,u.accepted,u.cutoff,m.reportperiod,m.file_day,m.assets::decimal(38,4) assets_usd,
        s.sic fs_sic,s.period fs_period,s.filed fs_filed,
        (s.form='10-K' and s.cik::bigint=u.cik::bigint and s.nciks='1'
         and abs(date_diff('second',s.accepted::timestamp,timezone('America/New_York',u.accepted)))<=30
         and abs(date_diff('day',strptime(s.period,'%Y%m%d'),m.reportperiod::date))<=6) fs_clock,
        (select count(*) from h where h.adsh=u.accession and h.tag='Assets' and h.segments=''
         and h.coreg='' and h.qtrs='0' and h.ddate=s.period and h.uom='USD'
         and try_cast(h.value as decimal(38,4))=m.assets::decimal(38,4)) amount_matches,
        (select count(*) from h where h.adsh=u.accession and h.tag='Assets' and h.segments=''
         and h.coreg='' and h.qtrs='0' and h.ddate=s.period) facts
        from u join m on u.sid=m.sid and u.d=m.d::date and u.accession=m.accession
        left join s on s.adsh=u.accession where m.direct_assets='EQUAL'""")
    q("create temp table orig(accession varchar,raw_sic varchar,raw_time varchar,raw_day varchar,ctx varchar)")
    jobs=q("""select distinct cik,accession,reportperiod,assets_usd from t
             where facts<>1 or amount_matches<>1 order by accession""").fetchall()
    print('filings',len(jobs),flush=True)
    for job in jobs:
        q("insert into orig values(?,?,?,?,?)",filing(*job,pin))
    import fiscal_headers as fh
    q("create temp table hdr(accession varchar,h_sic varchar,h_time varchar,h_day varchar)")
    for cik,acc,rp in q("""select distinct cik,accession,reportperiod from t
        where fs_filed<>replace(file_day,'-','')""").fetchall():
        p,r,url=fh.location(dict(cik=cik,acc=acc))
        check(read(r)['url']==url,acc)
        pin(p,read(r)['sha256'])
        header=p.read_text()
        def value(key):
            val=re.findall('^<'+key+'>(.*)',header,re.M)
            check(len(val)==1,acc)
            return val[0].strip()
        check(value('CIK')==cik and value('ACCESSION-NUMBER')==acc and value('TYPE')=='10-K'
              and value('PERIOD')==rp.replace('-',''),acc)
        q("insert into hdr values(?,?,?,?)",[acc,value('ASSIGNED-SIC'),value('ACCEPTANCE-DATETIME'),value('FILING-DATE')])
    q("""create temp table evidence as select t.*,coalesce(fs_sic,raw_sic) sic,
       left(coalesce(fs_sic,raw_sic),2) sic2,
       case when assets_usd<100000000 then 'under100m' when assets_usd<1000000000 then '100m_1b' else '1b_up' end size_band,
       coalesce(raw_day,h_day) original_filed,ctx,
       case when ctx is not null then 'XBRL_INSTANT' when fs_period=replace(reportperiod,'-','') then 'FSDS_DATE'
         else 'FSDS_NORMALIZED' end asset_check,
       (coalesce(raw_time,h_time,strftime(accepted,'%Y%m%d%H%M%S'))=strftime(accepted,'%Y%m%d%H%M%S')
        and coalesce(h_sic,raw_sic,fs_sic)=coalesce(fs_sic,raw_sic)
        and coalesce(raw_day,h_day,replace(file_day,'-',''))=replace(file_day,'-','')
        and (fs_sic is null or fs_clock) and accepted::date<d and accepted<cutoff
        and greatest(strptime(fs_filed,'%Y%m%d')::date,file_day::date)<d) clock_ok
       from t left join orig using(accession) left join hdr using(accession)""")
    stats=q("""select count(*),count(distinct (d,sid)),count(distinct d),count(distinct accession),
       count(distinct sic),count(distinct sic2),countif(fs_sic is null),countif(fs_filed<>replace(file_day,'-','')),
       countif((clock_ok and regexp_full_match(sic,'[0-9]{4}') and assets_usd>0 and year(d) between 2015 and 2020
        and (ctx is not null or (facts=1 and amount_matches=1))) is not true)
       from evidence""").fetchall()[0]
    check(stats[:4]==(27698,27698,70,3208) and stats[-3:]==(249,40,0),stats)
    q("copy (select * from evidence order by d,sid) to ? (format parquet,compression zstd)",[str(td/'历史行业及资产规模.parquet')])
    q("""copy (select distinct ticker,cik,accession,reportperiod,assets_usd,accepted,file_day,fs_filed,
       original_filed,sic,fs_period,facts,ctx from evidence where original_filed is not null order by accession)
       to ? (format csv,header)""",[str(td/'原件复核.csv')])
    return pins,dict(rows=stats,check_by_source=q("select asset_check,count(*),count(distinct accession) from evidence group by 1 order by 1").fetchall())

NOTE='开发段原池。SIC 取当次申报，资产规模用已披露总资产，非市值。FSDS 日期可能按月末归整。保留申报日差异，仅核两日期和接收时戳均早于信号日，不代表供应商可用时点或交易所资格。'
if __name__=='__main__':
    guard(OUT,4<<30)
    with external_output_lock(M/'V4.0.lock'),connect() as db:
        if not OUT.exists():
            with TemporaryDirectory(dir=X) as tmp:
                td=Path(tmp)
                pins,stats=run(db,td)
                (td/CODE.name).write_bytes(CODE.read_bytes())
                write(td/'复验.json',dict(at=now(),pins=pins,stats=stats,grade='C',formal=False,
                   note=NOTE,files={p.name:sha(p) for p in td.iterdir()}))
                guard(OUT)
                td.rename(OUT)
        doc=read(OUT/'复验.json')
        check(all(sha(OUT/k)==h for k,h in doc['files'].items()) and all(sha(Path(k))==h for k,h in doc['pins'].items()),'readback')
        print(OUT,sha(OUT/'复验.json'),doc['stats'])

