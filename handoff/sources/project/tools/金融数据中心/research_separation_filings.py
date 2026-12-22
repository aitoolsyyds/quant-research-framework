from issuer_spells_audit import (REPORT as AUD,M,O,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,connect,VERSION,
    TemporaryDirectory,persist,POLICY as BASE)
from issuer_spells_clock import PACKAGE,RECEIPT
from research_gp_exposure import F,ROLES
from zipfile import ZipFile
from decimal import Decimal
from review_amounts import clean,rows
from datetime import datetime
import json,re
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
from research_separation_events import REPORT as EV,ROOT,lookup,PAIR,LAST,UN,WIN,RR,CAL,csv,gzip,sources
from datetime import timedelta
DEST=OUT/'拆分公开日与报价切换'
REPORT=DEST/'发行人原文与市场日期.json'
POLICY=dict(BASE,目标='给全部双日期双报价的混用线索标出发行人披露的交易首日和当时可见性；另查代码变更与提前改名异常。',
 范围='四组双行情、ASPC更名控制、CCCX代码冲突，六个历史主体全部原始单位资格、ROC和其他旧窗口。',
 输入='SEC申报目录、六家原发行人原文，D007转入转出及永久编号，旧股票池与试算，同期独立日线及交易日历。',
 判断规则='区分拟开始单独交易、年报确认实际首日、普通股与单位各自交易和供应商切换。交易前已有公告仅视作事前线索。原主体须按CIK和历史代码共同核实。',
 容差='申报号、单位和普通股代码、日期均须精确。约定日期单列，不把后续年报用于当时决策。',
 核验依据='SEC原始受理时刻、原文字符位置和独立行情时间。交易市场日期和历史可用时钟分别列示。',
 业务边界='普通股开始交易后单位可继续交易，供应商的换码日期不代表交易资格。原始行情不可互相替换。保留真实到达时点缺口。',
 输出='原件、交易时钟、历史资格观察、重点双端、旧用途窗口。事件修正仅建议，不应用。',
 独立验收='逐一用原文、证券类别、日历、独立双报价及旧决策键验证实际范围；同码不同主体负对照。')
DOCS=[["1673481/000161577419004584/s116772_10k.htm","5a6f704f7a3d1f29a793e4f9254940b5eb3ab3c0dba88fcb149f7223f68e01dd"],["1784535/000121390020000650/f8k010920_proptech.htm","bfd94ff072b7f034e7fc1312b8c1b90c6919e10a6e3949a5bc7c177e9b6baf49"],["1784535/000121390020007006/f10k2019_proptechacquis.htm","c4913a1cccdeb2270429373e896f0b625e2c4b8c44db6be7f818ead50c17ce31"],["2070602/000118518525001310/hvmc8k092925.htm","cce4c323fa7976c205a20dc03c7de3ce723b863c60aa763110eebb7b34246cd6"],["2070602/000118518526001102/hvmc10k123125.htm","485e5399f5325993aa8b03c1c9e7f336262345e8db8006eaed416d75c9a20510"],["2075310/000121390025103296/ea0262910-8k_trail.htm","68c674ec75030a84c5f82de65f4acb2fa0efeb1c760a2d5778ea7546aa3afd98"],["2075310/000121390026036383/ea0283933-10k_trailblazer.htm","687e74df08b51b4201250bf28fcec9c5634ed0f89dd72aba8bb3e704f627805b"],["1890361/000121390025000004/ea0226556-8k_aspac3.htm","90ae10a42b4a4ba6a6a81b6bc6c9e19cc8805470e841074f9f7d00a6ca4392e2"],["1890361/000121390026023648/ea0273499-10k_aspac3.htm","35ee345d8a60ab544ba91022f64033659329704ea1cda538af0cf7e8bd2e862c"],["2007825/000119312525155005/d941999d8k.htm","4b277f17f02d59b688edc03e0103b178dccef192812aa765420be500a5ad3fba"],["2007825/000119312525277719/d91099d10q.htm","6bdb03c0e57feeae0d3165140bb673e6f692fced2f88eadc0ea983bac8f710dc"]]
TARGETS=[(119272,'TDAC','2018-06-13',None,0),(110355,'PTAC','2020-01-13',1,2),
  (645000,'HVMC','2025-10-02',3,4),(645202,'BLZR','2025-10-31',5,6),
  (642658,'ASPC','2025-01-03',7,8),(644427,'CCCX','2025-07-07',9,10)]
def init(db):
    pins={};q=db.execute
    sources(db,pins,[(EV,'f17dec79f0b26965639285173b9cdf1cdfe835ea18a0e29d4c5ea113cae7befd',
        [('全期拆分','events0'),('资格时钟','axis'),('用途全键','mapped'),('原始事件','orig')]),
      (PAIR,'4dd7cfc3ca992d6d95de73e25c3648743345184b729d10d924a590dd3da185b9',[('两端','legs')]),
      (LAST,'37a2ce2a3fdbcd6415c14de60df1174823a6658ec3a7a6878e0f9b1ca6f6b153',[('独立分类','audit')])])
    def pin(p,h):
        pins[str(p)]=sha(p);check(pins[str(p)]==h,p.name);return p
    pin(CAL,'da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14')
    with gzip.open(CAL,'rt') as f:days=[(x['session_date'],(datetime.fromisoformat(x['close'])+timedelta(seconds=1)).isoformat()) for x in csv.DictReader(f)]
    q('create temp table dates as select unnest(?) dt,unnest(?) cutoff',[list(col) for col in zip(*days)])
    pin(RECEIPT,'1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0')
    pin(PACKAGE,read(RECEIPT)['digest'])
    data=[]
    with ZipFile(PACKAGE) as z:
        for i,s,d,prior,later in TARGETS:
            c,unit=q('select cik,unit0 from events0 where id=?',[i]).fetchall()[0]
            check(unit==s+'U','单位')
            docs={a[3]:a for a in lookup(z,int(c))}
            for j in (prior,later):
                if j is None:continue
                rel,h=DOCS[j];p=pin(ROOT/rel,h);f=p.with_suffix('.htm.json');m=read(pin(f,sha(f)))
                filed,form,_,_,stamp=docs[rel]
                check(m['sha256']==h and m['url']=='https://www.sec.gov/Archives/edgar/data/'+rel and int(c)==int(rel.split('/')[0]),rel)
                text=clean(p.read_text())
                date0=datetime.fromisoformat(d).strftime('%B %-d, %Y')
                if j==prior:
                    match=re.search('commencing on (?:or about )?'+date0,text,re.I)
                    check(form=='8-K' and stamp[:10]<d and 'separately trade' in text.lower(),'公告')
                    tag='ANNOUNCED'
                elif form=='10-K':
                    match=re.search(r'(?:began separate trading on Nasdaq on |commenced separate public trading on |began trading on The Nasdaq Stock Market LLC on )'+date0,text,re.I)
                    tag='CONFIRMED'
                else:
                    check(form=='10-Q' and s=='CCCX','补证')
                    match=re.search('CCCXU The Nasdaq Stock Market LLC Class A Ordinary Shares.{0,60}CCCX The Nasdaq Stock Market LLC',text)
                    tag='SYMBOL_ONLY'
                check(match and (j==prior or stamp[:10]>d),'日期 '+s)
                pos=match.start();context0=text[max(0,pos-450):pos+1000]
                matches=list(re.finditer(r'\b'+unit+r'\b',text))
                at=next(x.start() for x in matches if re.search(r'\b'+s+r'\b',text[x.start()-120:x.end()+320]) and
                    'nasdaq' in text[x.start()-120:x.end()+320].lower())
                check('nasdaq' in context0.lower() and ('share' in context0.lower() or 'stock' in context0.lower()),s)
                data.append((i,s,unit,c,d,rel,h,filed,stamp,form,tag,'about' in match.group().lower(),pos,at,match.group()))
    q("""create temp table proof as select unnest(?) id,unnest(?) historical,unnest(?) unit0,unnest(?) cik,unnest(?) stated,
       unnest(?) rel,unnest(?) digest,unnest(?) filed,unnest(?) accepted,unnest(?) form0,unnest(?) evidence0,
       unnest(?) approx,unnest(?) position0,unnest(?) symbol_pos,unnest(?) phrase""",[list(x) for x in zip(*data)])
    return pins
def assess(db):
    q=db.execute;facts=lambda sql:[list(x) for x in q(sql).fetchall()]
    q("""create temp table clocks as with summary as (
       select id,cik,historical,unit0,stated,min(accepted) filter(evidence0='ANNOUNCED') notice_at,
       min(accepted) filter(evidence0='CONFIRMED') confirmed_at,min(accepted) filter(evidence0='SYMBOL_ONLY') code_at,
       bool_or(approx) approximate from proof group by all)
       select a.*,e.start0,e.hi,e.share0 vendor_share,e.ticker,e.event_line,e.names0,e.early_change,
        (select min(dt) from dates where dt>=e.start0) first_vendor_session,
        (select count(*) from dates where dt>=a.stated and dt<e.start0) delta_sessions,
        (select count(*) from events0 f where f.unit0=a.unit0 and f.id<>a.id) reused,
        false arrival_proven,false eligible from summary a join events0 e using(id,unit0,cik) join dates d on d.dt=a.stated""")
    check(facts("""select count(*),count(notice_at),count(confirmed_at),countif(stated<start0 and confirmed_at is not null),
       countif(historical<>vendor_share),countif(reused>0) from clocks""")==[[6,5,5,4,1,3]],'六主体')
    q("""create temp table decisions as select a.*,c.historical,c.stated,c.confirmed_at,c.notice_at,d.cutoff,
        c.notice_at::timestamptz<d.cutoff::timestamptz notice_seen,c.confirmed_at::timestamptz<d.cutoff::timestamptz confirmed_seen,
        c.confirmed_at is not null and a.asof_day>=c.stated and a.asof_day<c.start0 overlap0,false eligible
       from axis a join clocks c using(event_line) join dates d on d.dt=a.asof_day""")
    q("""create temp table focus as select l.id,l.d,l.dt,l.side0,l.hint,l.unit0,l.share0,l.raw0,l.unit_close,l.share_close,
       l.pos,c.stated,c.start0,c.confirmed_at,c.notice_at,l.dt>=c.stated and l.dt<c.start0 concurrent0,
       l.dt>=c.first_vendor_session switched0,false eligible from legs l join audit v using(id,d) join clocks c using(id)
       where v.kind='UNIT_TO_SHARE' and v.both0""")
    check(facts("""select count(*),countif(side0='lag' and concurrent0 and hint='UNIT'),countif(side0='current' and switched0 and hint='SHARE'),
        countif(confirmed_at is null or confirmed_at[:10]<=d) from focus""")==[[8,4,4,0]],'双报价')
    q("""create temp table subset0 as select m.*,c.historical,c.stated,c.start0,c.confirmed_at,c.vendor_share,
        c.historical<>c.vendor_share mismatch0, c.early_change from mapped m join clocks c using(event_line)""")
    return dict(clocks=facts('select historical,stated,start0,first_vendor_session,delta_sessions,reused from clocks order by historical'),
      decisions=facts("""select historical,count(*),countif(overlap0),countif(overlap0 and monthly),
         countif(overlap0 and notice_seen),countif(overlap0 and confirmed_seen) from decisions group by 1 order by 1"""),
      uses=facts('select purpose,count(*),countif(valued),countif(valued and mismatch0) from subset0 group by 1 order by 1'))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('分拆原文','proof','id,rel'),('双时间','clocks','id'),('观察时点','decisions','id,d,monthly'),('两日双价','focus','id,d,dt'),('关联用途','subset0','id,d,purpose')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
