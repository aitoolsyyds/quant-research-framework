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
from issuer_period_cover import REPORT as COVER,WINDOW,ROOT,Text
from issuer_period_audit import REPORT as AUDIT
from datetime import date
DEST=OUT/'实际期末逐键处置'
REPORT=DEST/'范围复核与待查.json'
POLICY=dict(BASE,目标='复验同一申报的报告期与登记日冲突，区别年度季度封面、6-K正文和99.1附件。保留其余期间差异。',
 范围='全部329个双版申报索引与输入期末不同的关联键。重点核实75个实际期末与提交日疑似混淆的原行。',
 输入='SEC原文和6-K指向的附件，两版受理资料，季包日期与旧观察键。',
 判断规则='依据财报封面、明确财务期间标题、当期财务结果与报表列。公告所属月份不可推断为实际期末。原件期间与索引冲突不改原文件。',
 输出='逐申报及金额依据、逐月引用、日期冲突处置和剩余缺口。独立登记旧版可复算的原报线索。',
 独立验收='按主件与附件号双向核对正文、申报号、对应日期及位置。逐条回读原先日期和全部观察，证据不能继承到其他记录。',
 业务边界='只认定报表所述期间。未认定里面每个金额、时间可用性、证券身份或重述的经济意义。不发布不改值。')
def init(db):
    pins={}
    db.execute("set timezone='UTC'")
    for doc,h,views in [(COVER,'b0100867415ba54e181cc9ffe532507d238be71391cfcab7f8be95c088e61386',{'docs':'原报封面','amt':'金额差异'}),
        (WINDOW,'2be632257072d1a82d2e03f78269bbdb46cb805d4e2af0ebd20305c71055d670',{'l':'已关联','a':'逐月版本'}),
        (AUDIT,'69b0327359ba1fe01ecb08eed708e910334921c2266732572bb4980bc8f67a73',{'risk':'重点差异'})]:
        check(sha(doc)==h,'前序');pins[str(doc)]=h
        for k,f in views.items():
            p=doc.parent/(f+'.parquet');check(sha(p)==read(doc)['files'][p.name],'文件');pins[str(p)]=sha(p)
            db.read_parquet(str(p)).create_view(k)
    db.execute("""create temp table dates(company varchar,acc varchar,primary0 varchar,source0 varchar,
         method varchar,expected varchar,location0 int,location1 int,eligible boolean)""")
    def parse(p):
        rc=p.with_suffix(p.suffix+'.json')
        h=read(rc)
        check(h['url']=='https://www.sec.gov/Archives/edgar/data/'+p.relative_to(ROOT).as_posix() and
              h['bytes']==p.stat().st_size and sha(p)==h['sha256'],'原件核验')
        pins[str(p)]=h['sha256'];pins[str(rc)]=sha(rc)
        html=p.read_text(errors='replace');parser=Text()
        parser.feed(html);parser.close()
        return html,clean(html),' '.join(' '.join(parser.parts).replace(chr(8203),'').split())
    groups=[]
    for co,acc,name,expected,kind in db.sql("""select company,acc,rel,expected,form0 from docs
        where acc in (select acc from l where end_check='OTHER_PERIOD' and actual=filing
          and replace(reportperiod,'-','')=period)""").fetchall():
        p=ROOT/name
        check(p.parent==ROOT/str(int(co))/acc.replace('-','') and sha(p)==read(COVER)['source'][str(p)],'文件路径')
        h,b,t=parse(p)
        dt=date.fromisoformat(expected)
        marker=f'{dt:%B} {dt.day},? {dt.year}'
        if kind=='6-K':
            pattern=r'(?:financial results|financial statements|report for|statements of (?:cash flows|operations)).{0,85}?\b(?:quarter|months|period) ended '+marker+r'\b'
            method='PRIMARY_TEXT'
            if not re.search(pattern,b,re.I):
                link,=set(re.findall(r'(?i)href="([\w.-]*99[_-]?1p?\.htm)"',h))
                p=p.parent/link
                h,b,t=parse(p)
                check(b.startswith('EX-99.1 ') and link.lower() in b[:180].lower(),'附件号')
                method='EXHIBIT_99_1'
                if co=='0000882361':
                    check('Three months ended June 30 Six months ended June 30 2018 2017' in b,'累计列')
                    pattern='Interim Statements of Financial Position.{0,105}'+marker
        else:
            pattern=r'\b(?:year|quarter|period) ended\s*[:\-]?\s*'+marker+r'\b'
            method='COVER'
        matches=[re.search(pattern,v,re.I) for v in (b,t)]
        check(all(matches),'报表期间 '+acc)
        groups.append((co,acc,name,str(p.relative_to(ROOT)),method,expected,*[m.start() for m in matches],False))
    db.executemany('insert into dates values (?,?,?,?,?,?,?,?,?)',groups)
    return pins
def assess(db):
    q=db.execute
    q("""create temp table resolution as select l.*,d.method,d.source0,d.expected,d.location0,
       case when d.method is not null then 'DOCUMENT_PERIOD'
           when l.period=replace(l.reportperiod,'-','') then 'INDEX_ONLY_DIFF'
           when l.actual=l.filing then 'PACKAGE_ALSO_DIFF'
           else 'OTHER' end decision,
       date_diff('day',l.reportperiod::date,l.actual::date) day_delta
       from l left join dates d using(company,acc)
       where l.end_check='OTHER_PERIOD'""")
    q("""create temp table refs as select s.idx,s.acc,s.security_id,s.decision,s.method,a.d,a.cutoff,a.last_period,
        s.earlier<a.cutoff and s.later<a.cutoff timely,false eligible
        from resolution s join a using(idx,security_id)""")
    q("""create temp table q4 as select r.idx,r.acc,r.grouping0,r.kind,r.reportperiod,r.end_check,
      a.issue,d.method,r.clock0,r.master_aligned,r.periodic,r.day_aligned,
      case when d.method is not null then 'DOCUMENT' when r.period_aligned then 'INDEX'
       else 'UNCONFIRMED' end period_basis,false eligible
      from risk r left join resolution d using(idx,acc) left join amt a using(idx,acc)""")
    def rows(s):return [list(r) for r in q(s).fetchall()]
    check(rows("""select count(*),count(distinct idx),count(distinct acc),countif(eligible),
          countif(decision='DOCUMENT_PERIOD' and (expected<>reportperiod or filing<>actual or replace(expected,'-','')<>period))
           from resolution""")==[[329,327,277,0,0]],'关联分母')
    check(rows("""select count(*),count(distinct acc),count(distinct idx),sum(used_count)
        from resolution where method is not null""")==[[75,64,75,352]],'同类覆盖')
    check(rows("""select count(*),countif(eligible),countif(method is not null and not timely) from refs""")==[[1340,0,0]],'逐观察')
    check(rows("""select count(*),count(distinct idx),count(distinct idx) filter(period_basis<>'UNCONFIRMED'),
            countif(eligible) from q4""")==[[697,696,692,0]],'第四季')
    return dict(coverage=rows("""select decision,method,count(*),count(distinct acc),sum(used_count) from resolution
         group by all order by 1,2"""),positions=rows("""select count(*),count(distinct (security_id,d)),countif(timely)
          from refs where method is not null""")[0],fourth=rows("""select grouping0,count(distinct idx),
          count(distinct idx) filter(period_basis='UNCONFIRMED'),count(distinct idx) filter(issue is not null)
         from q4 group by 1 order by 1"""))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('原件定位','dates','company,acc'),('逐键处置','resolution','idx,acc'),('历史引用','refs','idx,acc,d'),('第四季状态','q4','idx,acc')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
