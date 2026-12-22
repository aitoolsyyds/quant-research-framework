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
from issuer_period_audit import REPORT as AUDIT,WINDOW,ROLL,PACK
from issuer_quarter_coverage import REPORT as COVER
from issuer_quarter_basis import ROOT
from html.parser import HTMLParser
from filing_flow_statement import Reader
from datetime import date
DEST=OUT/'原报封面与日期冲突'
REPORT=DEST/'报告期复验.json'
POLICY=dict(BASE,目标='当索引中的报告期与申报日相等且和季包冲突，按实际文件核对期末，保留各版日期。',
 范围='在329处期末差异中，取全部75个季包与输入期间相同而索引期末等于申报日的位置。另查FELE原始和修订版及四个累计报表。',
 输入='双版原件定位、主表正文、季包金额和历史月份。只用现存归档，缺证不猜。',
 判断规则='逐件核对申报号、CIK、正文路径、受理顺序和封面期间。两种HTML提取方法对照。封面证明该文件期间，不能单独确定证券归属和金额。6-K月份、非明确季度日期不推算。',
 输出='日期冲突逐条、受影响观察位置、四项季度披露、原报累计与年报差额、未解决范围，保留每个原申报号。',
 业务边界='只增加可回退的原报证据，不回写供应商时间和金额，不以小差额认定四舍五入。后披露的重列不回填。',
 独立验收='独立解析申报期间与表格行，回算原始金额、精度范围，复验修订说明、逐月引用和原件摘要。')
class Text(HTMLParser):
    def __init__(self):
        super().__init__();self.parts=[]
    def handle_data(self,d):
        self.parts.append(d)

def extract(body):
    matches=[]
    for m in re.finditer(r'\b(fiscal year|year|quarterly period|quarter|period)\s+ended\s*[:\-]?\s*([A-Za-z]{3,9})\s+(\d{1,2})\s*,?\s*(\d{4})\b',body[:1800],re.I):
        try:day=datetime.strptime(' '.join(m.groups()[1:]),'%B %d %Y').date().isoformat()
        except ValueError:continue
        matches.append((day,m.start(),m.group(1).lower()))
    return matches

def init(db):
    pins={}
    db.execute("set timezone='UTC'")
    for doc,h,views in [(PACK,'0511fc47d2fb33314992583ce0da64831b0928583d8996fb5ea6c986fcb91d6b',{'fin':'输入与季包'}),(AUDIT,'69b0327359ba1fe01ecb08eed708e910334921c2266732572bb4980bc8f67a73',{}),
        (ROLL,'117bfd52cac22461c86826c7d21599b828aa66a286e069b9b25aa91b65651593',{'header0':'申报原行','req':'申报键'}),
        (WINDOW,'2be632257072d1a82d2e03f78269bbdb46cb805d4e2af0ebd20305c71055d670',{'links':'已关联','a':'逐月版本'}),
        (COVER,'5e44d6d6250960981c0e1de0ba7b71c5e8f652c1c2680d18a7abc06b6a8370e6',{'c':'申报对账'})]:
        check(sha(doc)==h,'凭据');pins[str(doc)]=h
        for name,part in views.items():
            p=doc.parent/(part+'.parquet')
            check(sha(p)==read(doc)['files'][p.name],'输入');pins[str(p)]=sha(p)
            db.read_parquet(str(p)).create_view(name)
    q=db.execute
    q("""create temp table selection as select * from links where end_check='OTHER_PERIOD' and actual=filing and
        replace(reportperiod,'-','')=period""")
    q("""create temp table needed as select distinct company,acc,kind,reportperiod expected from selection
        union select company,acc,kind,reportperiod from req where role0='INPUT' and idx=2620456
        union select m.company,m.acc,m.kind,f.reportperiod
          from req m join fin f on f.security_id=m.security_id and f.fiscalperiod=left(m.fiscalperiod,5)||'Q3'
             and f.dimension='ARQ' and f.filed=m.filing
           where m.role0='NINE' and m.idx in (559570,944659,1534582,2620456)""")
    q("""create temp table cover0(company varchar,acc varchar,form0 varchar,expected varchar,rel varchar,
         shown varchar,locator int,reason varchar,eligible boolean)""")
    data=[]
    for co,acc,form,expected,primary,n in q("""select h.company,h.acc,h.kind,d.expected,h.primary0,count(distinct h.batch)
         from needed d join header0 h using(company,acc,kind) group by 1,2,3,4,5 order by 1,2""").fetchall():
        check(n==2,'申报版本')
        rel=f"{int(co)}/{acc.replace('-','')}/{primary}";p=ROOT/rel
        check(p.is_relative_to(ROOT) and p.resolve()==p and p.is_file(),'原件 '+rel)
        rc=p.with_suffix(p.suffix+'.json');r=read(rc);pins[str(rc)]=sha(rc)
        check(r['url']=='https://www.sec.gov/Archives/edgar/data/'+rel and r['bytes']==p.stat().st_size and sha(p)==r['sha256'],'原件回读')
        pins[str(p)]=r['sha256']
        html=p.read_text(errors='replace');body=clean(html)
        inline='dei:DocumentPeriodEndDate' in html
        if not inline:check(body.startswith(form+' ') and primary.lower() in body[:300].lower(),'表单 '+rel)
        parser=Text();parser.feed(html);parser.close()
        other=' '.join(' '.join(parser.parts).replace(chr(8203),'').split())
        offset=0
        if inline:
            start='UNITED STATES SECURITIES AND EXCHANGE COMMISSION'
            offset=body.index(start);other=other[other.index(start):]
            check('FORM '+form in body[offset:offset+150],'内联表单')
        hits=extract(body[offset:]);pairs=extract(other)
        dt=pos=None
        if form=='6-K':reason='EXHIBIT_REVIEW'
        elif len(set(x[0] for x in hits))!=1:reason='NO_UNIQUE_DATE'
        elif {a[0] for a in hits}!={a[0] for a in pairs}:reason='PARSER_REVIEW'
        else:
            dt,pos,label=hits[0];pos+=offset
            reason='COVER_MATCH' if dt==expected else 'DIFFERENT'
        data.append((co,acc,form,expected,rel,dt,pos,reason,False))
    db.executemany('insert into cover0 values (?,?,?,?,?,?,?,?,?)',data)
    return pins

def examine(db):
    q=db.execute
    selected=[(559570,312,703,48),(1534582,252,594,48),(944659,809,1310,151),(2620456,385,1109,60)]
    result=[]
    for idx,annual_row,quarter_row,nine_row in selected:
        for acc,form,f,q3,expected,reported,ytd,vendor in q("""select c.adsh,c.form,a.rel,b.rel,c.annual,c.direct,c.nine,c.vendor
           from c join cover0 a on c.adsh=a.acc join cover0 b on c.qdoc=b.acc
           where c.idx=? and a.reason='COVER_MATCH' and b.reason='COVER_MATCH' order by 1""",[idx]).fetchall():
            def load_body(rel,row):
                path=ROOT/rel;html=path.read_text(errors='replace')
                tab=rows(path);parser=Reader();parser.feed(html);parser.close()
                check(tab[row]==parser.rows[row] and tab[row].startswith('Gross profit '),'主表')
                text=clean(html);offset=text.rindex(tab[row])
                pre=text[offset-590:offset].lower()
                check('thousands' in pre and 'statements of' in pre,'金额单位')
                return tab,text,parser.rows,pre
            def amounts(s):
                return [Decimal(n.replace(',','')) for n in re.findall(r'[0-9][0-9,]*(?:\.[0-9]+)?',s)]
            t,body,rep,before=load_body(f,annual_row)
            a,doc,repq,pre=load_body(q3,nine_row)
            check('nine months' in pre and t[quarter_row]==rep[quarter_row],'累计与分季')
            annual=amounts(t[annual_row])[0]*1000
            nine=amounts(a[nine_row])[0 if idx==944659 else 2]*1000
            if idx==2620456:
                check('Net Sales Gross Profit' in t[1104] and t[1109].startswith('4th quarter '),'列')
                value=amounts(t[1109])[2]
                if form=='10-K/A':
                    check('exhibits that were inadvertently omitted' in body and
                       'does not amend any other information' in body,'附件修订')
            else:
                check(t[quarter_row].startswith('Gross profit ') and
                  ('Fourth' in t[quarter_row-4] or 'Dec. 31' in t[quarter_row-2]),'季度')
                value=amounts(t[quarter_row])[3]
            if idx==944659:
                check('Clinics Total' in a[451] and repq[451:455]==a[451:455] and
                     'retroactively adjusted to account for the LCA business' in body and
                     'discontinued operations' in body[body.index('retroactively adjusted to account for the LCA business'):][:200],'终止经营')
                direct=value*1000
                check(annual==sum(amounts(t[quarter_row]))*1000 and
                    direct-vendor==amounts(a[454])[3]*1000==(amounts(a[452])[3]-amounts(a[453])[3])*1000==8106000,'分部')
                issue='CLINIC_RECLASS'
            else:
                j=body.index(t[quarter_row]);check('in millions' in body[j-630:j].lower(),'季度单位')
                direct=value*1000000
                check(abs(vendor-direct)<50000 and value.as_tuple().exponent==-1,'列示精度')
                issue='WITHIN_DISPLAY_PRECISION'
            check(annual==expected and nine==ytd and direct==reported and annual-nine==vendor and direct!=vendor,'口径')
            result.append((idx,acc,form,annual_row,quarter_row,nine_row,int(annual),int(nine),int(direct),int(vendor),issue,False))
    check(len(result)==5 and {x[0] for x in result}=={t[0] for t in selected},'季度申报数')
    q("""create temp table cases(idx bigint,acc varchar,kind varchar,annual_row int,quarter_row int,nine_row int,
            annual bigint,nine bigint,shown bigint,vendor bigint,issue varchar,eligible boolean)""")
    db.executemany('insert into cases values (?,?,?,?,?,?,?,?,?,?,?,?)',result)

def assess(db):
    q=db.execute
    def rows(s):return [list(x) for x in q(s).fetchall()]
    check(rows('select count(*),count(distinct acc) from cover0')==[[69,69]],'文件分母')
    q("""create temp table claims as select s.*,c.rel,c.shown,c.reason from selection s
         join cover0 c on s.company=c.company and s.acc=c.acc and s.reportperiod=c.expected""")
    q("""create temp table positions as select a.idx,a.d,a.security_id,a.cutoff,s.acc,s.shown,s.reason,
         s.earlier<a.cutoff and s.later<a.cutoff timely,false eligible from a join claims s using(idx)""")
    check(rows('select count(*),count(distinct acc),sum(used_count),countif(eligible) from claims')==[[75,64,352,0]],'风险')
    check(rows('select count(*),countif(eligible) from positions')==[[352,0]],'旧引用')
    examine(db)
    check(rows("""select count(*),count(distinct (annual,nine,shown,vendor)),count(distinct kind) from cases
        where idx=2620456""")==[[2,1,2]],'两版一致')
    return dict(coverage=rows("""select reason,count(distinct acc),count(distinct idx),count(*),sum(used_count)
          from claims group by 1 order by 1"""),observations=rows("""select reason,count(*),count(distinct (security_id,d)),
          countif(timely) from positions group by 1 order by 1"""),cases=rows("""select issue,count(*),count(distinct idx)
          from cases group by 1 order by 1"""))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('原报封面','cover0','company,acc'),('来源日期','claims','idx,acc'),('旧月引用','positions','idx,d,acc'),('金额差异','cases','idx,acc')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
