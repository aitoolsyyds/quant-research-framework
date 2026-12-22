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
from issuer_facts_audit import REPORT as REPLAY,UNITS,ROLL
from issuer_quarter_basis import ROOT
from filing_flow_statement import Reader
from xml.etree import ElementTree as ET
DEST=OUT/'跨币种原报与比较数'
REPORT=DEST/'披露版本穿越复查.json'
POLICY=dict(BASE,目标='聚焦四季财报输入中实际出现两个货币标签的历史窗口，核原申报与后续比较数及披露时点。',
 范围='10个混合窗口关联的两只证券，扩及SOLO 2020年前三季原报和2021同期比较列、TORM 2014年第三季及后续列报。',
 输入='八份主体申报及相应季报附件、完整XBRL申报、SEC公司事实和历史引用。',
 判断规则='双方法解析列标题、报告币种及金额。原值、重列值、供应商输入独立比较。后来的比较数按受理窗口单列，禁止倒填。',
 业务边界='仅确认文件对应列的单位与冲突。不因等额自动定币种，不以同一倍数猜改，不把对比数当成历史首次可知金额。不自动更正。',
 输出='原报和比较列的行号、受理、币种、金额，实际旧月是否已受理及是否存在可复现单位来源，未确认原因。',
 独立验收='原行与独立 HTML 解析、货币标签、时间顺序及金额逐项一致，原窗口不丢失。')
def init(db):
    pins={}
    def pin(p,h):
        check(sha(p)==h,'原件 '+p.name);pins[str(p)]=h
    db.execute("set timezone='UTC'")
    for doc,h,files in [(REPLAY,'a94146919b758069937a3f6b56b1a51ff1fa1b486d8de3795a74a4f6a88ea349',{'alt':'其他列报','src':'原始数组'}),
       (UNITS,'6f79219e5cdd50b7adedc08516683004a6c1018a452e17c1111e2598a9f2fadc',{'e':'原行单位','p':'窗口引用','w':'证券月'}),
       (ROLL,'117bfd52cac22461c86826c7d21599b828aa66a286e069b9b25aa91b65651593',{'r':'申报原行'})]:
        pin(doc,h)
        for v,n in files.items():
            path=doc.parent/(n+'.parquet');pin(path,read(doc)['files'][path.name]);db.read_parquet(str(path)).create_view(v)
    def raw(p):
        ref=p.with_suffix(p.suffix+'.json');meta=read(ref)
        check(meta['url']=='https://www.sec.gov/Archives/edgar/data/'+str(p.relative_to(ROOT)) and p.stat().st_size==meta['bytes'],'来源')
        pin(p,meta['sha256']);pin(ref,sha(ref));return p.read_text(errors='replace')
    def locate(acc,kind,ex=False):
        (co,primary,stamp,n),=db.execute("""select company,primary0,received0,count(distinct batch) from r
              where acc=? and kind=? group by all""",[acc,kind]).fetchall()
        check(n==2,'头部')
        f=ROOT/str(int(co))/acc.replace('-','')/primary;html=raw(f)
        if ex:
            name,=set(re.findall(r'(?i)href="([\w-]+(?:_ex99-1|xex991)\.htm)"',html))
            f=f.parent/name;html=raw(f)
            check('EXHIBIT 99.1' in clean(html)[:85].upper(),'附件')
        t=rows(f);parser=Reader();parser.feed(html);parser.close()
        return f,stamp,clean(html),t,parser.rows
    q=db.execute
    q("""create temp table pair0(idx bigint,primary_acc varchar,other_acc varchar,original_time timestamptz,
      other_time timestamptz,original_line int,other_line int,unit1 varchar,unit2 varchar,gp1 bigint,gp2 bigint,reason varchar)""")
    ann=locate('0001104659-21-040303','20-F')
    check('changed its presentation currency from Canadian dollars to US dollars' in ann[2] and
       'Effective December 31, 2020' in ann[2],'币种政策')
    def gp(tab,line,period,column):
        _,timestamp,body,t,other=tab
        check(t[line]==other[line] and t[line].lower().startswith('gross '),'毛利列')
        hdr=' '.join(t[line-8:line])
        check(period in hdr and re.search('three months? ended',hdr,re.I),'时段')
        unit='Canadian' if column==0 else 'US'
        check(re.search('expressed in '+('Canadian' if not column else '(US|United States)')+' dollars',body,re.I) and (not column or 'Restated' in hdr),'单位')
        def values(row):
            return [int(n.replace(',',''))*(-1 if a else 1) for a,n in re.findall(r'(\(?)\s*(\d[\d,]*)',row)]
        result=values(t[line])[column]
        check(result==values(t[line-2])[column]-values(t[line-1])[column],'收入成本')
        return result
    for i,num,n2,acc,period in [(3011870,340,300,'0001104659-21-065922','March 31, 2020'),
          (669884,372,332,'0001104659-21-103450','June 30, 2020'),(99918,309,324,'0001104659-21-136262','September 30, 2020')]:
        (original,),=q('select acc from e where idx=?',[i]).fetchall()
        old=locate(original,'6-K',True);new=locate(acc,'6-K',True)
        v1=gp(old,num,period,0);v2=gp(new,n2,period,1)
        check(datetime.fromisoformat(old[1])<datetime.fromisoformat(ann[1])<datetime.fromisoformat(new[1]),'先后')
        q("insert into pair0 values (?,?,?,?,?,?,?,'CAD','USD',?,?,'PRESENTATION_CHANGE')",[i,original,acc,old[1],new[1],num,n2,v1,v2])
    acc1='0000842295-14-000057';acc2='0001003297-15-000414'
    obj=locate(acc1,'10-Q');later=locate(acc2,'10-Q')
    submission=raw(obj[0].parent/(acc1+'.txt'))
    xml,=[t.split('<XBRL>')[1].split('</XBRL>')[0].strip() for t in submission.split('<DOCUMENT>')
          if '<TYPE>EX-101.INS' in t and '<FILENAME>torm-20140930.xml' in t]
    check('<!DOCTYPE' not in xml and '<!ENTITY' not in xml,'不允许外部声明')
    root=ET.fromstring(xml)
    unit,=[next(iter(n)).text for n in root if n.tag.endswith('}unit') and n.get('id')=='MYR']
    check(unit=='iso4217:MYR','标记货币')
    for key,period,value in [('Assets','AsOf2014-09-30',52039000),('GrossProfit','From2014-07-01to2014-09-30',1508000)]:
        field,=[n for n in root if n.tag.endswith('}'+key) and n.get('contextRef')==period]
        check(field.get('unitRef')=='MYR' and int(field.text)==value,'原始标签')
    for doc,line in [(obj,'GROSS MARGIN 1,508 1,581 5,167 4,787'),(later,'GROSS MARGIN 1,111 1,508 2,958 5,167')]:
        i=doc[2].find(line)
        check(doc[3][51]==doc[4][51]==line and 'thousands' in doc[2][i-580:i].lower() and
           'September 30' in doc[2][i-580:i],'对照报表')
    check('from local currency to the U.S. Dollar' in obj[2] and obj[3][104].startswith('Total Assets $ 52,039'),'币种说明')
    q("""insert into pair0 values (2084143,?,?,?, ?,51,51,'MYR','USD',1508000,1508000,'TAG_PRESENTATION_CONFLICT')""",
       [acc1,acc2,obj[1],later[1]])
    return pins
def assess(db):
    q=db.execute
    def rows(s):return [list(r) for r in q(s).fetchall()]
    q("""create temp table proof as select x.*,e.security_id,e.ticker,e.reportperiod,e.start0,e.gp vendor,e.assets,
          e.gp=x.gp1 first_match,e.gp=x.gp2 later_match,e.uses,false eligible
          from pair0 x join e using(idx) join src s on s.idx=x.idx and s.acc=x.primary_acc and s.tag='GrossProfit'
             and s.unit=x.unit1 and s.val=x.gp1 and s.start0=e.start0 and s.end0=e.reportperiod
          join alt a on a.idx=x.idx and a.original_acc=x.primary_acc and a.acc=x.other_acc and a.tag='GrossProfit'
            and a.unit=x.unit2 and a.val=x.gp2 and a.start0=e.start0 and a.end0=e.reportperiod
          where a.matched_header and e.earlier=x.original_time and a.later=x.other_time""")
    check(rows('select count(*),count(distinct idx),countif(first_match),countif(later_match),sum(uses) from proof')==[[4,4,1,1,24]],'原件复验')
    q("""create temp table chosen as select b.idx,b.security_id,p.d,p.cutoff,b.reason,b.primary_acc,b.other_acc,
          b.original_time<p.cutoff had_original,b.other_time<p.cutoff had_comparison,w.unit_state,
          b.first_match,b.later_match,false eligible
          from proof b join p using(idx,security_id) join w using(security_id,d)""")
    check(rows("""select count(*),countif(not had_original),count(distinct (security_id,d)) filter(unit_state='MIXED'),countif(eligible)
          from chosen""")==[[24,0,10,0]],'引用范围')
    return dict(cases=rows("""select reason,count(*),countif(first_match),countif(later_match) from proof group by 1 order by 1"""),
       times=rows("""select reason,count(*),count(distinct (security_id,d)),countif(had_comparison),
          countif(not had_comparison) from chosen group by 1 order by 1"""))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('原币比较','proof','idx'),('历史引用','chosen','idx,d')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
