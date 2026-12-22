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

from issuer_disputed_sources import REPORT as SCOPE,ROOT,scope,source_file
from issuer_disputed_balance import REPORT as COVER,AX,mapping,Text,extract
from issuer_period_evidence import REPORT as FIRST
from collections import Counter
DEST=OUT/'申报期间完整对照'
REPORT=DEST/'期间处置与实际引用.json'
POLICY=dict(BASE,目标='对全部329处双版本SEC申报元数据与输入期末差异给出逐件依据及按月影响。识别同一机构对列报日的明确说明。',
 范围='继承75个已核关联，复核余下254个关联的213个申报原件。包括多候选重复引用、跨年周、非定期表单和修订。',
 输入='经核实的原报封面、正文和附表标识。仅按主件能证实的范围判定，历史可用性独立检查。',
 判断规则='分开原始索引日、封面或明确报告截止日、正文便利列报日、模型输入期末和接受时间。两个解析器一致才登记。遇到多个截止日、非财报或没有完整证据时单列。以明确文字认定便利列报关系。',
 业务边界='只验证归属日期。日期相同不决定金额、实际到账、原报选择、历史证券资格和使用许可。日期未解真实影响隔离，保留原值与更正依据。',
 输出='新取件正文位置、全量逐行状态、争议申报全体历史引用和按证券月去重的复核清单。已知漏标不从旧表引入。',
 独立验收='独立HTML路径，逐项按旧观察依赖逆查原行及申报号。核对已验证69份余额文件和既有75个控制键。')
def interpret(text,kind,co,act,inp,acc):
    head=re.search('SECURITIES AND EXCHANGE COMMISSION',text,re.I)
    start=0 if not head or extract(text) else head.start()
    body=text[start:start+1800]
    if kind=='10-KT':
        m=re.search(r'\btransition period from\s+([A-Za-z]+ \d{1,2}\s*,?\s*\d{4})\s+(?:to|through)\s+([A-Za-z]+ \d{1,2}\s*,?\s*\d{4})',body,re.I)
        if not m or not re.search(r'(?:☒|\[\s*x\s*\]|[xýþ])\s*transition report',body[:m.start()],re.I):
            return None,None,None,None,'CHECK_TRANSITION'
        def iso(z):return datetime.strptime(' '.join(z.replace(',',' ').split()),'%B %d %Y').date().isoformat()
        check(iso(m[1])<iso(m[2]),'过渡期')
        return iso(m[2]),None,start+m.start(),None,'TRANSITION'
    if kind in ('8-K','8-K/A'):
        return None,None,None,None,'EVENT_ONLY'
    if acc=='0001193125-18-359203':
        j=text.index('re-issued its consolidated financial statements as at December 31, 2017 and 2016')
        return '2017-12-31',None,j,None,'REISSUE_OTHER'
    if acc=='0001104659-20-098104':
        j=text.index('interim results for the six months ended June 30, 2020')
        return '2020-06-30',None,j,None,'INTERIM'
    locations=extract(body.replace('en ded','ended'))
    if kind.startswith('6-K'):
        j=text.index('Unaudited Condensed Consolidated Financial Statements for the period ended September 30, 2021')
        return '2021-09-30',None,j,None,'EXHIBIT_TITLE'
    if len({r[0] for r in locations})!=1:return None,None,None,None,'UNCERTAIN'
    shown,offset,_=locations[0]
    if kind.replace('KT','K').replace('/A','') not in text[:start+780].upper():
        return None,None,None,None,'CHECK_FORM'
    if co=='0000939767':
        check(shown==act,'按周报告')
        label,j,state=mapping(text,co,act,inp)
        return shown,label,start+offset,j,state
    return shown,None,start+offset,None,'COVER'
def read_pair(p,kind,co,act,inp,acc):
    html=p.read_text(errors='replace')
    text=clean(html)
    a=interpret(text,kind,co,act,inp,acc)
    parser=Text()
    for j in range(0,len(html),120000):
        parser.feed(html[j:j+120000])
        buf=' '.join(' '.join(parser.parts).replace(chr(8203),'').split())
        if len(buf)>max(3000,(a[2] or 0)+2200,(a[3] or 0)+1600):break
    parser.close()
    buf=' '.join(' '.join(parser.parts).replace(chr(8203),'').split())
    b=interpret(buf,kind,co,act,inp,acc)
    if a[:2]!=b[:2] or a[4]!=b[4]:return None,None,None,None,'PARSER_DISAGREE'
    return a
def init(db):
    doc=scope(db)
    check(sha(SCOPE)=='edd9de7c90a20bf91a10769ca198bc0ffca89752762cfa66b7c116da9c62d19b' and read(SCOPE)==doc,'清单')
    pins={str(SCOPE):sha(SCOPE),**doc['source']}
    for r,h,vs in [(AX,'96cdf926a17a0d3e62760b0270007b69bab6e2c733d2f8c432a90f5d10f90ddd',{'ledger':'主件线索'}),
         (COVER,'3390a87b04efaa2d111f2c1b776ccb2e98649659971f15cb6dcb1eef251274cd',{'bal':'封面','verified':'原行与前版'}),
         (FIRST,'84bebc34a48b661758904421a9a03623f9be1e1d25c49c491339fdda87b2da4d',{'controls':'逐键处置','known':'历史引用'})]:
        check(sha(r)==h,'前序');pins[str(r)]=h
        for k,f in vs.items():
            p=r.parent/(f+'.parquet')
            check(sha(p)==read(r)['files'][p.name],'文件');pins[str(p)]=sha(p)
            db.read_parquet(str(p)).create_view(k)
    keys={r[0]:r[1:] for r in db.sql('select distinct acc,actual,reportperiod from targets').fetchall()}
    data=[]
    for co,acc,kind,rel,bucket,n,uses in doc['jobs']:
        p,rc=source_file(rel)
        for f in [p,rc]:pins[str(f)]=sha(f)
        act,inp=keys[acc]
        if bucket=='ASSET_INDEX':
            (label,i,j,state),=db.execute('select display_day,cover_position,note_position,basis from bal where acc=? and src=?',[acc,rel]).fetchall()
            result=act,label,i,j,state
        else:
            try:result=read_pair(p,kind,co,act,inp,acc)
            except Exception as exc:raise ValueError(rel) from exc
        data.append((co,acc,kind,rel,act,inp,*result,n,uses,False))
    db.execute("""create temp table proof(company varchar,acc varchar,kind varchar,src varchar,actual varchar,reportperiod varchar,
         shown varchar,display_day varchar,location0 int,location1 int,method varchar,n0 int,uses int,eligible boolean)""")
    db.executemany('insert into proof values (?,?,?,?,?,?,?,?,?,?,?,?,?,?)',data)
    return pins

def assess(db):
    q=db.execute
    def stats(sql):return [list(x) for x in q(sql).fetchall()]
    check(stats('select count(*),count(distinct acc),sum(n0),sum(uses) from proof')==[[213,213,254,988]],'原件')
    q("""create temp table dates as select l.*,s.earlier,s.later,
          coalesce(p.shown,c.expected) stated,p.display_day,coalesce(p.src,c.source0) src,
          coalesce(p.location0,c.location0) at_text,p.location1 note,
          coalesce(p.method,c.method) method,
          case when stated is null then 'UNRESOLVED' when stated=l.reportperiod then 'INPUT_END'
               when display_day=l.reportperiod then 'DISPLAY_END' when display_day is not null then 'DISPLAY_CONFLICT'
               when stated=l.actual then 'INDEX_END' else 'OTHER_END' end outcome,
          outcome in ('INPUT_END','DISPLAY_END') as period_support
       from ledger l join s using(idx,company,acc,kind,actual,reportperiod)
         left join proof p using(acc,company,kind,actual,reportperiod)
         left join controls c on l.idx=c.idx and l.acc=c.acc and l.company=c.company and c.method is not null""")
    check(stats("""select count(*),count(distinct (idx,company,acc)),count(distinct idx),count(distinct acc),sum(uses),
          countif(src is null or method is null or earlier is distinct from later or eligible),countif(category='CONTROL' and not period_support)
          from dates""")==[[329,329,327,277,1340,0,0]],'合并')
    q("""create temp table active as select a.*,t.d,t.cutoff,t.last_period,t.route,t.linked_count,
         a.later<t.cutoff accepted,
         case when a.cnt>1 then 'MULTI'
           when not accepted then 'CLOCK_REVIEW'
           when period_support then 'DATE_EXPLAINED'
           when outcome='DISPLAY_CONFLICT' then 'DISPLAY_REVIEW'
           when outcome='INDEX_END' then 'PERIOD_REVIEW'
           else 'FILING_REVIEW' end action0
       from dates a join tr t using(idx,security_id,reportperiod,dimension,filed)""")
    for left,right in [('known','active'),('active','known')]:
        check(not q(f"""select security_id,d,idx,acc,cutoff,last_period from {left}
                    except all select security_id,d,idx,acc,cutoff,last_period from {right} limit 1""").fetchall(),'实际引用')
    check(not q("""select 1 from dates d left join (select idx,acc,count(*) n from active group by 1,2) a using(idx,acc)
      where d.uses<>coalesce(n,0) limit 1""").fetchall(),'原行频次')
    q("""create temp table review as select security_id,d,count(*) n,
         countif(action0='DATE_EXPLAINED') explained,countif(action0<>'DATE_EXPLAINED') pending,
         countif(action0<>'DATE_EXPLAINED' and last_period) latest_review,
         countif(action0='MULTI') multi_n,countif(not accepted) late0,
         countif(outcome='DISPLAY_END') mapped_n,countif(category<>'CONTROL') recent_n,false eligible
       from active group by 1,2""")
    check(stats("""select count(*),sum(n),sum(late0),countif(recent_n>0),countif(eligible) from review""")
          ==[[970,1340,0,736,0]],'覆盖')
    check(not q("""select 1 from review full join (select security_id,d from m where date_risk>0) m using(security_id,d)
            where coalesce(recent_n>0,false)<>(m.d is not null) limit 1""").fetchall(),'全部补标')
    q("""create temp table queue as select a.*,s.acc other_acc,s.kind other_kind,s.actual other_end,s.exact_asset other_asset,
      s.exact_gp other_gp,s.earlier other_stamp,s.linked other_linked
      from dates a left join s on s.idx=a.idx and s.acc<>a.acc
      where a.cnt>1 or not a.period_support""")
    return dict(results=stats("""select outcome,count(*),count(distinct acc),countif(uses>0),sum(uses) from dates group by 1 order by 1"""),
       flags=stats('select method,count(*),sum(n0) from proof group by 1 order by 1'),
       positions=stats("""select action0,count(*),count(distinct idx),count(distinct (security_id,d)) from active group by 1 order by 1"""),
       monthly=stats("""select count(*),countif(pending=0),countif(pending>0),countif(latest_review>0),countif(multi_n>0),
           countif(recent_n>0 and pending=0),countif(mapped_n>0),countif(late0>0) from review""")[0])
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('新取主件','proof','acc'),('逐申报','dates','idx,acc'),('历史引用','active','security_id,d,idx,acc'),('按月处置','review','security_id,d'),('待查与备选','queue','idx,acc,other_acc')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'期间情景复验.lock'):run()
