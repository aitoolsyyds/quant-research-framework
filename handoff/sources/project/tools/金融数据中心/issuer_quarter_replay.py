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
from issuer_quarter_basis import ROOT,REPORT as RECON
from issuer_quarter_coverage import REPORT as COVER
from filing_flow_statement import Reader
from collections import defaultdict,Counter
DEST=OUT/'第四季独立核算'
REPORT=DEST/'原件及逐月风险.json'
POLICY=dict(BASE,目标='独立重算所有申报候选的季度金额关系，定位历史引用与待查分支。',
 范围='第四季依赖及其全部候选，另用独立 HTML 解析器重读六组原件，候选不重复计为原行。',
 输入='季包原值定位、累计申报、两批核对凭据、申报原件、历史月度输入列表。',
 判断规则='按申报号用十进制重算，独立排除联合申报、修订、多累计口径和时间反常。单独标识年度日期与申报日未对齐。',
 输出='逐原行风险信息、旧月度输入引用、独立原件重算，保留直接列示及不同口径。',
 业务边界='同一申报的两种提取方式只验证程序，非两个独立数据来源。按金额能复现不证明身份或可用于训练。未改原值。',
 独立验收='核对全部历史观察键的双向差集，重算每条候选及原行计数，复核六项单季列与全年和九个月合计。')
def init(db):
    pins={}
    for report,digest in [(COVER,'5e44d6d6250960981c0e1de0ba7b71c5e8f652c1c2680d18a7abc06b6a8370e6'),
        (RECON,'c95f09000dd35c148a1a7918d19e59bec03ac4ede42f67dcfabbce5f8296121b'),
        (ROLES,'3b2056f2582991da063750c63a77ddcabe45b45ef7094ddf6fe931ee4b84ce0a')]:
        check(sha(report)==digest,'回执');pins[str(report)]=digest
        for name,h in read(report)['files'].items():
            f=report.parent/name
            check(sha(f)==h,'输入 '+name);pins[str(f)]=h
    db.execute("set timezone='UTC'")
    for v,n in [('x','逐原行'),('c','申报对账'),('p','逐观察'),('n','原值定位'),('q','累计申报')]:
        db.read_parquet(str(COVER.parent/(n+'.parquet'))).create_view(v)
    db.read_parquet(str(ROLES.parent/'逐月字段.parquet')).create_view('t')
    db.read_parquet(str(RECON.parent/'受影响观察.parquet')).create_view('old')
    db.execute('create temp table original(idx bigint,adsh varchar,qdoc varchar,displayed bigint,fy_gp bigint,ytd bigint,by_cost boolean)')
    rec=read(RECON)
    for item in rec['items']:
        docs=item['docs'];tables={}
        for form,doc in docs.items():
            path=ROOT/doc['rel'];h=rec['source'][str(path)]
            check(sha(path)==h,'原件');pins[str(path)]=h
            parser=Reader();parser.feed(path.read_text(errors='replace'));parser.close();tables[form]=parser.rows
        key=item['cells'];scale=1000000 if item['ticker']=='CLMT' else 1000
        def figures(form,row):
            line=re.sub(r'\([^)]*\)','',tables[form][row])
            return [Decimal(m.replace(',',''))*scale for m in re.findall(r'\d[\d,]*(?:\.\d+)?',line)]
        a=figures('10-K',key['quarter'])[:4];fy=figures('10-K',key['annual'])[0]
        ytd=figures('10-Q',key['cumulative'])[2];cost=item['ticker']=='QDEL'
        if cost:ytd=figures('10-Q',87)[2]-ytd
        check(a==item['parts'] and sum(a)==fy==item['annual'] and ytd==item['ytd'] and
             fy-ytd==item['vendor']!=a[-1] and a[-1]-item['vendor']==item['gap'],'原件金额')
        db.execute('insert into original values (?,?,?,?,?,?,?)',[item['idx'],docs['10-K']['accession'],
             docs['10-Q']['accession'],int(a[-1]),int(fy),int(ytd),cost])
    return pins

def recheck(db):
    filing=defaultdict(list);amount=defaultdict(list);family=defaultdict(set)
    for i,a,doc,form,nc,end,filed in db.sql('select idx,adsh,qdoc,form,nciks,ending,filed from q').fetchall():
        filing[i,a].append((doc,form,nc,end,filed))
    for i,a,doc,span,ccy,uom,version,value in db.sql('select idx,adsh,doc,qtrs,currency,uom,version,value from n').fetchall():
        if ccy!=uom:continue
        amount[i,a,span].append(Decimal(value) if value else None)
        if span in ('3','4'):family[i,a].add(version.split('/')[0])
    def get(key):
        values=amount[key]
        return values[0] if len(values)==1 else None
    totals=Counter();diff=Counter()
    for i,a,form,fp,nc,end,day,v,qdoc,flag,direct,nine,fy,bridge in db.sql(
       'select idx,adsh,form,fp,nciks,period,sub_day,vendor,qdoc,gp_check,direct,nine,annual,bridge from c').fetchall():
        ds,y,full=[get((i,a,span)) for span in ('1','3','4')]
        check((ds,y,full)==(direct,nine,fy),'申报金额')
        different=ds is not None and v is not None and ds!=v
        check(different==(flag=='DIFFERENT'),'直接列报')
        answer='UNRESOLVED'
        if len(filing[i,a])==1 and v is not None and (form,fp,nc)==('10-K','FY','1'):
            doc,qform,qnc,qe,qday=filing[i,a][0]
            check(qdoc==doc,'三季度申报')
            if (qform,qnc)==('10-Q','1') and all([qe,qday,end,day]) and qe<end<=day and qe<=qday<day and \
               len(family[i,a])==1 and full is not None and y is not None:
                answer='RESIDUAL_EQUALS_INPUT' if v+y==full else 'RESIDUAL_EQUALS_DIRECT' if ds is not None and ds+y==full else 'OTHER'
        check(answer==bridge,'累计关系 '+str(i))
        totals[i]+=1
        if different:diff[i]+=1
    for i,n,k in db.sql('select idx,candidates,conflicts from x').fetchall():
        check((totals[i],diff[i])==(n or 0,k or 0),'原行分母')
    check(sum(totals.values())==29519 and sum(diff.values())==697 and len(diff)==696,'候选')

def assess(db):
    recheck(db)
    q=db.execute
    q("""create temp table expanded as with keys as (select security_id,d,unnest(ids) idx from t where route='ARQ')
      select keys.* from keys inner join x using(security_id,idx)""")
    for a,b in [('expanded','p'),('p','expanded')]:
        check(not q(f'select security_id,d,idx from {a} except all select security_id,d,idx from {b}').fetchall(),'引用重建')
    check(q("""select count(*),countif(displayed=direct and fy_gp=annual and ytd+vendor=fy_gp and
        ((by_cost and nine is null) or (not by_cost and nine=ytd))) from original join c using(idx,adsh,qdoc)""").fetchall()==[(6,6)],'原件与季包')
    q("""create temp table priority as select x.idx,x.security_id,x.ticker,x.reportperiod,x.uses,x.outcome,
        x.vendor,x.candidates,x.conflicts,c.adsh,c.qdoc,c.direct,c.annual,c.nine,c.same_end,c.same_day,
        o.idx is not null has_html,o.ytd html_ytd,
        case when x.candidates>1 then 'MULTIPLE' when o.by_cost then 'HTML_COST'
        when c.bridge='RESIDUAL_EQUALS_INPUT' then 'SINGLE_RESIDUAL'
        when c.bridge='RESIDUAL_EQUALS_DIRECT' then 'DIRECT_ONLY' else 'REVIEW' end grouping0,
        c.direct-x.vendor delta,false eligible
        from x left join c on c.idx=x.idx and x.candidates=1 left join original o on o.idx=x.idx where x.conflicts>0""")
    q("""create temp table exposure as select p.*,priority.grouping0,priority.has_html,priority.delta
        from p join priority using(security_id,idx)""")
    check(q('select count(*),count(distinct idx),sum(uses),countif(eligible) from priority').fetchall()==[(696,696,3510,0)],'风险键')
    check(q("""select count(*),count(distinct (security_id,d)),count(distinct security_id),count(distinct d),countif(has_html),
        countif(eligible or not has_difference) from exposure""").fetchall()==[(3510,3510,340,130,32,0)],'风险月')
    check(q('select count(*) from exposure join old using(security_id,d,idx) where has_html').fetchall()==[(32,)],'旧引用')
    return dict(scope=[31024,29519,150088],differences=[696,697,3510],documents=12,
        groups=[list(r) for r in q("""select grouping0,count(*),countif(uses>0),sum(uses),countif(same_end and same_day)
           from priority group by 1 order by 1""").fetchall()],
        reproduced=list(q("""select count(*),countif(uses>0),sum(uses),countif(has_html) from priority
        where grouping0 in ('HTML_COST','SINGLE_RESIDUAL')""").fetchall()[0]))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('逐原行风险','priority','idx'),('逐月引用','exposure','security_id,d'),('原件复算','original','idx')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
