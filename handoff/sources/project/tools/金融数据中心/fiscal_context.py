"""Evaluate all amount/unit flags against Companyfacts and competing reporting contexts, keeping all disagreements."""
from collections import Counter,defaultdict
from decimal import Decimal
import csv
import json
from pathlib import Path
import tempfile
import zipfile

from center import V,M,guard,external_output_lock,read,sha,check
from governance import PLAN,RULE,WORK
from normalize import connect
from evidence import save_new
from fiscal_amount_impact import OUT as IMP,POLICY as P
from fiscal_numeric import OUT as N
from fiscal_numeric_audit import OUT as AUD
from vintages import source,digest

SCRIPT=Path(__file__)
OUT=WORK/'财务分歧上下文'/sha(SCRIPT)[:16]
POLICY=dict(P,目标='逐申报号核实争议数额对应整表、共同申报主体、分部还是其他口径，并定位同一报告期的后续修订线索。',
 范围='全部金额不同或币种不同的资产、负债与归母权益字段。各申报号、主体、标签、期间和单位独立核对。',
 输入='独立核对后的季度数值、Companyfacts 原包、逐项差异、全部历史分母引用。',
 输出='每个申报字段的原始位置、同份原报精确标签、其他口径及后续披露线索，按实际历史引用留存。',
 判断规则='仅使用同 CIK、表单、登记日、报告期、原申报号和同单位时点余额。另列同表同值的其他上下文、相同期间较晚披露和异币同数。不得以数值吻合证明归属。',
 业务边界='SEC 多条来源同属一个披露体系。分部同数不代表被选用。分类法版本、币种、合并范围、修订生效时间和供应商来源须另证。',
 独立验收='对照完整申报键和全体争议主键数量，再核已存原值和来源序号，确保实际分母未遗漏。结果不授予使用资格。')

def context():
    doc=read(IMP/'回查/回读.json')
    check(doc['binding']==sha(IMP/'范围.json') and all(sha(IMP/'回查'/k)==v for k,v in doc['files'].items()),'screening')
    ledger=read(N/'金额原件.json')
    check(sha(N/'金额原件.json')==read(AUD/'独立复核.json')['source'],'SEC extract')
    for name,h in ledger['parts'].items():
        p=N/name[:-4]/'回读.json'
        check(sha(p)==h and all(sha(p.parent/k)==v for k,v in read(p)['files'].items()),'SEC part')
    return dict(program=sha(SCRIPT),policy=POLICY,version=RULE,snapshot=V,plan=sha(PLAN),company=digest(source),
        zip=str(source.resolve()),screen=sha(IMP/'回查/回读.json'),num=sha(N/'金额原件.json'),test=sha(AUD/'独立复核.json'))

def companyfacts(d,folder):
    index=defaultdict(list)
    rows=d.execute("""select distinct cik,possible_id,field,tag,reportperiod,date,form,unit,taxonomy,amount from target order by 1,2,3""").fetchall()
    for t in rows:
        index[t[0]].append(t[1:])
    check(len(rows)==d.execute('select count(distinct(cik,possible_id,field)) from target').fetchall()[0][0],'issuer keys')
    out=folder/'corroboration.csv'
    tally=Counter()
    with zipfile.ZipFile(source) as z, out.open('w',encoding='utf8',newline='') as f:
        writer=csv.writer(f)
        writer.writerow(['cik','possible_id','field','lookup','member','crc','concept','position','reported','later','other_values'])
        for cik,targets in index.items():
            member='CIK'+cik+'.json'
            if member in z.NameToInfo:
                original=json.loads(z.read(member),parse_float=Decimal)
                check(int(original['cik'])==int(cik),'Companyfacts identity')
                obj=original['facts']
                crc=z.getinfo(member).CRC
            else:
                crc=None
                obj={}
            for acc,field,tag,period,day,form,uom,version,amount in targets:
                ns={'ifrs':'ifrs-full','us-gaap':'us-gaap'}[version.split('/')[0]]
                evidence=[]
                later=[]
                for i,v in enumerate(obj.get(ns,{}).get(tag,{}).get('units',{}).get(uom,[])):
                    if v['end']!=period or v.get('start'):
                        continue
                    if v['accn']==acc and v['filed']==day and v['form']==form:
                        evidence.append((i,str(v['val'])))
                    elif v['filed']>day and Decimal(str(v['val']))!=Decimal(amount):
                        later.append((i,v['accn'],v['filed'],str(v['val'])))
                if not evidence:
                    status='NO_COMPANY' if crc is None else 'NO_EXACT_FACT'
                elif len(evidence)!=1:
                    status='MULTIPLE_FACTS'
                elif Decimal(evidence[0][1])==Decimal(amount):
                    status='SEC_SAME'
                else:
                    status='SEC_DISAGREE'
                tally[status]+=1
                pos,value=evidence[0] if len(evidence)==1 else (None,None)
                writer.writerow([cik,acc,field,status,member,crc,ns+':'+tag,pos,value,
                      json.dumps(later,separators=(',',':')),json.dumps(evidence if len(evidence)>1 else [],separators=(',',':'))])
    d.execute("create temp table crossref as select * from read_csv(?,all_varchar=true,header=true,strict_mode=true)",[str(out)])
    out.unlink()
    return dict(tally)

def make(d,folder):
    d.read_parquet(str(IMP/'回查/逐项差异.parquet')).create_view('screen')
    d.read_parquet(str(IMP/'回查/历史风险引用.parquet')).create_view('history')
    d.execute("""create temp table target as select * from screen where result in ('DIFFERENT_NUMBER','DIFFERENT_UNIT')""")
    tally=companyfacts(d,folder)
    d.execute("""create temp table contexts as
       select h.adsh,h.num_line,h.tag,h.version,h.ddate,h.value,h.uom,h.coreg,h.segments,
        regexp_extract(h.filename,'/(20[0-9][0-9]q[1234])/hits[.]parquet',1) as pack
       from read_parquet(?,filename=true) h semi join target t on t.possible_id=h.adsh
       where h.qtrs='0' and h.tag in ('Assets','Liabilities','StockholdersEquity','EquityAttributableToOwnersOfParent')""",
       [[str(N/k[:-4]/'hits.parquet') for k in read(N/'金额原件.json')['parts']]])
    d.execute("""create temp table cases as select t.*,c.lookup,c.member,c.crc,c.concept,c.position,c.reported,c.later,
        (t.amount::decimal(38,8)=t.original::decimal(38,8)) same_digits,
        c.later<>'[]' later_change
        from target t join crossref c using(cik,possible_id,field)
        join contexts h on h.adsh=t.possible_id and h.pack=t.pack and h.num_line=t.num_line and h.version=t.taxonomy
         and h.tag=t.tag and h.ddate=replace(t.reportperiod,'-','') and h.uom=t.unit and h.value=t.amount
         and h.coreg='' and h.segments=''""")
    for a,b in [('target','cases'),('cases','target')]:
        keys='ticker,dimension,date,reportperiod,field'
        check(not d.execute(f'select {keys} from {a} except all select {keys} from {b} limit 1').fetchall(),'case loss')
    d.execute("""create temp table alternatives as select t.ticker,t.dimension,t.date,t.reportperiod,t.field,
       t.cik,t.possible_id,t.original,t.amount,t.unit,h.coreg,h.segments,h.value,t.pack,h.num_line,
       case when h.coreg<>'' then 'CO_REGISTRANT' else 'SEGMENT' end kind,false eligible
       from cases t join contexts h on h.adsh=t.possible_id and h.pack=t.pack and h.tag=t.tag and h.version=t.taxonomy
         and h.ddate=replace(t.reportperiod,'-','') and h.uom=t.unit and t.unit=t.currency and
         try_cast(h.value as decimal(38,8))=t.original::decimal(38,8)
       where (h.coreg<>'' or h.segments<>'') and regexp_full_match(h.value,'-?[0-9]{1,30}([.][0-9]{1,8})?')
       and h.num_line<>t.num_line""")
    d.execute("""create temp table affected as with alt as
       (select ticker,dimension,date,reportperiod,field,count(*) contexts,countif(kind='CO_REGISTRANT') joint_count
        from alternatives group by 1,2,3,4,5)
       select i.security_id,i.observation_date,i.ticker,i.possible_id,i.idx,t.result,t.lookup,t.unit,t.currency,
        t.amount,t.original,t.same_digits,t.later_change,i.thousand,a.contexts,a.joint_count,false eligible from history i
        join read_parquet(?) v on i.idx=v.ordinal and i.security_id=v.security_id
        join cases t on t.field='assets' and v.ticker=t.ticker and v.dimension=t.dimension and v.date=t.date and
         v.reportperiod=t.reportperiod and v.possible_id=t.possible_id and i.result=t.result
        left join alt a on a.field=t.field and a.ticker=t.ticker and a.dimension=t.dimension and a.date=t.date and a.reportperiod=t.reportperiod
        where i.relation='DENOMINATOR'""",[str(IMP/'回查/关联变化.parquet')])
    expected=read(IMP/'回查/回读.json')['results']['selected']['observations']
    check(d.execute('select count(*),count(distinct(security_id,observation_date)) from affected').fetchall()==[(expected,expected)],'exposure')
    for name,table in [('同申报字段','crossref'),('逐项口径','cases'),('其他上下文','alternatives'),('实际分母','affected')]:
        src=folder/(name+'.parquet')
        d.execute(f'copy {table} to ? (format parquet,compression zstd)',[str(src)])
        d.read_parquet(str(src)).create_view('saved',replace=True)
        for a,b in [(table,'saved'),('saved',table)]:
            check(not d.execute(f'select * from {a} except all select * from {b} limit 1').fetchall(),'persistence')
    def report(sql):
        q=d.execute(sql)
        return [dict(zip([c[0] for c in q.description],r)) for r in q.fetchall()]
    return dict(unique=tally,comparison=report("""select result,lookup,count(*) n,countif(same_digits) same_number,
           countif(later_change) subsequent from cases group by 1,2 order by 1,2"""),
        alternatives=report("""select kind,count(*) n,count(distinct(ticker,dimension,date,reportperiod,field)) flagged,
           count(distinct possible_id) filings from alternatives group by 1 order by 1"""),
        history=report("""select result,lookup,count(*) n,countif(same_digits) same_number,countif(contexts>0) alternate,
           countif(joint_count>0) joint_count,countif(later_change) subsequent from affected group by 1,2 order by 1,2"""))

def run():
    guard(OUT,4<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    cfg=context()
    key=save_new(OUT/'范围.json',cfg)
    dest=OUT/'分歧'
    if not dest.exists():
        with tempfile.TemporaryDirectory(dir=OUT) as tmp,connect() as d:
            here=Path(tmp)/'分歧'
            here.mkdir()
            results=make(d,here)
            check(sha(SCRIPT)==cfg['program'],'changed')
            save_new(here/'回读.json',dict(binding=key,stats=results,files={p.name:sha(p) for p in here.glob('*.parquet')},eligible=False))
            here.rename(dest)
    checked=read(dest/'回读.json')
    check(checked['binding']==key and all(sha(dest/k)==v for k,v in checked['files'].items()),'binding')
    print(sha(dest/'回读.json'),checked['stats'])
if __name__=='__main__':
    with external_output_lock(M/'财报分歧复核.lock'):
        run()
