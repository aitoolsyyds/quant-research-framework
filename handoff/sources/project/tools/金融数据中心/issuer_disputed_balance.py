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
from issuer_disputed_axis import REPORT as AX
from issuer_period_cover import Text,extract
from research_gp_clock import inputs
from datetime import date
from collections import Counter
DEST=OUT/'余额期间及历史备选'
REPORT=DEST/'双日期与版本覆盖.json'
POLICY=dict(BASE,目标='按封面及公司披露的实际截止日与列报日确认89个旧版期间关联，验证冲突与多版本的传播路径。',
 范围='全部69个索引金额支持且不同于旧输入期间的申报号，覆盖89个输入、350次直接引用。按受影响证券的全部旧观察反查。',
 输入='固定取件范围、双版SEC目录、逐申报原文、已有资产原始数组、模型选择分支及日期压力试验。',
 判断规则='封面与申报号、表单一致，正文两条解析路径分别命中。实际期末和便利列报日以明确对应语句为准。多版本在同一月份中冲突也核查更早版本，不把相同经济期间当相同披露。口径不明保留。',
 输出='申报号、依据位置、实际期末、列报日、各版日期、是否直接引用、备选冲突及其对时钟的独立影响。',
 业务边界='日期替换只作压力试验。原报截止和实际可用分别记录。明确列报日也不证明所有金额、历史身份、时点或原供应商换算正确。',
 独立验收='复查两种正文解析器、封面和期间关系、原数组对应资产与原始文件。另从原来没有引用的版本及当时已到候选反查全部新冲突。')
def fmt(s):
    return date.fromisoformat(s).strftime('%B %-d, %Y')
def mapping(text,company,act,inp):
    if company=='0000939767':
        start=text.lower().index('for convenience, references')
        stop=text.lower().index('respectively',start)
        line=text[start:stop]
        check(len(line)<680 and 'are indicated' in line,'列报说明')
        left,right=line.replace(' ,',',').split('are indicated')
        def dates(x):return re.findall(r'[A-Z][a-z]+ \d{1,2}, \d{4}',x)
        ax,bx=dates(left),dates(right)
        if len(bx)==1 and len(ax)>1 and bx[0].startswith('December 31, '):
            bx=['December 31, '+y for y in re.findall(r'\b\d{4}\b',right)]
        check(len(ax)==len(bx) and ax.count(fmt(act))==1 and dict(zip(ax,bx))[fmt(act)]==fmt(inp),'明示期间 '+act)
        return inp,start,'EXPLICIT_DISPLAY'
    if company=='0000849547':
        start=text.index('The actual ending dates for the periods presented')
        label={'2016-07-02':'2016-06-30','2016-10-01':'2016-09-30','2016-12-31':'2016-12-31'}[act]
        note=text[start:start+320].split('respectively')[0].replace(' ,',',')
        check(fmt(label)+' and 2015 were '+fmt(act) in note,'按周期间')
        return label,start,'DISPLAY_DIFFERS' if label!=inp else 'EXPLICIT_DISPLAY'
    return None,None,'COVER_ONLY'
def parse(html,kind,co,act,inp):
    a=clean(html);start=re.search('SECURITIES AND EXCHANGE COMMISSION',a,re.I).start()
    parser=Text()
    for j in range(0,len(html),100000):
        parser.feed(html[j:j+100000])
        if co not in ('0000939767','0000849547'):
            bodycheck=' '.join(' '.join(parser.parts).replace(chr(8203),'').split())
            match=re.search('SECURITIES AND EXCHANGE COMMISSION',bodycheck,re.I)
            if match and len(bodycheck)-match.start()>=2000:break
    parser.close()
    b=' '.join(' '.join(parser.parts).replace(chr(8203),'').split())
    pos=re.search('SECURITIES AND EXCHANGE COMMISSION',b,re.I).start()
    output=[]
    for text,i in [(a,start),(b,pos)]:
        body=text[i:i+1800]
        check(('FORM '+kind).lower() in body.lower()[:270] and kind in text[:i+380],'表单')
        hits=extract(body.replace('en ded','ended'))
        check({x[0] for x in hits}=={act},'封面日期 '+str(hits))
        if 'en ded' in body:
            check('dei:DocumentPeriodEndDate' in html and fmt(act) in body,'断词封面')
        display,mark,state=mapping(text,co,act,inp)
        output.append((display,state,i+hits[0][1],mark))
    check(output[0][:2]==output[1][:2],'解析差异')
    return output[0]
def init(db):
    doc=scope(db)
    check(sha(SCOPE)=='edd9de7c90a20bf91a10769ca198bc0ffca89752762cfa66b7c116da9c62d19b' and read(SCOPE)==doc,'清单')
    paths,old,pins=inputs()
    pins[str(SCOPE)]=sha(SCOPE);pins.update(doc['source'])
    db.read_parquet(old).create_view('archive')
    from issuer_facts_audit import REPORT as PROOF
    for r,h,vs in [(AX,'96cdf926a17a0d3e62760b0270007b69bab6e2c733d2f8c432a90f5d10f90ddd',{'changes':'模拟时钟与候选','ledger':'主件线索'}),
         (PROOF,'a94146919b758069937a3f6b56b1a51ff1fa1b486d8de3795a74a4f6a88ea349',{'raw0':'原始数组'})]:
        check(sha(r)==h,'前序');pins[str(r)]=h
        for k,f in vs.items():
            p=r.parent/(f+'.parquet')
            check(sha(p)==read(r)['files'][p.name],'文件');pins[str(p)]=sha(p)
            db.read_parquet(str(p)).create_view(k)
    from issuer_facts_scan import REPORT as SCAN
    from filing_period_index import source
    p=SCAN.parent/'风险原值.parquet'
    check(sha(p)==read(SCAN)['files'][p.name] and sha(source)==read(PROOF)['source'][str(source.resolve())],'实际期末依据')
    pins[str(p)]=sha(p);pins[str(source.resolve())]=sha(source)
    db.read_parquet(str(p)).create_view('refs')
    db.execute("""create temp table checked as select l.idx,l.company,l.acc,r.taxonomy_ns,r.position_idx,r.unit,r.end_day,r.amount,l.filed,l.kind
       from ledger l join refs r using(idx,company,acc) where l.category='BALANCE' and r.tag='Assets' and r.base_unit
          and r.header_ok and r.span_ok and r.at_index and r.number_ok""")
    check(db.execute('select count(*),count(distinct idx) from checked').fetchall()==[(89,89)],'逐个核对')
    company=None
    with ZipFile(source) as z:
        for idx,co,acc,ns,pos,unit,day,amount,filing,kind in db.sql('from checked order by company,idx').fetchall():
            if co!=company:
                data=json.loads(z.read(f'CIK{co}.json'),parse_float=Decimal)
                check(str(data['cik']).zfill(10)==co,'主体');company=co
            value=data['facts'][ns]['Assets']['units'][unit][int(pos)]
            check((value['accn'],value['end'],value['val'],value['filed'],value['form'],value.get('start'))==
                  (acc,day,amount,filing,kind,None),'余额原始位置')
    data=[]
    for co,acc,kind,rel,bucket,n,uses in doc['jobs']:
        if bucket!='ASSET_INDEX':continue
        p,rc=source_file(rel)
        for f in [p,rc]:pins[str(f)]=sha(f)
        (act,inp,count0),=db.execute("""select actual,reportperiod,count(*) from ledger where category='BALANCE' and company=? and acc=? group by 1,2""",[co,acc]).fetchall()
        check(count0==n,'主件')
        try:info=parse(p.read_text(errors='replace'),kind,co,act,inp)
        except Exception as exc:raise ValueError(rel) from exc
        data.append((co,acc,kind,rel,act,inp,*info,n,uses,False))
    db.execute("""create temp table cover(company varchar,acc varchar,kind varchar,src varchar,actual varchar,reportperiod varchar,
       display_day varchar,basis varchar,cover_position int,note_position int,n0 int,uses int,eligible boolean)""")
    db.executemany('insert into cover values (?,?,?,?,?,?,?,?,?,?,?,?,?)',data)
    return pins
def assess(db):
    q=db.execute
    def stats(s):return [list(x) for x in q(s).fetchall()]
    check(stats('select count(*),count(distinct acc),sum(n0),sum(uses) from cover')==[[69,69,89,350]],'范围')
    q("""create temp table pairs as select d.*,c.basis,c.display_day,c.src,c.cover_position,c.note_position,
       a.assets,a.gp,a.modeled_utc::timestamptz clk,b.ordinal prior_idx,b.reportperiod prior_end,
       b.fiscalperiod prior_fp,b.date prior_filed,b.assets prior_assets,b.gp prior_gp,b.modeled_utc::timestamptz prior_clk
       from ledger d join cover c using(company,acc,kind,actual,reportperiod)
          join archive a on a.ordinal=d.idx
          left join archive b on b.security_id=d.security_id and b.dimension=d.dimension and
          left(b.reportperiod,7)=left(d.actual,7) and b.ordinal<>d.idx where d.category='BALANCE'""")
    check(stats('select count(*),count(distinct idx),count(prior_idx),sum(uses) from pairs')==[[89,89,8,350]],'备选')
    check(not q("""select p.idx from pairs p anti join checked r on p.idx=r.idx and p.company=r.company and p.acc=r.acc
       and r.end_day=p.actual and r.amount::decimal(38,4)=p.assets::decimal(38,4) limit 1""").fetchall(),'余额')
    check(not q("""select 1 from pairs where prior_idx is not null and (prior_end<>reportperiod or prior_fp<>fiscalperiod or
       prior_filed>=filed or prior_clk>=clk or actual[:7]<>reportperiod[:7])""").fetchall(),'前版')
    q("""create temp table trace as select p.idx,p.security_id,p.ticker,p.acc,p.company,p.reportperiod,p.actual,p.display_day,
        p.basis,k.d,k.cutoff,k.last_period,k.timely,p.eligible from pairs p join old0 k using(security_id,company,acc,idx)""")
    check(stats('select count(*),count(distinct idx),count(distinct (security_id,d)),countif(not timely) from trace')==[[350,77,236,0]],'直接引用')
    q("""create temp table conflict as select i.security_id,i.d,p.idx,p.prior_idx,p.ticker,p.filed,p.prior_filed,p.clk,
           p.prior_clk,i.reason,i.cutoff,i.prior_state,i.revised_state,i.prior_ids,i.revised_ids,
           p.idx in i.prior_ids as used_before,false eligible
        from pairs p join changes i on i.security_id=p.security_id and i.route=p.dimension
          where i.mode='BALANCE' and p.prior_idx is not null and p.clk<=i.cutoff and p.prior_clk<=i.cutoff and
           date_diff('month',p.actual::date,i.d::date) between 4 and 32""")
    for a,b in [('conflict',"changes where mode='BALANCE' and revised_state='AXIS_CONFLICT' and changed"),
                ("changes where mode='BALANCE' and revised_state='AXIS_CONFLICT' and changed",'conflict')]:
        check(not q('select security_id,d from '+a+' except all select security_id,d from '+b+' limit 1').fetchall(),'错替换范围')
    q("""create temp table effects as select i.*,u.ticker,u.basis,m.index_risk>0 direct0,c.idx conflicting_idx,
        case when c.idx is not null then 'PRIOR_VERSION' else u.basis end mechanism
        from changes i join (select distinct security_id,ticker,basis from pairs) u using(security_id)
        left join m using(security_id,d) left join conflict c using(security_id,d)
        where i.mode='BALANCE' and i.changed""")
    check(stats("""select count(*),count(distinct (security_id,d)),countif(reason='VALUE'),countif(direct0),countif(eligible)
          from effects""")==[[178,178,80,38,0]],'窗口')
    return dict(map=stats("""select basis,count(*),count(distinct acc),sum(uses),countif(assets<>prior_assets) from pairs group by 1 order by 1"""),
       views=stats('select basis,count(distinct (security_id,d)) from trace group by 1 order by 1'),
       conflicts=stats("select count(*),count(distinct idx),countif(reason='VALUE'),countif(used_before) from conflict"),
       impacts=stats("""select mechanism,count(*),countif(reason='VALUE'),countif(changed_ids and reason='VALUE'),countif(direct0)
           from effects group by 1 order by 1"""))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('余额依据','checked','idx'),('封面','cover','acc'),('原行与前版','pairs','idx'),('实际引用','trace','idx,d'),('模拟冲突','conflict','security_id,d'),('日期影响','effects','security_id,d')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'期间情景复验.lock'):run()
