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
DEST=OUT/'跨主体季度口径'
REPORT=DEST/'年报与原九个月.json'
ROOT=O/'01_原始数据源/SEC/原始申报文件'
POLICY=dict(BASE,目标='逐键区分年报直接列示的第四季、全年减三季报累计、全年减三个独立季度。',
 范围='上次核查的六项不同发行人第四季毛利。只用匹配的申报号、10-K 和同财年前九个月 10-Q，保留后续修订清单。',
 输入='SEC 申报索引、12 份原报、季包单季字段、原报财务版本、月度引用表。',
 判断规则='逐表核实主体、期间、单位、年度收入与成本的毛利关系。三种差分分开，年报前三季重列不倒填原季度。',
 输出='按供应商原行、SEC 申报主体分别记录旧值、列报值、期间差分、原文位置、受理时间与逐月标记。只供口径核查。',
 业务边界='本层证实列报和差额，不能断言供应商内部算法。历史法律及会计连续性、供应商到达与下游重验未完成，禁止覆盖原值。',
 修复边界='收入口径及成本项目可能同时变动。只列出依赖和候选，不单改毛利，不使用未来公告填空。',
 独立验收='用 HTMLParser 逐格复原表格、独立检查九个月组成与分期、季包、累计精度及原观察键。')
SPEC={
121497:(1576,716,99,713,96,'RECAST_2013'),
182576:(1010,361,98,358,95,'THIRD_QUARTER_CHANGE'),
996675:(1435,712,100,709,97,'DISPLAY_DIFFERENCE'),
1567180:(986,570,89,568,87,'AMORTIZATION'),
2352619:(1213,739,80,732,73,'DISPLAY_DIFFERENCE'),
2588554:(2088,1216,118,1214,116,'DISCONTINUED')}
HASHES={"121497":["9555030cfb336929467e6b602873d35e5d73958fd11e736788bce0d2ba59add2","a118fd2f39f26607214759481d26821ad38e9f5758d5a421aa608cb912e94292"],"182576":["cb97e1e349381cff6ed28ad247ddae75d6948aa4164cc0395689b8e7393225a5","f2ad8aa1065e97a2491c1236bb7d9cf90b40768e82b36d64ca06ca9d129af266"],"996675":["9f72bbc4b915e668c3b722ac1f8898646f7d63cf03e91f7741897a5ed00b86ad","c8a0a5f5cd1efb693e2ab39f503828efab06cf4dc7a8bf634e3cecd6f47ecfe5"],"1567180":["3877ae63951d793d6540e01410f674397c42df45190497052864d092806d755d","3f86f945b1ea5cafaa212e96bbb7793dc143b776f76fdcbe7898bfee718199b0"],"2352619":["66ff23170b0c815cf412d321a864dad3c2209acc174b34eee2c55c7a168b0137","e8942e2b9b8c425d0405c8166ab903ec2275ba0d093aef973815523c5f02e1d9"],"2588554":["0908a1c490c4e417de2b9fa4ed9f0a6ff3d1a33abfb7fe7c7ca492e6ee78349c","5d7233659c1867dc33a02beae0e032e770f93cbeb34b26dc1d4ad7d6bab58f73"]}

def init(db):
    pins={}
    def pin(p,h):
        check(sha(p)==h,'来源 '+str(p));pins[str(p)]=h
    for p,h,files in [(AUD,'54658b5a2c27072e4e3bb4c2697a2b87b8f536c8dd5174a58b97c48411732144',{'six':'第四季对照','entries':'原年度及各季'}),
        (ROLES,'3b2056f2582991da063750c63a77ddcabe45b45ef7094ddf6fe931ee4b84ce0a',{'use0':'原行用途','trace':'逐月字段'})]:
        pin(p,h)
        for v,k in files.items():
            f=p.parent/(k+'.parquet');pin(f,read(p)['files'][f.name]);db.read_parquet(str(f)).create_view(v)
    pin(RECEIPT,'1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0');pin(PACKAGE,read(RECEIPT)['digest'])
    db.execute("set timezone='UTC'")
    return pins
def locate(z,cik,yr):
    main='CIK'+cik+'.json';obj=json.loads(z.read(main))
    check(int(obj['cik'])==int(cik),'发行人')
    docs=obj['filings'];items={}
    for member in [main]+[t['name'] for t in docs['files']]:
        doc=docs['recent'] if member==main else json.loads(z.read(member))
        for j,rp in enumerate(doc['reportDate']):
            form=doc['form'][j]
            if form not in ('10-K','10-Q','10-K/A','10-Q/A') or rp not in (yr+'-12-31',yr+'-09-30'):continue
            acc=doc['accessionNumber'][j];name=doc['primaryDocument'][j]
            check(form not in items and member.startswith('CIK'+cik),'多版本')
            items[form]=dict(issuer=cik,form=form,period=rp,accession=acc,member=member,line=j,filed=doc['filingDate'][j],
                received=doc['acceptanceDateTime'][j],rel=f"{int(cik)}/{acc.replace('-','')}/{name}")
    check(set(items)=={'10-K','10-Q'} and items['10-K']['period']==yr+'-12-31' and items['10-Q']['period']==yr+'-09-30','原报或修订')
    return items
def open_doc(meta,h,pins):
    p=ROOT/meta['rel'];r=Path(str(p)+'.json');rec=read(r)
    check(p.resolve().is_relative_to(ROOT.resolve()) and rec['url']=='https://www.sec.gov/Archives/edgar/data/'+meta['rel'] and
        sha(p)==rec['sha256']==h and rec['bytes']==p.stat().st_size,'申报摘要')
    pins[str(p)]=h;pins[str(r)]=sha(r)
    return rows(p),clean(p.read_text(errors='replace'))
def numbers(line,unit):
    line=re.sub(r'\([^)]*\)','',line)
    return [int(Decimal(x.replace(',',''))*unit) for x in re.findall(r'\d[\d,]*(?:\.\d+)?',line)]
def examine(db,pins):
    results=[]
    with ZipFile(PACKAGE) as z:
        for idx,ticker,cik,adsh,period,uses,gp,sec in db.sql('select idx,ticker,issuer,adsh,reportperiod,uses,gp,value from six order by idx').fetchall():
            year=period[:4];docs=locate(z,cik,year)
            check(docs['10-K']['accession']==adsh,'年报')
            ann,body=open_doc(docs['10-K'],HASHES[str(idx)][0],pins)
            sub,third=open_doc(docs['10-Q'],HASHES[str(idx)][1],pins)
            n,a,b,sales,s3,cause=SPEC[idx]
            unit=1000000 if ticker=='CLMT' else 1000
            label='in millions' if unit==1000000 else 'in thousands'
            pos=body.index(ann[n]);context=body[pos-1350:pos].lower()
            pos3=third.index(sub[b]);prev=third[pos3-850:pos3].lower()
            check('quarter' in context and year in context and ('fourth quarter' in context or 'dec' in context)
                and label in context and label in prev and 'nine months ended september 30' in prev and year in prev,'单位与期间 '+ticker)
            check(ann[n].startswith(('Gross margin','Gross profit')) and ann[a].startswith(('Gross margin','Gross profit')),'列名')
            shown=numbers(ann[n],unit);quarter=shown[3];annual=numbers(ann[a],unit)[0]
            check(len(shown) in (4,5) and (len(shown)==4 or shown[4]==annual) and
                sum(shown[:4])==annual and quarter==Decimal(sec),'年报季度合计')
            rev=numbers(ann[sales],unit)[0]
            cost=numbers(ann[a-(2 if ticker in ('ECOL','ARRS') else 1)],unit)[0]
            check(rev-cost==annual,'年报主表')
            rev9=numbers(sub[s3],unit)[2]
            charges=[b] if ticker=='QDEL' else ([b-1,b-2] if ticker=='ECOL' else [b-(2 if ticker=='ARRS' else 1)])
            cost9=sum(numbers(sub[m],unit)[2] for m in charges)
            ytd=rev9-cost9
            check(ticker=='QDEL' or ytd==numbers(sub[b],unit)[2],'前九个月')
            fiscal={p[-2:]:[dt,rp,int(g),int(r),int(c)] for p,dt,rp,g,r,c in db.execute(
               'select fiscalperiod,date,reportperiod,gp,revenue,cor from entries where idx=?',[idx]).fetchall()}
            check(fiscal['FY'][2:]==[annual,rev,cost] and fiscal['Q4'][2:]==[int(gp),rev-rev9,cost-cost9]
               and annual-ytd==int(gp)!=quarter,'旧口径 '+ticker)
            for k,slot in [('10-K','FY'),('10-Q','Q3')]:
                check([docs[k]['filed'],docs[k]['period']]==fiscal[slot][:2],'原日期')
            note=[]
            if idx==121497:
                note=['June 30, 2013 and September 30, 2013 have been recasted','Motorola Home acquisition']
            if ticker=='QDEL':
                note=['Includes reclassification of $1.6 million , $1.7 million and $1.8 million','to cost of sales expense for the first, second and third quarters']
                check('$5,122' in sub[b] and quarter-int(gp)==5122000,'摊销')
            if ticker=='CLMT':
                note=['classified the results of operations for Anchor as discontinued operations for all periods presented','own reportable segment as oilfield services']
                check(sub[1168]=='Oilfield services:' and sub[1169].startswith('Gross profit $ 50.5 ') and
                    numbers(sub[1169],unit)[0]==quarter-int(gp) and 'Nine Months Ended September 30, 2017' in third[third.index(sub[1169])-900:third.index(sub[1169])],'终止经营')
            check(all(x in body for x in note),'归因说明 '+ticker)
            results.append(dict(idx=idx,ticker=ticker,docs=docs,uses=uses,field='gp',dimension='ARQ',reportperiod=period,unit='USD',scale=unit,
                annual=annual,revenue=rev,cost=cost,ytd=ytd,revenue9=rev9,cost9=cost9,vendor=int(gp),direct=quarter,gap=quarter-int(gp),
                parts=shown[:4],prior=[fiscal[k][2] for k in ('Q1','Q2','Q3')],anchors=[[body.index(x),x] for x in note],cause=cause,
                cells=dict(annual=a,quarter=n,cumulative=b),vendor_arrival=None,rollback='ORIGINAL_UNCHANGED',eligible=False,applied=False))
    check(set(x['idx'] for x in results)==set(SPEC),'未覆盖')
    return results
def run():
    guard(OUT,5<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);items=examine(db,pins);q=db.execute
        q("""create temp table risk as select s.idx,s.ticker,s.issuer,s.adsh,s.reportperiod,s.gp::bigint vendor,s.value::bigint disclosed,
           u.security_id,u.d,u.route,u.last_period,u.final_id,t.cutoff,t.ids,t.eligible from six s join use0 u using(idx)
           join trace t on u.security_id=t.security_id and u.d=t.d and t.route=u.route and list_contains(t.ids,u.idx)""")
        check(q("""select count(*),count(distinct (security_id,d)),countif(eligible or last_period or route!='ARQ') from risk""").fetchall()==[(32,32,0)],'月度引用')
        for x in items:
            check(q('select count(*),countif(cutoff<=?::timestamptz) from risk where idx=?',[x['docs']['10-K']['received'],x['idx']]).fetchall()==[(x['uses'],0)],'受理顺序')
        files=persist(db,Path(tmp),[('受影响观察','risk','idx,d')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=dict(documents=12,uses=32,rows=len(items)),items=items,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),[(x['ticker'],x['gap']) for x in items])
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
