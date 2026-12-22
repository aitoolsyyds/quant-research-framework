"""Reconcile early evidence for the late group, then trace revenue-version conflicts back to the original GP inputs."""
from center import M,V,guard,check,read,sha,external_output_lock,Path
from evidence import save_new
from governance import WORK,RULE,PLAN
from normalize import connect
from research_gp_package_check import REPORT as PROOF,LOC,BATCH,ORIGINAL,VERSION,POLICY as BASE
from window_exceptions import RAW
from review_amounts import clean
import re
SCRIPT=Path(__file__)
OUT=WORK/'V2.2财报时点核查'/sha(SCRIPT)[:16]
REPORT=OUT/'迟报之前的原始披露.json'
POLICY=dict(BASE,目标='全部追查仅能找到较迟同期间定期报表的已使用原行。保留更早披露及季报、年报的口径冲突。',
 范围='8条原行全部引用，另追查同主体两年度各季度。保持原始与后期口径分离。',
 输入='已验明细及SEC原件和附表，已存原行数值和引用关系，时序保留SEC登记及接收。',
 判断规则='按原报表单位、金额标签及日期核对。年度减九个月和发行人第四季表分别复核。管理层说明和财报不视作两个独立数据源。',
 输出='原件定位、接收时间、截止时点、值及推导关系、原始引用与潜在影响。保留限制，不作更正。',
 业务边界='主体不同、无毛利科目、缺少到达时间均不可自动放行。按财报日期不同区分可见性。不按最新年报回填当时数值。',
 独立验收='按申报人及申报号复核定位。比较原表金额和既有输入，核对受影响月份而不运行因子。')
DOCS={'352998/000162828018010967/teligentinc10q06302018.htm': '1caba3f30805faec59912eda6ebb5b905df7e5c617504ab63afd4a040ba343e7',
 '1100441/000119312519063391/d674465d10k.htm': 'a3d3669bc2bd9a2d7a3816398cbe17868954a144a5b898583dc87fb389820634',
 '1710350/000121390020007187/ea119898ex99-1_goldenbull.htm': 'c659dd1430a08e8a80b0eefbb751698e7b7fa32a99ceadf96c9db3fa9c3f39a1',
 '1854368/000121390023025631/ea175781ex99-2_digihost.htm': '1c97098bc7de581953d4aad0319e5f0c5e916ae153b74a5413094517cf8b51a9',
 '1854368/000121390024029601/ea020301901ex99-2_digi.htm': 'c58169e0f5b6440cedb68974a4561a71c9c2fbc3351e51ec396e66c4e98b283e',
 '2038439/000173112225001188/e6804_s-1.htm': 'ad28832afdbd3c035c350ad1b7b91e1ee742204bd2edc583b7986770eee06de2',
 '1854368/000121390023086381/ea188230ex99-1_digihost.htm': '0bc2f66c74f20987990172d331419509fd8c8dd2abc17f5b4cb8e1103ebff258',
 '1854368/000121390023025631/ea175781ex99-3_digihost.htm': '14932f932106fcfc0c62b9cda78236e6edd315d267458b35fa8271a52af41e5c',
 '1854368/000121390024029601/ea020301901ex99-3_digi.htm': 'fe1f59a435598902283c2d209325eef5f5e113407d08c39eacfccfd66286afc9',
 '1710350/000121390020007187/0001213900-20-007187-index.htm': '95c5c4de5f27fa6ca1b05b4c80be59a0df20befcab1dfa4373fd187ee82de9d6',
 '1854368/000121390023025631/0001213900-23-025631-index.htm': 'dd808e1cb85ba15e85663593658d890f14932fa17b483bbf154160cdf7865711',
 '1854368/000121390024029601/0001213900-24-029601-index.htm': '7c3f3f1bf2e0a6b4a8d10ef3bf89bf44b41f84164809dae863b3a8a0dc2a7d23',
 '1854368/000121390023086381/0001213900-23-086381-index.htm': 'a0084aa35ea4fbe1fe06e1e975b04004217e84567fee0b8ff3c3fbf2cf7e5883'}
def docs(pins):
    texts=[]
    for uri,h in DOCS.items():
        f=RAW/uri;side=Path(str(f)+'.json')
        r=read(side)
        check(sha(f)==h==r['sha256'] and r['url']=='https://www.sec.gov/Archives/edgar/data/'+uri,'申报原件')
        pins[str(f)]=h;pins[str(side)]=sha(side)
        texts.append(clean(f.read_bytes().decode('utf8','replace')))
    for n,m in [(2,9),(3,10),(4,11),(6,12),(7,10),(8,11)]:
        check(list(DOCS)[n].split('/')[-1] in texts[m] and list(DOCS)[n].split('/')[1]==list(DOCS)[m].split('/')[1],'附表验证')
    return texts
def verify(db,t,targets):
    q=lambda s:db.execute(s).fetchall()
    db.execute("set timezone='UTC'")
    for name,base,file in [('b',BATCH,'输入与季包'),('o',ORIGINAL,'观察与限制'),('e',LOC,'全部线索')]:
        db.read_parquet(str(base/(file+'.parquet'))).create_view(name)
    data={i:v for i,*v in q("""select idx,ticker,security_id,cik,fiscalperiod,currency,assets::bigint,revenue::bigint,cor::bigint,gp::bigint,used_count
        from b where idx in (select unnest("""+str(targets)+""")) or (ticker='DGXX' and left(fiscalperiod,4) in ('2022','2023'))""")}
    check(len(data)==15 and all(v[4]=='USD' for v in data.values()),'核对范围')
    for i,v in data.items():check(v[6]-v[7]==v[8],'原报收入成本')
    cases=[]
    docs_for={443150:5,451835:1,1387805:0,2016358:4,2648540:3,3055963:2,3117536:8,3198336:1,1548030:6,1510226:7}
    check(set(docs_for)-set(targets)=={1548030,1510226},'迟报分母')
    for i,n in sorted(docs_for.items()):
        src=list(DOCS)[n];issuer,accession,file=src.split('/')
        matches=db.execute("""select e.issuer,e.accession,e.form,e.filed,e.stamp,e.same_cik,e.document,b.first_used::varchar
            from e join b using(idx) where e.idx=? and e.issuer=? and replace(accession,'-','')=? and e.received<b.first_used and e.same_day""",
            [i,issuer.zfill(10),accession]).fetchall()
        check(len(matches)==1 and (matches[0][6]==file or 'ex99' in file) and (matches[0][5] or data[i][0]=='SRGAQ'),'历史定位')
        cases.append(dict(idx=i,file=src,source_locator=list(matches[0]),inputs=data[i]))
    def fragment(n,*need):
        check(all(x in t[n] for x in need),'原文 '+str(n))
    fragment(0,'SHEETS (in thousands, except share and per share information) June 30, 2018','Total assets $ 186,667',
         'Three months ended June 30, Six months ended June 30, 2018 2017 2018 2017 Revenue, net $ 16,751','Cost of revenues 11,728')
    fragment(1,'Year Ended December 31, 2018 2017 2016 2015 2014 (In thousands','Gross profit 140,123','Total assets 361,186',
             'December 31, 2018 Quarter Ended: Revenues $ 69,890 $ 70,685 $ 69,064 $ 71,216 Gross profit 33,682 30,040 37,655 38,746')
    fragment(2,'December 31, December 31, 2019 2018 USD USD','Total assets 6,567,468','Total operating revenues, net 4,588,038')
    fragment(3,'United States Dollars) Year Ended December 31, 2022','Total assets $ 52,599,561','Gross profit (loss) (6,797,337','mining (note 3) $ 24,190,060')
    fragment(4,'United States Dollars) Year Ended December 31, 2023','Total assets $ 42,147,347','Gross loss (9,667,124','Total revenue 26,112,908')
    fragment(5,'VISIONWAVE TECHNOLOGIES INC. BALANCE SHEETS March 31, 2025','Total Assets $ 168,884','Operating costs $ $')
    fragment(6,'Total revenue 5,357,063 3,735,014 15,331,574 18,507,951','Gross loss (2,530,913 ) (3,761,008 ) (5,706,572 ) (2,319,423 )')
    fragment(7,'2022-December 31 5,682,019','cost of sales was $10,160,023')
    fragment(8,'reported in United States dollars','cost of sales was $14,741,886','2022-December 31 5,682,019')
    verified={443150:[168884,None,None],451835:[361186000,280855000,140123000],1387805:[186667000,16751000,(16751-11728)*1000],
      2016358:[42147347,26112908,-9667124],2648540:[52599561,24190060,-6797337],
      3055963:[6567468,4588038,None],3198336:[361186000,71216000,38746000]}
    fragment(1,'Revenues $ 280,855 $ 279,563')
    for i,(a,r,g) in verified.items():
        x=data[i]
        check(a==x[5] and (r is None or r==x[6]) and (g is None or g==x[8]),'金额错配')
    by_year={}
    for year,total,interim,md,cost in [(2022,2648540,18507951,7,10160023),(2023,2016358,15331574,8,14741886)]:
        qtr={s[3][-2:]:i for i,s in data.items() if s[0]=='DGXX' and s[3].startswith(str(year))}
        ids=[qtr['Q'+str(n)] for n in range(1,5)]
        annual=data[total];q4=data[ids[-1]]
        old=[data[k][6] for k in ids]
        table={label:int(value.replace(',','')) for label,value in re.findall(str(year)+r'-(March 31|June 30|September 30|December 31) ([0-9,]+)',t[md])}
        reported=[table[k] for k in ('March 31','June 30','September 30','December 31')]
        check(sum(old[:3])==interim and annual[6]-interim==q4[6] and q4[5]==annual[5] and cost==q4[7],'年报对照')
        check(annual[8]-sum(data[k][8] for k in ids[:3])==q4[8],'毛利沿革')
        by_year[str(year)]=dict(ordinals=ids,annual=annual[6],interim=interim,archived=old,issuer_quarters=reported,
           annual_less_interim=annual[6]-interim,q4_difference=q4[6]-reported[-1],issuer_sum_less_annual=sum(reported)-annual[6],
           quarter_cost=cost,reported_annual_gp=annual[8],archived_q4_gp=q4[8],flag='VERSION_CONFLICT')
    check([v['q4_difference'] for v in by_year.values()]==[90,3388287],'两种口径')
    obs=[list(r) for r in q("""with expanded as(select security_id,d,phase,unnest(ids) idx from o)
        select idx,security_id,d,phase from expanded where idx in (select unnest("""+str(sorted(data))+""")) order by 1,2,3,4""")]
    for i,v in data.items():
        check(sum(n==i and s==v[1] and phase=='FINITE' for n,s,d,phase in obs)==v[-1],'反向引用')
    flags={x['idx'] for x in cases if x['idx'] in targets}
    check(sum(1 for i,_,_,p in obs if i in flags and p=='FINITE')==30,'原引用')
    return dict(cases=cases,years=by_year,observations=obs,limits=[
      'TLGT期末与索引不符，早期10-Q含资产、收入、成本。毛利只作差额核实。SRGAQ为不同主体，早期金额匹配仍需会计主体沿革。',
      'BTBT仅证未经审计的资产与收入，未证成本为零。VWAV为标的公司的资产，不能据此确认合并后口径或零值。',
      'DGXX两年年报及此前九个月与输入吻合。第四季收入来自差额的结果与管理层季度表不同，毛利受影响，不能使用任一口径覆盖历史或将后续重列倒填。'])
def run():
    guard(OUT,4<<30);OUT.mkdir(parents=True,exist_ok=True)
    h='ee4ae05f415057c0c62126d5977b8488d110e2ed61a27fc9ad677a56aad3d28a'
    check(sha(PROOF)==h,'前置复验')
    d=read(PROOF);pins={str(PROOF):h}
    for p in [BATCH/'输入与季包.parquet',ORIGINAL/'观察与限制.parquet',LOC/'全部线索.parquet']:
        pins[str(p)]=d['source'][str(p)]
        check(sha(p)==pins[str(p)],'原始证据')
    texts=docs(pins)
    with connect() as db:results=verify(db,texts,d['stats']['late'])
    obj=dict(snapshot=V,manual=VERSION,version=RULE,program=sha(SCRIPT),plan=sha(PLAN),policy=POLICY,source=pins,results=results,eligible=False,applied=0)
    print(REPORT,save_new(REPORT,obj),results['years'])
    check(read(REPORT)==obj,'重跑')
if __name__=='__main__':
    with external_output_lock(M/'财报可见时钟.lock'):run()
