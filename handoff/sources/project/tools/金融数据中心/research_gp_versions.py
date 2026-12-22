"""Replay the six conflicting fourth-quarter bridges against both original filings. No data substitution."""
from decimal import Decimal
from research_gp_exposure import (M,WORK,RULE,V,VERSION,PLAN,Path,guard,check,sha,read,save_new,
    external_output_lock,connect,clean,RAW,SAMPLES,DEST as EXP,REPORT as DIFF,setup,POLICY as BASE)
from research_gp_exposure_check import REPORT as AUDIT
SCRIPT=Path(__file__)
OUT=WORK/'V2.2财报时点核查'/sha(SCRIPT)[:16]
REPORT=OUT/'跨期差额与原件.json'
POLICY=dict(BASE,目标='核对冲突的第四季原行及年报季度表和原三季报，定位跨期口径偏差。',
 范围='六个固定第四季实例及实际引用。保留其他季度和其他主体冲突，不作全体推断。',
 判断规则='年报四季合计等于当年年报，重列前后前三季差额解释第四季差额，另核原文是否明示原因。禁止将其倒填早期。',
 独立验收='用年报按季加总回算期间口径，用两份原件中累计金额与历史行还原差额，依申报号绑定，未完成时钟和身份复核前不放行。')
SOURCES={
 (794652,True):('1708055/000170805521000094/rbbn-20210930.htm','0ca94f37f3104d518aa900f40ebcefeb8c53fd9ad797d8ec56ae1dae33ddc7cf'),
 (2100833,True):('1517228/000095017023061320/comm-20230930.htm','5db856030fd9d274322959ebcec01626a6c0f57f982c520f10e7e70a43b19dc7'),
 (3211929,False):('1708055/000170805521000014/rbbn-20201231.htm','7c47a282abbd4d15c8599531d064429b66f0e2eeb232c4ebd417d250cb8aa341'),
 (2426590,True):('1618921/000114036116071838/form10q.htm','3e560b4003f51b8630a0b9f93b5b0483ff83d324fb6c39ae757a7b90a9dcab0a'),
 (794652,False):('1708055/000170805522000003/rbbn-20211231.htm','bc1c82d34f67319bef36ca77a24d457bf6fc358aa98688b6fd6854e32d75a361'),
 (2100833,False):('1517228/000095017024022519/comm-20231231.htm','8481bb616619f56bd84c9a5f0534da348430b5cd1618f8c2df5c4e4d979f9211'),
 (2426590,False):('1618921/000114036116083198/form10k.htm','afe841fc8a681df3af2f065705baae63bc4e69b943e99938962f9ff426dbd5c7'),
 (3211929,True):('1708055/000170805520000182/rbbn-20200930.htm','f35910aa97b7253413420160df4ad5e3b4c45f908f6f69b4847c298d7d3092f3'),
 (1515311,False):SAMPLES[1515311][:2],
 (1594809,False):SAMPLES[1594809][:2],
 (1515311,True):('1752836/000175283619000061/cvet_20190930x10q.htm','49ddad6bacf3ade436a5df4980ebf0e37b7f5f93b090fcf67259a8215cb9a6bd'),
 (1594809,True):('1618921/000161892119000039/wba-2019531x10q.htm','65cd4bb8356bfb8d765fea3111fc60d8e3316b7284e5ad09dc2b0b992392ee2e')}
CASES={
 3211929:(1000,'Gross profit 123,311 78,877 317,198','Gross profit 493,107','Gross profit (3) $ ','90,524 $ 123,267 $ 134,954 $ 144,362',
 'Reflects the reductions to Cost of revenue arising from the reclassification of amortization of acquired intangible assets','AMORTIZATION_OUT_OF_COST'),
 794652:(1000,'Gross profit 120,328 134,954 359,302','Gross profit 444,660','Gross profit (2) $ ','100,486 $ 118,727 $ 110,654 $ 114,793',
 'Reflects the increases to Cost of revenue arising from the reclassification of amortization of acquired technology','AMORTIZATION_INTO_COST'),
 2100833:(1000000,'Gross profit 546.2 736.3 1,855.1','Gross profit 2,148.3','Gross profit ','630.2 568.8 501.0 448.3',
 'For all periods presented, amounts have been recast to reflect the discontinuation of our Home business.','DISCONTINUED_OPERATION'),
 2426590:(1000000,'Gross Profit 7,497 7,481 22,943','Gross Profit 29,874','Gross Profit ','7,419 7,867 7,433 7,155',
 'To improve comparability, certain classification changes have been made to fiscal 2016','CLASSIFICATION_CHANGE'),
 1515311:(1000000,'Gross profit 197 166 577','Gross profit 749','Gross profit (a) $ ','177 $ 193 $ 191 $ 188',SAMPLES[1515311][4][-1],'SHIPPING_INTO_COST'),
 1594809:(1000000,'Gross profit 7,453 7,780 22,849','Gross profit 30,076','Gross profit ','7,641 7,754 7,453 7,228','','UNRESOLVED_DISPLAY_PRECISION_OR_OTHER')}
def run():
    guard(OUT,4<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    with connect() as db:
        refs=setup(db)
        for f,h in [(DIFF,'511f9abe7e8640d7e9b431a143c8bdbe16e552496f4729a2c50df977d9963d14'),(AUDIT,'0375ee13260602d888c072a16c52c45a683f75d956c805f2d86abe9085563052')]:
            check(sha(f)==h,'上游');refs[str(f)]=h
        for table,f in [('act','逐行作用'),('obsrisk','全观察限制')]:
            p=EXP/(f+'.parquet')
            check(sha(p)==read(DIFF)['files'][p.name],'暴露关系')
            refs[str(p)]=sha(p);db.read_parquet(str(p)).create_view(table)
        data=[];affected=set()
        for idx,(unit,ytd,annual,label,series,note,reason) in CASES.items():
            [(ticker,cik,fy,prior,fr,fc,yr,yc,gp,st,year_end,old_end,received,early)]=db.execute("""
            select distinct s.ticker,p.cik,p.fy_doc,p.ytd_doc,p.fy_rev,p.fy_cost,p.ytd_rev,p.ytd_cost,s.gp,s.statement_gp,
            p.fy_end,p.ytd_end,p.fy_received,p.ytd_received from pairs p join s using(idx)
            where p.idx=? and p.currency='USD' and p.fy_doc=s.adsh and p.cik=s.cik and p.fy_received>p.ytd_received""",[idx]).fetchall()
            documents=[]
            for before,adsh,anchors in [(True,prior,[ytd]),(False,fy,[annual,label+series]+([note] if note else []))]:
                uri,h=SOURCES[idx,before];p=RAW/uri;side=Path(str(p)+'.json');src=read(side)
                check(uri.split('/')[:2]==[str(int(cik)),adsh.replace('-','')] and h==sha(p)==src['sha256']
                     and src['url']=='https://www.sec.gov/Archives/edgar/data/'+uri,'主体、版本和文件')
                refs[str(p)]=h;refs[str(side)]=sha(side)
                t=clean(p.read_bytes().decode('utf8','replace'))
                check(all(a in t for a in anchors),f"原件列示不同 {adsh}")
                documents.append(dict(url=src['url'],sha256=h,accession=adsh,anchors=[[t.index(a),a] for a in anchors],
                   period=str(old_end if before else year_end),received=str(early if before else received)))
            def value(n):
                x=Decimal(n.replace(',',''))*unit
                check(x==int(x),'精度');return int(x)
            first=value(ytd.split()[-1]);full=value(annual.split()[-1]);parts=[value(x) for x in series.replace(' $ ',' ').split()]
            check(len(parts)==4 and first==yr-yc and full==fr-fc==sum(parts) and full-first==gp and parts[3]==st
                  and gp!=st and gp-st==sum(parts[:3])-first,'双向重建失败')
            keys=[list(r) for r in db.execute("""select distinct security_id,d from act join obsrisk using(security_id,d)
             where idx=? and amount_state='BRIDGE_CONFLICT' and gp_difference order by 1,2""",[idx]).fetchall()]
            check(len(keys)==6,'影响范围');affected.update(map(tuple,keys))
            data.append(dict(idx=idx,ticker=ticker,cik=cik,unit=unit,currency='USD',documents=documents,reason=reason,
              original_ytd=first,full_year=full,reported_quarters=parts,implied_q4=full-first,delta=int(gp-st),
              implied_q4_cost=int(fc-yc),keys=keys,eligible=False))
        check(len(affected)==36,'涉及月末')
        doc=dict(program=sha(SCRIPT),manual=VERSION,version=RULE,plan=sha(PLAN),snapshot=V,source=refs,policy=POLICY,
            cases=data,distinct_keys=len(affected),explained=sum(bool(c[-2]) for c in CASES.values()),applied=0,eligible=False)
        if not REPORT.exists():save_new(REPORT,doc)
        check(read(REPORT)==doc,'读回');print(REPORT,sha(REPORT),doc['distinct_keys'],doc['explained'])
if __name__=='__main__':
    with external_output_lock(M/'财报可见时钟.lock'):run()
