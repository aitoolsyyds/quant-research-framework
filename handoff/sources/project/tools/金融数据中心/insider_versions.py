"""Quarantine amendment exposure without treating a vendor label as an SEC document type."""
from collections import Counter
import csv
from decimal import Decimal
from pathlib import Path
import re
import sys
import tempfile
import xml.etree.ElementTree as ET

from center import M, V, guard, check, sha, read, external_output_lock
from evidence import save_new, commit
from governance import FIELDS, PLAN, QUEUE, RULE, WORK
from insider_index import INDEX
from insider_match import BASE, PK
from insider_receipt import SCRIPT as PRIOR_SCRIPT, verify
from insider_xml import RAW, cases, relative
from normalize import connect
from filing_history import fetch

SCRIPT=Path(__file__)
OUT=WORK/'内部人更正版本'/sha(SCRIPT)[:16]
ORIGINALS={'0001127602-12-009377':'0001127602-12-009231','0001127602-13-005082':'0001127602-13-005064'}
RULES={
 '目标':'检查把 RESTATED 直接等同 SEC /A 是否配错原报、修订与披露顺序，保留原值并隔离。',
 '范围':'D009 全部行、SEC 三种修订及原报指向日，另核 FAF 与 VPHM 同日两版本。',
 '业务边界':'不假设 RESTATED 属于哪一版本。使用范围仅为确认受影响键，其他记录仍需逐笔复核。',
 '输入':'既有 Q03、Q14、Q22 索引，D009、D002、SEC 申报、报告人、原始及修订文本。',
 '输出':'逐主键版本风险、原报日及修订日命中、双版本原件、更正线索与实际受影响分区。',
 '判断规则':'按发行人、报告人标准姓名、基础表单、申报日及修订所指原报日核对。任一日或供应商同组有修订线索即隔离。对照同日两份原文，不将旗标换算为表单。',
 '核验依据':'SEC 原件的申报号、接收头、表单、修订所指日期、持有人、证券、股数与交易日，供应商同一交易的两行。',
 '容差':'已知案例每组两版的主键、日期、证券与股数精确核对。不同时间、同名或多版本不得归并。',
 '异常分类':'匹配顺序相反为 E 线索，存在修订但指向不清记 D。无版本信号不能当作 A。',
 '修复方法':'独立保留原报与修改件，逐字段重建生效及实际可用时间，先核更正原因、前后依赖再复审。',
 '修复边界':'不得把修订值前移为原始历史，不改原件及历史回执，不硬性倒置全部标签。',
 '关联影响':'Q21，Q03、Q14、Q17、Q22 旧候选映射、内部人时间与价格对照、披露先后及下游。禁止直接使用。',
 '独立验收':'从申报头和原始 XML 单独复核两版，按全主键反查配对、年度统计和例外，识别原配对失效分母。',
 '失败恢复':'版本证据独立保留，按年度复用同一绑定并核对摘要。缺件、异议和多候选不补值。',
 '完成条件':'全分区风险扫描与两组回归通过仅为影响复核，完整历史主体、版本和供应商到达仍待核。',
 '持续维护':'重建任一源件后按原报日和修订日回查两个历史分区。'}

def pair_proofs(db,rows,online):
    output=[]
    for r in rows:
        if not r['sec'] or r['sec']['acc'] not in ORIGINALS:
            continue
        after=r['sec']['acc']
        before=ORIGINALS[after]
        history=[]
        for acc,form in ((before,'4'),(after,'4/A')):
            rel=f"{int(r['issuer'])}/{acc.replace('-','')}/{acc}.txt"
            if online:
                fetch(rel)
            file=RAW/rel
            meta=read(file.with_suffix('.txt.json'))
            check(sha(file)==meta['sha256'] and meta['url']=='https://www.sec.gov/Archives/edgar/data/'+rel,'pair raw')
            body=file.read_bytes()
            check(re.search(rb'ACCESSION NUMBER:\s+([\d-]+)',body)[1].decode()==acc and
                  re.search(rb'FILED AS OF DATE:\s+(\d{8})',body)[1].decode()==r['date'].replace('-',''),'pair header')
            time=re.search(rb'<ACCEPTANCE-DATETIME>(\d{14})',body)[1].decode()
            doc=ET.fromstring(re.search(rb'<ownershipDocument\b.*?</ownershipDocument>',body,re.S).group())
            check(doc.findtext('documentType')==form and doc.findtext('issuer/issuerCik').zfill(10)==r['issuer']
                  and doc.findtext('issuer/issuerTradingSymbol')==r['ticker'] and
                  [n.text.zfill(10) for n in doc.findall('reportingOwner/reportingOwnerId/rptOwnerCik')]==[r['sec']['reporter'].zfill(10)],
                  'entity and form')
            check(doc.findtext('dateOfOriginalSubmission')==(None if form=='4' else r['date']),'original filing date')
            branch='nonDerivative' if r['securityadcode'][0]=='N' else 'derivative'
            tx,=doc.findall(branch+'Table/'+branch+'Transaction')
            check(tx.findtext('securityTitle/value')==r['sec']['sec_title'] and
                  Decimal(tx.findtext('transactionAmounts/transactionShares/value'))==abs(Decimal(r['transactionshares']))
                  and tx.findtext('transactionCoding/transactionCode')==r['transactioncode'] and
                  tx.findtext('transactionAmounts/transactionAcquiredDisposedCode/value')==r['securityadcode'][1] and
                  Decimal(tx.findtext('postTransactionAmounts/sharesOwnedFollowingTransaction/value'))==Decimal(r['sharesownedfollowingtransaction']),
                  'transaction changed')
            trade=tx.findtext('transactionDate/value')
            check(trade==doc.findtext('periodOfReport'),'date field')
            history.append(dict(form=form,accession=acc,source=rel,digest=meta['sha256'],accepted_raw=time,date=trade))
        vendor=db.execute("""select formtype,rownum,transactiondate from original where
            ticker=? and date=? and ownername=? and securityadcode=? and transactioncode=? and transactionshares=?
            and sharesownedfollowingtransaction=? and securitytitle=? order by formtype""",
            [r[k] for k in ['ticker','date','ownername','securityadcode','transactioncode','transactionshares',
                            'sharesownedfollowingtransaction','securitytitle']]).fetchall()
        check(history[0]['accepted_raw']<history[1]['accepted_raw'] and history[0]['date']>r['date']>=history[1]['date']
              and len(vendor)==2 and vendor[0][0]=='4' and vendor[1][0]=='RESTATED - 4'
              and vendor[0][2]==history[1]['date'] and vendor[1][2]==history[0]['date'],'revision counterexample')
        output.append(dict(key=[r[k] for k in PK.split(',')],documents=history,vendor=[list(x) for x in vendor],
                           status='PREVIOUS_LINK_INVALID',effective_utc=None,published=False))
    check(len(output)==3 and {v['documents'][1]['accession'] for v in output}==set(ORIGINALS),'version regression')
    return output

def scan(db,yr,source,root):
    db.read_parquet(str(BASE/yr/'links.parquet')).create_view('source_links',replace=True)
    with tempfile.TemporaryDirectory(dir=root) as tmp:
        target=Path(tmp)/'version.parquet'
        db.execute(r"""copy (with grouped as (
          select ticker,date,formtype,ownername,rownum,issuer,right(formtype,1) base_form,
           regexp_replace(upper(ownername),'[\p{P}\s]+','','g') person,
           starts_with(formtype,'RESTATED - ') restated,sec is not null prior_candidate,
           date_check='DIFFERENT' date_difference,
           bool_or(starts_with(formtype,'RESTATED - ')) over (
             partition by ticker,date,ownername,right(formtype,1)) peer_flag from source_links)
          select ticker,date,formtype,ownername,rownum,prior_candidate,date_difference,
            if(restated,1,0)+if(peer_flag,2,0)+if(a.on_filing,4,0)+if(a.on_original,8,0) as flags
          from grouped left join amendments a using(issuer,base_form,person,date))
          to ? (format parquet,compression zstd)""",[str(target)])
        db.read_parquet(str(target)).create_view('checked',replace=True)
        total=db.sql('select count(*) from source_links').fetchall()[0][0]
        check(db.sql(f'select count(*),count(distinct ({PK})) from checked').fetchall()==[(total,total)] and
              db.sql(f'select count(*) from checked join source_links using({PK})').fetchall()==[(total,)],'coverage')
        groups=[list(r) for r in db.sql("""select flags,count(*),count(*) filter(prior_candidate),
          count(*) filter(date_difference) from checked group by flags order by flags""").fetchall()]
        destination=root/(yr+'.parquet')
        check(not destination.exists(),'orphan output')
        target.rename(destination)
        return dict(groups=groups,source=source,sha256=sha(destination),rows=total)

def run(online,register):
    receipt=verify()
    prior=read(receipt)
    guard(OUT,3<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    check(sha(FIELDS)==read(PLAN)['artifacts'][FIELDS.name],'dictionary')
    definition,=[x['source']['description'] for x in read(FIELDS) if x['table']=='insiders' and x['field']=='formtype']
    scope=read(BASE/'规则与范围.json')
    binding=dict(program=sha(SCRIPT),plan=sha(PLAN),snapshot=V,version=RULE,prior=str(receipt),
                 prior_sha=sha(receipt),definition=definition,rule=RULES,
                 flags={'1':'RESTATED','2':'VENDOR_GROUP','4':'SEC_AMENDMENT_DAY','8':'SEC_ORIGINAL_DAY'})
    policy=save_new(OUT/'规则与范围.json',binding)
    rows,keys=cases(BASE)
    yearly={}
    totals=Counter()
    with connect() as db:
        db.read_parquet(list(scope['files']['insiders']),hive_partitioning=False).create_view('original')
        if online:
            with external_output_lock(M/'申报.lock'):
                pairs=pair_proofs(db,rows,True)
        else:
            pairs=pair_proofs(db,rows,False)
        for t in ('SUBMISSION','REPORTINGOWNER'):
            db.read_parquet([str(INDEX/q/(t+'.parquet')) for q in scope['quarters']],filename=True).create_view(t)
        db.execute(r"""create temp table amended as select issuercik issuer,left(document_type,1) base_form,
             regexp_replace(upper(rptownername),'[\p{P}\s]+','','g') person,
             strftime(strptime(filing_date,'%d-%b-%Y'),'%Y-%m-%d') filed,
             strftime(strptime(date_of_orig_sub,'%d-%b-%Y'),'%Y-%m-%d') original_day,
             s.accession_number acc from submission s join reportingowner o using(accession_number)
             where right(document_type,2)='/A' and
             regexp_extract(s.filename,'/([0-9]{4}q[1-4])/[^/]+$',1)=regexp_extract(o.filename,'/([0-9]{4}q[1-4])/[^/]+$',1)""")
        db.execute("""create temp table amendments as select issuer,base_form,person,day as date,
          bool_or(on_filing) on_filing, bool_or(not on_filing) on_original from
          (select issuer,base_form,person,filed as day,true on_filing from amended union all
           select issuer,base_form,person,original_day as day,false on_filing from amended) u
          where issuer not in ('','0000000000') and person<>'' group by 1,2,3,4""")
        count=db.sql('select count(distinct acc) from amended').fetchall()[0][0]
        for yr,source in sorted(read(BASE/'分年清单.json')['years'].items()):
            path=OUT/(yr+'.json')
            if not path.exists():
                guard(path,2<<30)
                item=scan(db,yr,source,OUT)
                save_new(path,dict(policy=policy,**item))
            item=read(path)
            check(item['policy']==policy and item['source']==source and item['sha256']==sha(OUT/(yr+'.parquet')),'version partition')
            yearly[yr]=sha(path)
            for flags,n,c,d in item['groups']:
                totals['rows']+=n
                totals['restated']+=n if flags&1 else 0
                totals['flagged']+=n if flags else 0
                totals['prior_candidates']+=c
                totals['prior_candidates_held']+=c if flags else 0
                totals['date_differences_held']+=d if flags else 0
        db.read_parquet([str(OUT/(yr+'.parquet')) for yr in yearly]).create_view('flags')
        for p in pairs:
            ticker,date,_,owner,_=p['key']
            for form,rownum,_ in p['vendor']:
                flags,=db.execute('select flags from flags where ticker=? and date=? and formtype=? and ownername=? and rownum=?',
                                  [ticker,date,form,owner,rownum]).fetchall()
                check(flags[0]&14==14,'same-day regression')
        db.execute('create temp table anomalies(ticker varchar,date varchar,formtype varchar,ownername varchar,rownum varchar)')
        db.executemany('insert into anomalies values(?,?,?,?,?)',[[r[k] for k in PK.split(',')] for r in rows])
        exceptions=db.sql(f"""select flags,count(*),count(*) filter(prior_candidate) from flags join anomalies
                         using({PK}) group by 1 order by 1""").fetchall()
        check(sum(x[1] for x in exceptions)==len(rows),'exception count')
    check(totals['rows']==prior['totals']['rows'] and totals['prior_candidates']==prior['totals']['mapped']
          and sha(SCRIPT)==binding['program'],'total count')
    with QUEUE.open(encoding='utf-8-sig') as f:
        jobs=[j for j in csv.DictReader(f) if j['dataset']=='insiders' and j['parent']=='Q21']
    check(len(jobs)==len(yearly) and {j['input']:j['expected_sha256'] for j in jobs}==scope['files']['insiders'],'impact tasks')
    result=dict(policy=policy,version=RULE,plan=sha(PLAN),snapshot=V,states={j['id']:'PARTIAL' for j in jobs},
                prior=str(receipt),prior_sha=sha(receipt),pairs=pairs,annual=yearly,amendments=count,counts=dict(totals),
                exception_flags=[list(t) for t in exceptions],published=False,corrected=0,
                notice='先查本回执。旧候选、原件定位数保留作程序诊断。命中任一版本风险的配对停止使用，未命中者仍无正式资格。')
    path=OUT/'版本影响.json'
    if register:
        save_new(path,result)
        commit({j['id']:('PARTIAL',path) for j in jobs})
    check(read(path)==result,'version report')
    print(path,sha(path),result['counts'],result['exception_flags'],count)

if __name__=='__main__':
    check(set(sys.argv[1:])<=set(['--fetch','--register']),'options')
    with external_output_lock(M/'内部人修订复查.lock'):
        run('--fetch' in sys.argv,'--register' in sys.argv)
