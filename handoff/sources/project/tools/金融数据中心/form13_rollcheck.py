"""Independent all-member SEC census and vendor anti-join for a new index release."""
from collections import Counter
import json
from pathlib import Path
import zipfile
from center import M,V,read,check,sha,guard,external_output_lock
from governance import PLAN,WORK,RULE
from form13_rollforward import OUT as SCAN,JOBS,POP,SCRIPT as FIRST,POLICY as BASE
from form13_direct import DAY,raw_path
from sec_snapshot import PACKAGE,RECEIPT,verify
from quote_check import checked_manifest
from evidence import save_new,acquisition
from normalize import connect

SCRIPT=Path(__file__)
OUT=WORK/'完整申报索引复核'/sha(SCRIPT)[:16]/SCAN.name
POLICY=dict(BASE,目标='独立解码全部 JSON，核所有申报及其原始位置，并按实际持仓行数反查管理人。',
   输入='SEC 新索引原件、旧申报表、原持仓人员分母和当年全部供应商分区。',
   判断规则='不使用原程序的字节筛选，所有 JSON 直接解析；按压缩成员与数组位置独立校验。主档 CIK 与机构编号必须唯一。')
SOURCE=SCAN/'增量范围.json'
def binding():
    record=read(SOURCE)
    cfg=read(SCAN/'范围.json')
    check(sha(SOURCE)=='04aa8638cab1b80d6582b81d68f51118be93276b742a9b22a0d4ef0e38ecfc03'
       and record['binding']==sha(SCAN/'范围.json') and cfg['program']==sha(FIRST)
       and cfg['version']==RULE and cfg['snapshot']==V and cfg['plan']==sha(PLAN) and
       cfg['population']==sha(POP) and cfg['original']==sha(JOBS) and
       all(sha(SCAN/k)==h for k,h in record['refs'].items()),'原分母')
    return record,cfg
def run():
    guard(OUT,3<<30)
    rep,cfg=binding()
    check(verify()==cfg['archive'],'索引摘要')
    rows=read(SCAN/'本期.json')
    all_rows=rows+read(SCAN/'其他报告期.json')
    refs={(r['member'],r['ordinal']):r for r in all_rows}
    check(len(refs)==len(all_rows),'重复索引')
    total=0
    expected=rep['counts']
    with zipfile.ZipFile(PACKAGE) as z:
        count=0
        for filename in z.namelist():
            if not filename.endswith('.json'):
                check(filename=='placeholder.txt','其他文件')
                continue
            j=json.loads(z.read(filename))
            count+=1
            if count%200000==0:print('checked',count,flush=True)
            cik=filename[3:13]
            if 'filings' in j:
                check(cik==str(j['cik']).zfill(10),'主体')
                j=j['filings']['recent']
            for i,kind in enumerate(j['form']):
                if kind not in ('13F-NT','13F-NT/A','13F-HR','13F-HR/A'):continue
                total+=1
                if j['reportDate'][i]!=DAY and j['filingDate'][i]<DAY:continue
                r=refs.pop((filename,i))
                check((r['cik'],r['accession'],r['day'],r['stamp'],r['form'],r['filed'],r['bytes'],r['crc'],r['primary'])==
                      (cik,j['accessionNumber'][i],j['reportDate'][i],j['acceptanceDateTime'][i],kind,j['filingDate'][i],
                       j['size'][i],z.getinfo(filename).CRC,j['primaryDocument'][i]),'原始定位')
    check(not refs and total==expected['all_filing_rows'] and count==read(RECEIPT)['entries']-1,'档案覆盖')
    all_hr={r['accession']:r for r in rows if 'HR' in r['form']}
    old={r['accession']:r for r in read(JOBS)['tasks']}
    check(len(all_hr)==expected['hr'] and len(old)==8998 and all(r['day']==DAY for r in rows),'报告日')
    delta=read(SCAN/'异动.json')
    check(not delta['removed'] and set(old)<=set(all_hr),'旧版缺件')
    edits=[];touched=set()
    for a,r in all_hr.items():
        if a not in old:continue
        before=old[a]
        check(r['cik']==before['cik'] and r['bytes']==raw_path(before).stat().st_size,'已有原件大小')
        if any(before[k]!=r[k] for k in ['form','filed','stamp']):
            edits.append([r['cik'],a])
            touched.add(r['cik'])
    extra=sorted([all_hr[a]['cik'],a] for a in all_hr.keys()-old.keys())
    check(sorted(edits)==delta['changed'] and extra==delta['added'],'异动清单')
    touched.update(k for k,_ in extra)
    prior={r['cik'] for r in old.values()}
    managers={r['cik'] for r in all_hr.values()}
    proof=acquisition()['tables']
    with connect() as db:
        db.read_parquet(list(checked_manifest('tickers',proof)),hive_partitioning=False).create_view('master')
        data=[p for p in checked_manifest('holdings',proof) if 'year='+DAY[:4]+'/' in p]
        db.read_parquet(data,hive_partitioning=False).create_view('h')
        holdings=db.execute("""with people as (select ticker id,right(secfilings,10) cik from master where "table"='holdings_investor')
           select cik,id,count(h.date) from people left join h on id=h.investorid and h.date=? group by all""",[DAY]).fetchall()
        vendor={c:dict(id=i,count=n) for c,i,n in holdings}
        check(vendor==read(POP)['people'] and len(vendor)==len(holdings) and len({r[1] for r in holdings})==len(vendor),'主档与原始分母')
        check(sum(x['count'] for x in vendor.values())==db.execute('select count(*) from h where date=?',[DAY]).fetchone()[0],'全表')
    active={c for c,v in vendor.items() if v['count']}
    new=active-prior
    impact={c:vendor.get(c) for c in sorted(touched)}
    summary=dict(rows=total,members=count,original=len(old),current=len(all_hr),notices=len(rows)-len(all_hr),
      additions=len(extra),changed=len(edits),missing_before=len(new),missing_after=len(active-managers),
      vendors_before=sum(vendor[c]['count'] for c in new),vendors_after=sum(vendor[c]['count'] for c in active-managers),
      impacted_managers=len(touched),impacted_positions=sum(v['count'] for v in impact.values() if v),
      new_types=dict(Counter(all_hr[a]['form'] for _,a in extra)),outside=len(managers-active))
    check(summary['vendors_before']==10022 and summary['vendors_after']==expected['unmatched_now'] and
          summary['missing_before']==26 and summary['current']==9037 and len(edits)==1,'边界样本')
    OUT.mkdir(parents=True,exist_ok=True)
    f=OUT/'索引复核.json'
    print(f,save_new(f,dict(program=sha(SCRIPT),snapshot=V,plan=sha(PLAN),version=RULE,policy=POLICY,
           source=sha(SOURCE),counts=summary,touched=impact,eligible=False)),summary)
if __name__=='__main__':
    with external_output_lock(M/'申报索引全档复查.lock'):run()
