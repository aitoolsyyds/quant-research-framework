"""Independent GP candidate reconciliation with raw SEC members and historical balance sheets."""
from collections import Counter
from pathlib import Path
from datetime import datetime
import json,zipfile
from center import M,V,check,guard,read,sha,external_output_lock
from governance import PLAN,RULE,WORK
from evidence import save_new
from normalize import connect
from incremental_fiscal import RESULT,QUEUE_GP,MERGE,ALIAS,POLICY as BASE,VERSION,PRICE
from sec_snapshot import PACKAGE,verify
from merger_filings_review import REPORT,sources,path,clean
from version_alias_impact import unit_check
SCRIPT=Path(__file__)
OUT=WORK/'V2.2增量复验'/sha(SCRIPT)[:16]
PROOF=OUT/'财报原件复核.json'
POLICY=dict(BASE,目标='按原始招股文件与定期报告核对前身公司期末资产和申报接收。验证合并清单无遗漏。',
  范围='仅新增复验的原报候选及对应38个股票月份。对照表只验证期末资产数，不验证更早的可用时点。',
  判断规则='原始成员按CIK和申报日查。定期报告另核期间及原文。注册文件缺报告期时需查实际报表，后续比较列只能补金额证据。',
  修复方法='原值和候选更正同时保留。无当时交付或会计连续性证据则隔离，不启用候选更正。',
  独立验收='直接回读分年清单、归档原键、SEC原件摘要及比较列。旧编号及公司证据独立于增量程序。')
def reconcile():
    doc=read(RESULT)
    check(sha(RESULT)=='b6fc0c0dff976316c33e3375f39e2fa3f9afbd597e10366644717b6195340e17'
        and sha(QUEUE_GP)==doc['queue'] and all(sha(Path(p))==h for p,h in doc['inputs'].items()),'版本')
    check(sha(REPORT)=='56471738f1127de9aa661b88b4aaa252df2bb5c370128259dfc8886695c615ec','原件')
    files=[str(PRICE/str(y)/'复验.parquet') for y in range(2015,2026)]
    with connect() as db:
        old={('SHARADAR:'+str(i),d):(cut,mask) for i,d,cut,mask in db.execute(
            "select id,d,cutoff_utc,mask from read_parquet(?) where purpose='GP_AT'",[files]).fetchall()}
    independent=set(map(tuple,read(ALIAS)['observed']['HELD_PRE_MERGER']))
    queue=read(QUEUE_GP)['rows']
    check(len(old)==585 and independent.isdisjoint(old) and len(queue)==623 and
        {(i,d) for i,d,*_ in queue}==independent|old.keys(),'旧清单并集')
    for i,d,cut,prior,extra,mask in queue:
        check((cut,prior)==old.get((i,d),(cut,0)) and extra in (0,64,128) and mask==prior|extra
             and ((i,d) in independent)==(extra==64),'键')
    return doc

def statements():
    rows,refs=sources()
    originals={}
    for k in ('0001829126-24-002656','0001829126-24-004489','0001829126-25-000801'):
        f=path(rows[k])
        check(sha(f)==refs[k]['digest'],'申报原件')
        text=' '.join(clean(f.read_bytes().split(b'</DOCUMENT>')[0]).split())
        start=text.index('BLACK HAWK ACQUISITION CORPORATION BALANCE SHEETS')
        line=text[start:text.index('Liabilities',start)]
        check('November 30,' in line and '2023 Assets:' in line and '156,000 Deferred offering costs' in line
           and '107,000' in line and line.strip().endswith('$ 263,000') and 'Total Assets' in line,'前身资产比较列')
        originals[k]=dict(path=str(f),digest=sha(f),filed=rows[k]['filingDate'],column='2023-11-30',assets='263000')
    return originals

def run():
    guard(OUT,4<<30)
    doc=reconcile()
    unit=unit_check()
    check(unit==read(ALIAS)['unit'],'实际和调整列')
    comparative=statements()
    raw,refs=sources()
    review=read(REPORT)
    digest=verify()
    check(digest=='1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0','SEC索引')
    rows={tuple(r['key']):r for r in read(MERGE)['lines']}
    report=[]
    with zipfile.ZipFile(PACKAGE) as z:
        snapshots={c:json.loads(z.read('CIK'+c+'.json'))['filings']['recent'] for c in ('0002000775','0002016221')}
    for pair in doc['mergers']:
        old=rows[tuple(pair['original'])];new=rows[tuple(pair['latest'])]
        ticker,dim,day,period=old['key']
        cik=pair['subject']
        index=snapshots[cik]
        i,=[i for i,d in enumerate(index['filingDate']) if d==day and index['form'][i] in ('10-Q','10-K','S-1','S-1/A')]
        acc=index['accessionNumber'][i]
        form=index['form'][i]
        received=index['acceptanceDateTime'][i]
        check(all(datetime.fromisoformat(received.replace('Z','+00:00'))<datetime.fromisoformat(c) for _,c in pair['months']),'迟报')
        if form.startswith('10-'):
            sec,=pair['sec_candidates']
            check(sec[:2]==[acc,form] and datetime.fromisoformat(sec[2])==datetime.fromisoformat(received.replace('Z','+00:00'))
                  and not sec[5] and not sec[3] and not sec[4] and index['reportDate'][i]==period,'时点')
            head=review['headers'][acc]
            f=path(raw[acc])
            check(sha(f)==refs[acc]['digest'] and cik in head['issuers'] and
                all(head['checks'][k] for k in ('cik','accession','form','timestamp','filed','primary')),'申报头')
            line,=[x for x in review['assets'][acc] if x['period']==period and x['unit']=='USD']
            supported=line['value']
            method='DIRECT_PERIODIC'
        else:
            check(not index['reportDate'][i] and not pair['sec_candidates'],'注册表单')
            if acc==unit['filing']:
                check(ticker=='MACI' and period=='2024-03-31' and dim=='ARQ','原始列')
                supported=unit['actual']['assets']
                method='DIRECT_PROSPECTUS'
            else:
                check(ticker=='BKHA' and period=='2023-11-30' and day in ('2024-02-05','2024-02-26'),'前身')
                supported='263000'
                method='LATER_COMPARATIVE_ONLY'
        before=old['values']['assets'];after=new['values']['assets']
        check(before==supported and (after==supported or method=='DIRECT_PROSPECTUS' and after=='56435000'),'资产差异')
        report.append(dict(old=old['key'],current=new['key'],original=before,current_assets=after,
           supported=supported,evidence=method,form=form,accession=acc,received=received,issuer=cik,
           status='CONFLICT' if after!=supported else 'AMOUNT_MATCH_ONLY',vendor_at=None,eligible=False))
    stats=Counter(x['evidence'] for x in report)
    check(stats=={'DIRECT_PERIODIC':14,'DIRECT_PROSPECTUS':1,'LATER_COMPARATIVE_ONLY':4}
       and sum(x['status']=='CONFLICT' for x in report)==1,'证据分类')
    evidence=dict(program=sha(SCRIPT),manual=VERSION,version=RULE,snapshot=V,plan=sha(PLAN),policy=POLICY,
        source=sha(RESULT),queue=sha(QUEUE_GP),registry=digest,review=sha(REPORT),units=unit,comparison=comparative,
        rows=report,methods=dict(stats),unique_filings=len({x['accession'] for x in report}),eligible=False,applied=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(PROOF,evidence),stats,evidence['unique_filings'])
    check(read(PROOF)==evidence,'回读')
if __name__=='__main__':
    with external_output_lock(M/'增量反查.lock'):run()
