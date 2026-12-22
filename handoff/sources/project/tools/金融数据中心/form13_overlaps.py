"""Reconcile each 13F cover with its attachment, retaining all concurrent flags."""
from collections import Counter
from datetime import datetime
from hashlib import sha256
from pathlib import Path
import re
import sys
from zoneinfo import ZoneInfo

from center import M,V,guard,read,sha,check,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from form13_direct import DAY,OUT as DIRECT,raw_path
from form13_positions import OUT as POS,source,digest,POLICY as BASE

SCRIPT=Path(__file__)
OUT=WORK/'机构持仓并存差异'/sha(SCRIPT)[:16]
POLICY=dict(BASE,
  目标='复核同一份 13F 表头与附件总额及条数，避免主分类遮蔽并存差异。',
  范围='每个已固定的原件回查批次全部申报号和附件明细。未齐的管理人及通知不进入已查分母。',
  业务边界='限冻结的季度。原件内部差异与供应商跨源差异分开，不推定具体责任。',
  输入='逐键批次及范围、申报目标、逐份登记、原始文本与下载凭证。',
  输出='逐申报号保留金额、条数和日期差异的所有组合，以及涉及的附件行数。汇总单项可重叠，异常份数去重。',
  判断规则='按原始整数核字段。纽约接收日严格晚于登记日单列。金额和条数分别比较，不用其中一项覆盖另一项。',
  核验依据='同份 SEC 文本的申报号、接收头、登记日、表头两项合计和附件原始整数，与已存 XML 结果交叉重放。',
  容差='整数、申报号与时点零容差。包括只差一个单位的记录。',
  异常分类='DATE、COUNT、VALUE 分别登记，保留交集。原解析与重读不符时中止本批。',
  修复方法='分辨附件不完整、修订范围、合报、保密、舍入或原文不一致，逐一补充独立依据。',
  修复边界='仅补齐异常标签。禁止改原件、调整金额、猜测倍数或把无差异当成独立来源已证实。',
  关联影响='Q14、Q16、Q19、Q21、Q22，保留原分类供旧版回查。',
  独立验收='直接读原始字节，无需旧 XML 解析器。复核每份两项合计、日期、原分类、附件总行数和管理人集合。',
  失败恢复='仅处理带摘要的已完成分片。按原件回查编号重跑，摘要不一致停止。新批次另存。',
  完成条件='每份只计一次且所有差异可逐件复现。正式使用仍需主体、实际到达、关联和质量资格。',
  持续维护='输入、程序或季度变化后重新绑定。必须保留只有日期、多项并存及无差异的对照。')

def numbers(xml,name):
    tag=br'(?:[\w.-]+:)?'+name
    return [int(v) for v in re.findall(b'<'+tag+br'>\s*(\d+)\s*</'+tag+b'>',xml)]

def replay(job,ref,manifest):
    rec=source(job)
    entry=read(rec)
    check(sha(rec)==ref and entry['job']==job and entry['manifest']==manifest,'evidence binding')
    result=entry['result']
    path=raw_path(job)
    meta=path.with_suffix('.txt.json')
    raw=path.read_bytes()
    check(sha(meta)==result['metadata'] and sha256(raw).hexdigest()==result['raw']==read(meta)['sha256'],'bytes')
    check(raw.count(b'<XML>')==raw.count(b'</XML>')==2,'attachment count')
    header,cover,details=raw.split(b'<XML>')
    def one(pattern):
        token,=re.findall(pattern,header,re.M)
        return token.decode('ascii')
    accepted=one(br'^<ACCEPTANCE-DATETIME>(\d{14})')
    filed=one(br'^FILED AS OF DATE:\s+(\d{8})')
    stamp=datetime.fromisoformat(job['stamp'])
    check(stamp.tzinfo and stamp.astimezone(ZoneInfo('America/New_York')).strftime('%Y%m%d%H%M%S')==accepted
          and filed==job['filed'].replace('-','') and one(br'^ACCESSION NUMBER:\s+([\d-]+)')==job['accession'],'identity or clock')
    cover=cover.split(b'</XML>')[0]
    details=details.split(b'</XML>')[0]
    count,=numbers(cover,b'tableEntryTotal')
    value,=numbers(cover,b'tableValueTotal')
    actual=len(re.findall(br'<(?:[\w.-]+:)?infoTable(?:\s[^>]*)?>',details))
    amounts=numbers(details,b'value')
    total=sum(amounts)
    f=result['facts']
    check((count,value,actual,total,accepted,filed)==tuple(f[k] for k in
          ('stated_rows','stated_value','actual_rows','actual_value','accepted_raw','filed'))
          and actual==len(amounts)>0 and f['usd_factor']==1 and f['period']==DAY.replace('-',''),'original totals')
    flags=[name for name,test in [('DATE',accepted[:8]>filed),('COUNT',actual!=count),('VALUE',total!=value)] if test]
    primary={'DATE':'DATE_REVIEW','COUNT':'COUNT_CONFLICT','VALUE':'VALUE_CONFLICT'}[flags[0]] if flags else 'SUM_MATCH'
    check(result['status']==primary,'primary flag')
    return dict(receipt=ref,primary=primary,flags=flags,lines=actual,lines_delta=actual-count,value_delta=total-value)

def run(key):
    check(re.fullmatch('[0-9a-f]{16}',key),'supply the fixed 16-character cohort ID')
    guard(OUT)
    p=POS/('原件回查-'+key+'.json')
    snapshot=sha(p)
    report=read(p)
    config=POS/'规则与范围.json'
    cfg=read(config)
    manifest=sha(DIRECT/'申报目标.json')
    check(report['binding']==sha(config) and digest(report['parts'])[:16]==key and
          cfg['plan']==sha(PLAN) and cfg['version']==RULE and cfg['snapshot']==V and cfg['manifest']==manifest and
          cfg['quarter']==report['quarter']==DAY and cfg['program']==sha(SCRIPT.with_name('form13_positions.py')),'scope')
    jobs=read(DIRECT/'申报目标.json')['tasks']
    by_id={j['accession']:j for j in jobs if j['owners']==1}
    check(len(jobs)==report['filing_scope'] and len(by_id)==sum(t['owners']==1 for t in jobs),'unique filing')
    rows={}
    managers=set()
    for name,h in report['parts'].items():
        check(re.fullmatch('批-[0-9a-f]{16}',name),'part id')
        path=POS/name/'回读.json'
        part=read(path)
        check(sha(path)==h and part['binding']==report['binding'] and
              not managers.intersection(part['managers']) and not rows.keys() & part['sources'].keys(),'cohort')
        managers.update(part['managers'])
        for acc,ref in part['sources'].items():
            job=by_id[acc]
            check(job['cik'] in part['managers'],'manager mapping')
            rows[acc]=replay(job,ref,manifest)
    check(len(managers)==report['processed'] and len(rows)==report['counts']['filings'] and
          {j['accession'] for j in jobs if j['cik'] in managers}==set(rows) and
          sum(r['lines'] for r in rows.values())==report['counts']['source'],'coverage')
    stats=dict(filings=len(rows),lines=report['counts']['source'],flagged=sum(bool(r['flags']) for r in rows.values()),
               categories=dict(Counter(v for r in rows.values() for v in r['flags'])),
               exclusive=dict(Counter('+'.join(r['flags']) or 'OK' for r in rows.values())),
               primary=dict(Counter(r['primary'] for r in rows.values())))
    check(sha(p)==snapshot and sha(SCRIPT)[:16]==OUT.name and sha(config)==report['binding'],'drift')
    OUT.mkdir(parents=True,exist_ok=True)
    target=OUT/('复核-'+key+'.json')
    tag=save_new(target,dict(snapshot=V,version=RULE,plan=sha(PLAN),program=sha(SCRIPT),rule=POLICY,
          source=str(p),digest=snapshot,quarter=DAY,records=rows,summary=stats,eligible=False))
    print(target,tag,stats)

if __name__=='__main__':
    with external_output_lock(M/'机构持仓并存差异.lock'):
        run(*sys.argv[1:])
