"""Reopen quarterly originals for alternate filings, preserving all concept and currency choices."""
from collections import Counter,defaultdict
import csv
from decimal import Decimal
from io import TextIOWrapper
from pathlib import Path
import zipfile

from center import M,V,guard,read,check,sha,external_output_lock
from governance import PLAN,RULE,WORK
from evidence import save_new
from normalize import connect
from fiscal_numeric import OUT as N
from fiscal_numeric_audit import OUT as NA
from fiscal_amounts import OUT as A
from fiscal_amount_check import classify,controls
from security_sources import RAW
from daily_previous_headers import OUT as H,config,POLICY as PRIOR
from daily_late import OUT as LATE

SCRIPT=Path(__file__)
OUT=WORK/'原登记日财报金额'/sha(SCRIPT)[:16]
POLICY=dict(PRIOR,目标='核对异号申报、替代前后的资产、负债、权益数值以及主表、币种与日期。',
 范围='登记日和历史季包异号合集，连同相应较迟申报。覆盖全部已归档季包，未匹配和无原件不移除。',
 输入='申报定位、两组候选号、SEC SUB 及 NUM 原件、已独立回查分区、D005 ART 原始分区与旧诊断。',
 判断规则='先核对主体、表单、期末与登记版本。再按标准分类、会计口径、总表、瞬时和同币种分别逐项核数。多单位各自保留。',
 输出='按申报号、季度、原始位置、标签及币种输出净差异。无可用证据的单独标识，并区分是否存在更早数字。',
 核验依据='原 ZIP 的列及全部行，先前独立核验回执、同一 ART 快照和登记日索引。单位用原档和现有主档仅供比较。',
 独立验收='以目标号在全部 SUB 查找，用 CSV 从原季包重新读取原行，再和独立定位表逐字段比对。候选和当前版本都检查。',
 容差='按十进制原值精确比较。主档币种不自动等同历史币种，后补登记日不代表财报当时已公开。',
 完成条件='全体早晚候选有明确证据或缺口。单项余额不能证明七项诊断均正确，多份报告主体连续性另验。')
CONCEPTS={'us-gaap':{'Assets':'assets','Liabilities':'liabilities','StockholdersEquity':'equity'},
          'ifrs':{'Assets':'assets','Liabilities':'liabilities','EquityAttributableToOwnersOfParent':'equity'}}
KEYS=['assets','liabilities','equity']

def relevant(row):
    typ=row['version'].split('/')[0]
    return CONCEPTS.get(typ,{}).get(row['tag']) if not(row['segments'] or row['coreg']) and row['qtrs']=='0' else None

def locate(d,targets):
    cfg=read(N/'范围.json')
    sub=read(N/'金额原件.json')
    audit=read(NA/'独立复核.json')
    check(sub['binding']==sha(N/'范围.json') and sha(N/'金额原件.json')==audit['source'] and
          cfg['plan']==sha(PLAN) and sub['counts']==audit['counts'],'source audit')
    result={}
    for k,h in sub['parts'].items():
        folder=N/k[:-4]
        part=folder/'回读.json'
        check(h==sha(part) and sha(NA/(k[:-4]+'.json'))==audit['parts'][k],'quarter manifest')
        original=read(NA/(k[:-4]+'.json'))
        check(original['diff']==0 and original['part']==h and sha(folder/'filers.parquet')==read(part)['files']['filers.parquet'],'sub')
        hits=d.execute('select adsh,sub_line from read_parquet(?) where adsh in ? order by 1',
                       [str(folder/'filers.parquet'),targets]).fetchall()
        if not hits:
            continue
        zfile=RAW/'fsds'/k
        record=cfg['sources'][k]
        check(original['archive']==k==read(part)['package'] and
              sha(zfile)==record['sha256']==read(part)['source'] and
              sha(folder/'hits.parquet')==read(part)['files']['hits.parquet'],'archive')
        selected=dict(hits)
        saved={}
        with zipfile.ZipFile(zfile) as z:
            for section in ['sub','num']:
                member=section+'.txt'
                check(z.namelist().count(member)==1,'zip directory')
                with z.open(member) as raw,TextIOWrapper(raw,encoding='utf-8-sig',newline='') as text:
                    reader=csv.reader(text,dialect='excel-tab',strict=True)
                    cols=next(reader)
                    meta=record['members'][member]
                    check(cols==meta['fields'] and cols[0]=='adsh','source fields')
                    n=1
                    for n,row in enumerate(reader,2):
                        check(len(row)==len(cols),'source width')
                        if row[0] not in selected:
                            continue
                        values=dict(zip(cols,row))
                        if section=='sub':
                            check(n==selected[row[0]] and row[0] not in result,'position')
                            result[row[0]]=dict(zip=k,line=n,issuer=values['cik'],form=values['form'],period=values['period'],
                                filed=values['filed'],accepted=values['accepted'],others=values['aciks'],fields=[])
                        else:
                            name=relevant(values)
                            filing=result[row[0]]
                            if name and values['ddate']==filing['period']:
                                filing['fields'].append(dict(field=name,line=n,**values))
                                saved[n]=row
                    check(n-1==meta['rows'],'quarter count')
        check(set(selected)<=set(result),'quarter record')
        restored=d.execute("""select * from read_parquet(?) where adsh in ? and num_line in ?""",
              [str(folder/'hits.parquet'),list(selected),list(saved)]).fetchall()
        check({r[-1]:list(r[:-1]) for r in restored}==saved and len(restored)==len(saved),'fact rows')
    return result

def vendor(d,jobs):
    summary=read(A/'逐键汇总.json')
    check(summary['binding']==sha(A/'范围.json') and read(A/'范围.json')['plan']==sha(PLAN),'ART evidence')
    groups=defaultdict(dict)
    for y in sorted({j['day'][:4] for j in jobs}):
        f=A/y/'回读.json'
        src=A/y/'金额.parquet'
        check(sha(f)==summary['parts'][y] and read(f)['values']==sha(src),'balances')
        for ticker,cik,day,period,acc,field,amount,currency,prior in d.execute("""select ticker,cik,date,reportperiod,
            possible_id,field,original,currency,result from read_parquet(?) where dimension='ART' and possible_id in ?
            order by 1,3,6""",[str(src),[j['original'] for j in jobs]]).fetchall():
            values=groups[ticker,cik,day,period,acc]
            check(field not in values,'nonunique amount')
            values[field]=dict(value=amount,currency=currency,prior=prior)
    return groups

def compare(j,filing,ref):
    if not filing:
        return dict(state='NO_SEASONAL_ACCESSION')
    same=filing['form']==j['form'] and filing['period']==j['end'].replace('-','') and int(filing['issuer'])==int(j['cik'])
    if not same:
        return dict(state='IDENTITY_OR_PERIOD')
    out={}
    for k,v in ref.items():
        facts=[item for item in filing['fields'] if item['field']==k]
        options=[entry for entry in facts if entry['uom']==v['currency']]
        if len(options)!=1:
            out[k]='MULTIPLE' if options else 'OTHER_UNIT' if facts else 'MISSING'
        else:
            src=options[0]
            status=classify(v['value'],src['value'],v['currency'],src['uom'])
            if status in ('SAME_NUMBER','DIFFERENT_NUMBER'):
                check((Decimal(v['value'])-Decimal(src['value'])==0)==(status=='SAME_NUMBER'),'monetary equality')
            out[k]=status
    return dict(state='EARLIER_OR_SAME_DAY' if filing['filed']<=j['day'].replace('-','') else 'LATER_DATE',fields=out)

def run():
    guard(OUT,3<<30)
    OUT.mkdir(exist_ok=True,parents=True)
    controls()
    cfg=config()
    check(read(H/'范围.json')==cfg,'early set')
    jobs=cfg['jobs']
    master={j['acc']:j for j in read(LATE/'范围.json')['jobs']}
    targets=sorted(set(j[k] for j in jobs for k in ['original','acc']))
    refs=[H/'范围.json',LATE/'范围.json',N/'金额原件.json',NA/'独立复核.json',A/'逐键汇总.json']
    setup=dict(policy=POLICY,program=sha(SCRIPT),binding={str(f):sha(f) for f in refs},concepts=CONCEPTS,
        snapshot=V,version=RULE,plan=sha(PLAN),targets=targets)
    rule=save_new(OUT/'范围.json',setup)
    with connect() as d:
        evidence=locate(d,targets)
        inputs=vendor(d,jobs)
    rows=[]
    metrics=Counter()
    for j in jobs:
        r=master[j['original']]
        ref=inputs[r['ticker'],j['cik'],j['day'],j['end'],j['original']]
        check(set(ref)==set(KEYS),'ART input')
        a=compare(j,evidence.get(j['acc']),ref)
        b=compare(j,evidence.get(j['original']),ref)
        same=a['state']=='EARLIER_OR_SAME_DAY' and set(a['fields'].values())=={'SAME_NUMBER'}
        rows.append(dict(task=j,values=ref,previous=a,current=b,same_three=same,eligible=False))
        metrics.update(total=1,previous_found=int(j['acc'] in evidence),late_found=int(j['original'] in evidence),
            all_equal=int(same),early_rows=j['rows'] if same else 0,research_rows=j['study'] if same else 0)
    check(sha(SCRIPT)==setup['program'] and len(rows)==len(jobs),'coverage')
    print(save_new(OUT/'金额版本.json',dict(rule=rule,sources=evidence,rows=rows,counts=dict(metrics),eligible=False)),dict(metrics))

if __name__=='__main__':
    with external_output_lock(M/'异号财报金额核对.lock'):
        run()
