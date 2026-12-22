"""Partition every unresolved amount by dated context support, then check reporting-basis exceptions in primary statements."""
from collections import Counter,defaultdict
from decimal import Decimal
import re
from pathlib import Path
from xml.etree import ElementTree as ET
from center import guard,M,V,check,read,sha,external_output_lock
from evidence import save_new
from governance import PLAN,RULE,WORK
from normalize import connect
from filing_gp_periods import SCREEN
from filing_contexts import PROOF,REPORT,SCOPE,FULL,POLICY as BASE
from filing_shift_facts import extract
from merger_filings_review import clean
from filing_directory_check import PROOF as INDEX
SCRIPT=Path(__file__)
OUT=WORK/'期间差异口径与主体定位'/sha(SCRIPT)[:16]
CASES=OUT/'证据.json'
POLICY=dict(BASE,目标='区分同一原件的其他日期、负债范围、清算口径与共报主体之间的冲突。对照原始披露及冻结财报列，逐项映射旧引用。',
 范围='994个字段、449个季包位置分开计数。两方金额仅一方与目标日直接对应的全部位置、LLL1其他发行人和历史试算涉及范围。',
 判断规则='优先采用同一报表的期间、口径、单位及列标题判断。另查美元原值、主体与维度。仅在逐项证据一致时说明差额构成，不把净资产等同于股东权益。不得按母子关系合并标识。',
 业务边界='所有证据仅用于审查。不同申报件或多次试算不增加独立证据。未知、标签不当或财务口径冲突保留，未经复核不得改值。')
def document(k,h):
    f=Path(h['file']['path']);head=h['header']
    check(sha(f)==h['file']['digest'] and len(head['primary'])==1,'正文')
    doc=head['docs'][head['primary'][0]]
    raw=f.read_bytes()
    b=raw.split(b'<DOCUMENT>')[doc['position']].split(b'<TEXT>',1)[1].split(b'</TEXT>',1)[0]
    return raw,doc,' '.join(clean(b).replace('\u200b',' ').replace('‐','-').replace('–','-').split())
def trace(root,tag,cik,day):
    contexts={e.get('id'):e for e in root.findall('{*}context')};units={e.get('id'):e for e in root.findall('{*}unit')}
    result=[]
    for i,e in enumerate(root):
        if not e.tag.endswith('}'+tag) or '/us-gaap/' not in e.tag:continue
        ref=e.get('contextRef');ctx=contexts[ref]
        if ctx.findtext('{*}period/{*}instant')!=day or ctx.findtext('.//{*}identifier')!=cik:continue
        unit=units[e.get('unitRef')]
        check(len(unit)==1 and unit[0].text=='iso4217:USD','货币')
        dim=[[x.get('dimension'),x.text] for x in ctx.iter() if x.tag.endswith('}explicitMember')]
        result.append([i,ref,dim,e.text,e.get('decimals')])
    return result
def verify_lines(raw,h,t,x,f):
    rt=ET.fromstring(extract(raw,h['header'])[1])
    day=x['reportperiod'];cik=x['cik']
    def money(tag,axis=None):
        rows=trace(rt,tag,cik,day)
        values={Decimal(v[3]) for v in rows if v[2]==(axis or [])}
        check(len(values)==1,'不同数值 '+tag)
        parts[tag]=rows
        return next(iter(values))
    parts={}
    if x['ticker']=='MNIQQ':
        pattern=r'Total liabilities not subject to compromise ([\d,]+) [\d,]+ Liabilities subject to compromise ([\d,]+)'
        matches=list(re.finditer(pattern,t))
        check(len(matches)==1,'负债列')
        m=matches[0]
        units=t.rindex('amounts in thousands',0,m.start())
        check({'2020-03-29':'March 29, December 29, 2020 2019','2020-06-28':'June 28, December 29, 2020 2019'}[day] in t[units:m.start()],'单位或列日期')
        a,b=[Decimal(n.replace(',',''))*1000 for n in m.groups()]
        check((a,b)==(money('Liabilities'),money('LiabilitiesSubjectToCompromise')) and
           Decimal(x['amount'])==a and a+b==Decimal(x['original'])==Decimal(f[1]),'分项')
        return dict(basis='COMPROMISE_SPLIT',lines=parts,offsets=[units,m.start(),m.end()],subtotal=str(a),additional=str(b),sum=str(a+b))
    check(x['ticker']=='LUB' and day=='2020-12-16','清算')
    start=t.index('Consolidated Statement of Net Assets in Liquidation (Liquidation Basis) (Unaudited) (In thousands) December 16, 2020')
    end=t.index('The accompanying notes',start)
    table=t[start:end]
    axis=[['srt:StatementScenarioAxis','us-gaap:ScenarioAdjustmentMember']]
    for label,tag in [('Total Assets','Assets'),('Total Liabilities','Liabilities'),('Net assets in liquidation (Note 3)','AssetsNet')]:
        a=Decimal(re.search(re.escape(label)+r' \$ ([\d,]+)',table)[1].replace(',',''))*1000
        check(a==money(tag,axis),'清算列 '+tag)
    equity=money('StockholdersEquity')
    check(equity==Decimal(x['amount']) and "Total Shareholders' Equity as of November 18, 2020 $ 70,763" in t
       and Decimal(f[2])==Decimal(x['original'])==-991000 and equity==70763000,'前期权益与当前值')
    check([Decimal(n) for n in f[:2]]==[money(tag,axis) for tag in ('Assets','Liabilities')],'金额')
    return dict(basis='LIQUIDATION_REVIEW',lines=parts,offsets=[start,end,t.index("Total Shareholders' Equity as of November 18, 2020")],
          prior_equity=str(equity),net_liquidation=str(money('AssetsNet',axis)),vendor_equity=f[2])
def run():
    guard(OUT,4<<30)
    check(sha(PROOF)=='f6bd2c6d0d490ce33a10fd90004c66a1efd9d542e764eed6f297f50c4b0ee271' and
       sha(INDEX)=='69636bb6f4c9d1d4580662d9806ab3808fef3821029cc03e6ff222532a462635'
       and read(PROOF)['source']==sha(REPORT) and read(REPORT)['source']==sha(FULL) and read(FULL)['scope']==sha(SCOPE),'来源')
    q=read(PROOF);d=read(REPORT);c=read(SCOPE);a=read(FULL)
    paths={p:h for p,h in read(SCREEN)['partitions'].items() if '/fundamentals/' in p}
    check(len(paths)==37 and all(sha(Path(f))==h for f,h in paths.items()),'分区')
    rows=defaultdict(list);status={};states=Counter();locations=defaultdict(set);tickers=Counter()
    impact=Counter();use=defaultdict(list)
    for u in c['uses']:use[u[0]].append(u)
    for i,r in q['results'].items():
        x=c['fields'][int(i)];v=d['results'][i];k=x['possible_id']
        if r['vendor_on_day'] and r['package_on_day']:s='BOTH'
        elif r['other_day_package']:s='PACKAGE_OTHER_DATE'
        elif r['package_on_day'] and not r['vendor_on_day']:s='PACKAGE_ONLY'
        elif r['vendor_on_day']:s='VENDOR_ONLY'
        else:s='NEITHER'
        status[i]=s;states[s]+=1;locations[s].add((x['pack'],x['num_line']))
        if v['state']=='OTHER_ENTITY' or s in ('PACKAGE_ONLY','PACKAGE_OTHER_DATE','VENDOR_ONLY'):
            rows[k].append((i,x));tickers[x['ticker']]+=1
    check(sum(states.values())==994 and len(set.union(*locations.values()))==449,'分母')
    with connect() as db:
        db.read_parquet(list(paths),hive_partitioning=False).create_view('f')
        db.execute('create temp table target(ticker varchar, dimension varchar,date varchar,reportperiod varchar)')
        keys=sorted({(x['ticker'],x['dimension'],x['date'],x['reportperiod']) for v in rows.values() for _,x in v})
        db.executemany('insert into target values(?,?,?,?)',keys)
        data=db.execute('select ticker,dimension,date,reportperiod,assets,liabilities,equity from f join target using(ticker,dimension,date,reportperiod)').fetchall()
        original={x[:4]:x[4:] for x in data}
        check(len(data)==len(keys)==len(original),'逐键')
    cases={}
    for k,subset in rows.items():
        h=a['items'][k];raw,doc,text=document(k,h)
        i,x=subset[0]
        for j,u in subset:
            f=original[u['ticker'],u['dimension'],u['date'],u['reportperiod']]
            check(f[['assets','liabilities','equity'].index(u['field'])]==u['original'],'供应商值')
        if x['ticker']=='LLL1':
            m=re.search(r'(?i)wholly.owned subsidiary, L-?3 Communications Corporation',text)
            check(m and set(h['header']['issuers'])=={'0001039101','0001056239'}
              and all(u['cik']=='0001039101' and d['results'][j]['other_issuers']==['0001056239'] and
                d['results'][j]['state']=='OTHER_ENTITY' for j,u in subset),'母子主体')
            evidence=dict(basis='COFILED_SEPARATE_ENTITIES',offsets=[m.start(),m.end()])
        elif status[i]=='PACKAGE_ONLY':
            check(all(status[j]=='PACKAGE_ONLY' for j,u in subset),'同类')
            evidence=verify_lines(raw,h,text,x,original[x['ticker'],x['dimension'],x['date'],x['reportperiod']])
        else:
            check(all(status[j]=='PACKAGE_OTHER_DATE' and q['results'][j]['period_consistent'] for j,u in subset),'跨期')
            evidence=dict(basis='PACKAGE_OTHER_DATE',spans={j:[u['reportperiod'],q['results'][j]['package_dates']] for j,u in subset})
        impact.update(b[-1] for b in use[k] if b[4]=='assets')
        cases[k]=dict(primary=doc['name'],digest=doc['body_sha256'],fields=[j for j,_ in subset],report=evidence,
              exposure_by_submission=[u for u in use[k] if u[4]=='assets'])
    result=dict(program=sha(SCRIPT),policy=POLICY,snapshot=V,version=RULE,plan=sha(PLAN),source=sha(PROOF),index=sha(INDEX),
        raw=sha(SCREEN),status=status,counts=dict(states),locations={s:len(z) for s,z in locations.items()},cases=cases,
        flags=dict(tickers),affected_keys=len(keys),archived_refs=dict(impact),eligible=False,corrected=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(CASES,result),len(cases),tickers,result['locations'],impact,flush=True)
    check(read(CASES)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
