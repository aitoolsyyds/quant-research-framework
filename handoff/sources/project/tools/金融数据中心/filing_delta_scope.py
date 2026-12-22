"""Reopen the original 13g comparison against the separately stored filing and market receipts."""
from collections import Counter
from pathlib import Path
from xml.etree import ElementTree as ET
from decimal import Decimal
import re,json,zipfile
from center import M,V,guard,external_output_lock,read,check,sha
from governance import WORK,PLAN,RULE
from evidence import save_new
from field_lookup import Review
from kreisler import filings,verify_quarters,bridges,clean
from offline_delta_cross_check import PROOF as PREVIOUS,POLICY as BASE
from offline_delta_restore import RESULT
from offline_delta_check import PROOF as TEST
from event_tape_check import OUT as MARKET
from insider_xml import RAW
from split_filings import archive
SCRIPT=Path(__file__)
OUT=WORK/'冲突分层与更正补查'/sha(SCRIPT)[:16]
PROOF=OUT/'分层复核.json'
K=WORK/'申报逐项核对/KRSL/9ac63c7870-9cdb47e075-18dd5dd5d2/原件对照及隔离更正.json'
B=WORK/'申报逐项核对/资产负债表/bd8a048067ba167d/候选逐字段核验.json'
YEAR=RAW/'1895249/000155837025010044/cntm-20241231x10k.htm'
PINS={PREVIOUS:'e1ae4422232d29d502188eea88db0a59cf27ec086ba608473f9e77aec8213cae',
    K:'eefb108a8e8000300937e8442bec9dad7e393862efd4e4dae1ce1a1a267caa9f',
    B:'d3712afacaa276b9524112c1bdd36e003adbd78ad2123689125f4449b9eafcc5',
    YEAR:'0c23b40017155d7b0321a74ce012eb9afebfe41fd0f96eb33130eba76de870f2',
    MARKET/'逐日复核.json':'98089cbf3f6f339cbe57b31d7be752f6f42b437a84f248f9e58f0808248865ad',
    TEST:'08c2c601735a2d69a850e49c736c9b74b58ca897583341795ff822a750619450'}
POLICY=dict(BASE,目标='追查 13g 双侧差异。补录独立存放的 KRSL 直接更正，区分推导差额、后报重述与单日代码。',
    输入='旧分区及更正链、KRSL 原件和年度累计、CNTM 10-Q 和后续 10-K、市场事件逐日复核。',
    输出='前像、证据、时间、差额、适用区间和回退约束。已有候选与新发现候选分列。',
    范围='13g 并集全部位置，另查 KRSL 全部累计依赖及 CNTM 同期四个维度，单日代码不混入供应商数值。',
    判断规则='主键、股类和期间不得改变。原始和重述按不同申报绑定。只有直接证据明确的项可作待核候选。滚动差额、舍入和会计分类争议不自动修正。',
    独立验收='重建原始报表单元格，对照隐藏标记与可见表格，断网以完整主键重算变化及回退。',
    完成条件='每一处原有差异有去向。后报不替代当时可知版本。未知时点和使用限制持续保留。')
def versions():
    b=read(B);doc=b['files']['0001410578-24-002096'];quarter=Path(doc['path'])
    check(sha(quarter)==doc['sha256'] and sha(YEAR)==read(YEAR.with_suffix('.htm.json'))['sha256'],'财报原文')
    check(sha(archive)==read(archive.with_suffix('.zip.meta.json'))['sha256'],'SEC 目录')
    with zipfile.ZipFile(archive) as z:sub=json.loads(z.read('CIK0001895249.json'))['filings']['recent']
    acc='0001558370-25-010044';i=sub['accessionNumber'].index(acc)
    check(sub['form'][i]=='10-K' and sub['reportDate'][i]=='2024-12-31' and sub['primaryDocument'][i]==YEAR.name,'重述原件')
    stamp=sub['acceptanceDateTime'][i]
    check(stamp=='2025-08-04T15:05:34.000Z','接收时间')
    values={}
    for label,path in [('quarter',quarter),('annual',YEAR)]:
        tree=ET.parse(path)
        ctx={x.get('id'):x for x in tree.iter() if x.tag.endswith('}context')}
        usd={x.get('id') for x in tree.iter() if x.tag.endswith('}unit') and [m.text for m in x]==['iso4217:USD']}
        for x in tree.iter():
            field={'us-gaap:Liabilities':'liabilities','us-gaap:StockholdersEquity':'equity'}.get(x.get('name'))
            if not field or not x.tag.endswith('}nonFraction'):continue
            c=ctx[x.get('contextRef')]
            if [n.text for n in c.iter() if n.tag.endswith('}instant')]!=['2024-09-30']:continue
            dims=tuple((n.get('dimension'),n.text) for n in c.iter() if n.tag.endswith(('}explicitMember','}typedMember')))
            role={():label,(('srt:RestatementAxis','srt:ScenarioPreviouslyReportedMember'),):'reported',
              (('srt:RestatementAxis','srt:RevisionOfPriorPeriodErrorCorrectionAdjustmentMember'),):'adjustment'}.get(dims)
            if not role:continue
            check(x.get('unitRef') in usd and x.get('decimals')=='-3' and
               [n.text for n in c.iter() if n.tag.endswith('}identifier')]==['0001895249'],'主体与精度')
            raw=''.join(x.itertext()).strip().replace(',','')
            amount=Decimal(x.get('sign','')+raw)*10**int(x.get('scale','0'))
            key=role+'_'+field
            check(amount==int(amount) and values.get(key,{}).get('usd',int(amount))==amount,'冲突')
            values[key]=dict(usd=int(amount),id=x.get('id'),context=x.get('contextRef'),scale=x.get('scale','0'),source=label)
    amounts={k:x['usd'] for k,x in values.items()}
    for field in ['liabilities','equity']:
        check(amounts['reported_'+field]+amounts['adjustment_'+field]==amounts['annual_'+field],'版本金额')
    check(amounts['reported_equity']==doc['display_usd'] and amounts['quarter_equity']==doc['tag_usd']
         and amounts['quarter_liabilities']==amounts['reported_liabilities'],'原报展示冲突')
    return dict(values=values,form=acc,accepted=stamp,original='0001410578-24-002096',quarter=str(quarter),
        quarter_hash=sha(quarter),annual_hash=sha(YEAR),vendor_arrival=None,eligible=False)
def quarters():
    k=read(K);spec=K.parent/'规则与范围.json';papers=filings()
    check(sha(spec)==k['rule'] and read(spec)['sec']==papers and k['published'] is False,'KRSL 回执')
    facts=papers['filings'];direct,anchors=verify_quarters(facts);costs=bridges(facts)
    check(direct==k['direct'] and anchors==k['anchors'] and costs==k['bridges'],'原始列')
    for day,t in facts.items():
        if not day.endswith('09-30'):continue
        y=int(day[:4]);text=clean(Path(t['path']).read_bytes().decode('utf8','replace'))
        m,=re.finditer(r'CONSOLIDATED STATEMENTS OF OPERATIONS \(Unaudited\) Three Months Ended September 30,? '+str(y)+' '+str(y-1)+
            r' Revenues \$ [\d,]+ \$ [\d,]+ Cost of goods sold ([\d,]+) ([\d,]+)',text)
        v,w=(int(n.replace(',','')) for n in m.groups())
        costs[day]=dict(cost=v,comparative=w,position=m.start(),anchor=m.group())
    rows=[];status=Counter()
    for dep in k['dependencies']:
        z=dep['row'];d=z['reportperiod'];yr=int(d[:4]);keys=[d];n=costs[d]['cost']
        if z['dimension'].endswith('Q'):
            check(d.endswith('-06-30'),'财年')
            keys.append(str(yr)+'-03-31');n-=costs[keys[1]]['cost']
        elif not d.endswith('06-30'):
            last=str(yr-int(d.endswith('03-31')))+'-06-30'
            n+=costs[last]['cost']-costs[d]['comparative'];keys.append(last)
        if 'sec_bridge' in dep:check(dep['sec_bridge']==n,'累计前件')
        else:check(d.endswith('-09-30') and dep['status']=='P','范围')
        check(all(facts[a]['filingDate']<=z['date'] for a in keys) if z['dimension'].startswith('AR') else True,'晚披露')
        diff=int(z['cor'])-n;status['different' if diff else 'equal']+=1
        rows.append(dict(key=[z[c] for c in ('ticker','dimension','date','reportperiod')]+['cor'],vendor=z['cor'],
            amount=n,difference=diff,sources=keys,prior=dep['status'],enabled=False,eligible=False))
    check(len(rows)==24 and len(costs)==12,'全部窗口')
    return dict(papers=facts,claims=direct,series=costs,windows=rows,counts=dict(status))
def run():
    guard(OUT,4<<30)
    check(all(sha(p)==h for p,h in PINS.items()) and read(TEST)['source']==sha(RESULT),'输入哈希')
    old=read(PREVIOUS);ref=Review();check(ref.digest==old['receipt'],'字段版本')
    kr=quarters();ct=versions();b=read(B);values=ct['values'];changes=[];linked={}
    for z in read(K)['changes']:
        check(not z['enabled'] and z['available_at'] is None and z['field'] in kr['claims'][z['key'][-1]],'候选')
        key=z['key'];day=key[-1];q=kr['papers'][day]
        check(int(z['new'])==kr['claims'][day][z['field']],'直接值')
        changes.append(dict(table='fundamentals',key=key,field=z['field'],old=z['old'],new=z['new'],unit='USD',
            basis='PRIOR_KRSL',filing=q['accessionNumber'],accepted=q['acceptanceDateTime'],evidence=z['sources'],
            vendor_arrival=None,eligible=False,applied=False))
    for z in b['fields']:
        key=z['key'];col=z['field']
        if key[0]!='CNTM' or key[1] not in ('MRQ','MRT') or col not in ('equity','liabilities'):continue
        check(z['recheck']=='RESTATEMENT_PENDING' and z['candidate']==values['reported_'+col]['usd']
              and z['different_later_tag'] and ct['form'] in z['other_later_values'],'重述时点')
        changes.append(dict(table='fundamentals',key=key,field=col,old=z['old'],new=str(values['annual_'+col]['usd']),
            unit='USD',basis='LATER_RESTATEMENT',filing=ct['form'],accepted=ct['accepted'],evidence=[ct['original'],ct['form']],
            vendor_arrival=None,eligible=False,applied=False))
    check(len(changes)==11,'增量')
    fields=[*read(RESULT)['fields'],*changes];new={(z['table'],*z['key'],z['field']):z for z in fields}
    check(len(new)==105,'重复候选')
    for z in changes:
        pk=dict(zip(ref.inv['fundamentals']['pk'],z['key'],strict=True))
        row=ref.resolve('fundamentals',pk,[z['field']])
        check(row['fields'][z['field']]['raw']==z['old'] and not row['eligible'],'旧值')
        linked[z['key'][0]+'-'+str(row['ordinal'])+'-'+z['field']+'-'+pk['date']]=row['source']
    conflict={tuple(x['key']) for x in old['details'] if 'E' in x['labels']}
    target={tuple(x['key']):x for x in kr['windows'] if x['difference']}
    groups=Counter();review=[]
    for key in sorted(conflict|new.keys()):
        if key in conflict and key in new:state='BOTH'
        elif key in new:state='PROPOSAL_ONLY'
        elif key[1]=='KRSL' and key[1:] in target:state='DEPENDENCY_ONLY'
        elif key[1]=='CNTM' and key[-1]=='equity' and key[2] in ('ARQ','ART'):state='ORIGINAL_DISPLAY_CONFLICT'
        elif key[0]=='insiders':state='INSIDER_REVIEW'
        else:raise ValueError('未分类 '+str(key))
        groups[state]+=1;review.append(dict(key=list(key),state=state,basis=new[key]['basis'] if key in new else None,eligible=False))
    check(groups==Counter(BOTH=73,PROPOSAL_ONLY=32,DEPENDENCY_ONLY=15,ORIGINAL_DISPLAY_CONFLICT=2,INSIDER_REVIEW=4),'分母')
    extra=[x for x in kr['windows'] if x['difference'] and ('fundamentals',*x['key']) not in conflict]
    t=read(MARKET/'逐日复核.json')
    check(all(sha(MARKET/n)==h for n,h in t['refs'].items()),'单日证据')
    days=read(MARKET/'仅限当日代码.json')
    check(len(days)==4 and all(not x['eligible'] and x['scope']=='ONE_OBSERVATION_ONLY' for x in days.values()),'单日影响')
    result=dict(plan=sha(PLAN),version=RULE,snapshot=V,policy=POLICY,program=sha(SCRIPT),inputs={str(p):h for p,h in PINS.items()},
       original=sha(RESULT),fields=fields,scope=review,states=dict(groups),new_evidence=linked,extra_windows=extra,krsl=kr,cntm=ct,days=days,
       applied=0,eligible=False)
    OUT.mkdir(exist_ok=True,parents=True);print(save_new(PROOF,result),groups,kr['counts'],len(extra),flush=True)
    check(read(PROOF)==result,'读回')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
