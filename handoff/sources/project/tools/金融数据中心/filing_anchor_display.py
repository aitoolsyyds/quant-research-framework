"""Re-read the actual asset column backing every selected old denominator from the period exception set."""
from pathlib import Path
from collections import Counter
from datetime import date
from decimal import Decimal
import re
from center import M,V,sha,check,guard,read,external_output_lock
from governance import PLAN,RULE,WORK
from evidence import save_new
from filing_case_proof import visible
from filing_actual_check import PROOF,RESULT,POLICY as BASE
from filing_contexts import FULL,SCOPE
SCRIPT=Path(__file__)
OUT=WORK/'已引用资产列示复查'/sha(SCRIPT)[:16]
REPORT=OUT/'逐份原报.json'
POLICY=dict(BASE,目标='核对所有实际选为旧试算分母的期间异常资产。逐份读正文，不根据金额选择报表或列。',
 范围='33个资产字段、68个旧试算月末引用，按冻结原件编号和可见文本定位资产负债表标题、期末列与金额。',
 判断规则='从原报表头辨认以千或百万为单位的第一列。金额保持十进制。分列的年份按标题的先后顺序核对。无明示计量倍数、日期冲突和会计版本单列。只有月度标题时另查同期目录及报告的财政日历，但不得称为同日标签匹配。',
 业务边界='直接列示、历史日期、XML标签、供应商字段和日历说明是不同证据。不能用实际引用证明可用时点或版本合格。',
 独立验收='固定表头和总项位置，先读日期、货币和首列再与原值对比。另读原始HTML表格及列次，验证对照列与局部倍率错误均能被识别。')
# Position pairs are in the visible primary-document text. They do not encode the reference amounts.
MARKS={'468':(152336,153056),'485':(144220,144739),'459':(3113,3773),'517':(195736,196180),
 '520':(3420,4050),'560':(5830,6882),'552':(3530,4208),'635':(31849,32393),'650':(324444,325088),
 '632':(165251,165941),'655':(5869,6541),'659':(3671,4411),'681':(141603,142192),'675':(204610,205163),
 '688':(3094,3609),'698':(9093,10008),'732':(3924,4479),'762':(11434,11960),'823':(10364,10948),
 '827':(3945,5024),'780':(3483,4007),'825':(6008,6676),'809':(4088,4790),'786':(2724,3612),
 '808':(207630,208103),'847':(3774,4411),'859':(3776,4408),'869':(5636,6123),'877':(3891,4470),
 '891':(4003,4697),'934':(9884,10768),'948':(133579,134329),'951':(3941,4925)}
def inspect(i,r,v):
    f=Path(v['file']['path']);h=v['header']
    check(sha(f)==v['file']['digest'] and h['submission']==r['acc'] and len(h['primary'])==1,'申报')
    ref=h['docs'][h['primary'][0]]
    t,_=visible(f,dict(primary=ref['name'],digest=ref['body_sha256']))
    start,at=MARKS[i]
    head=t[start:start+190]
    col=head.split('ASSETS')[0] if 'ASSETS' in head else head
    check(re.match(r'(?i)balance sheets?|statements of financial position',head) and 'assets' in head.lower(),'标题 '+i)
    unit=re.findall(r'\b(thousands|millions)\b',col.lower())
    d=date.fromisoformat(r['day'])
    label=d.strftime('%B ')+str(d.day)+', '+str(d.year)
    tick=r['ticker'];notes=[]
    if tick=='SYNA':
        mode='MONTH_AND_FISCAL_NOTE'
        check(d.strftime('%B')+' June 2020 2020' in head,'表头年月')
        for m in ['Balance Sheets—'+label,'periods ended '+label]:
            notes.append(t.index(m))
    elif tick=='BTBD':
        mode='CONFLICT_WITH_FISCAL_NOTE'
        check('December 31, 2024 December 31, 2023' in head and not unit,'表头冲突')
        notes.append(t.index('Fiscal 2024 was the 52 weeks ending on '+label))
    elif tick=='PEP':
        mode='EXACT_NUMERIC'
        check(f'{d.month}/{d.day}/{d.year}' in head,'数值日期')
    elif i in ('635','681','827','809'):
        mode='SPLIT_YEAR'
        check(re.search(d.strftime('%B ')+str(d.day)+r', (?:[A-Z][a-z]+ \d+, ){1,2}'+str(d.year)+r' \d{4}',head),'分行年份')
    else:
        mode='EXACT'
        check(label in head,'报表日期 '+i)
    if tick!='BTBD':check(len(unit)==1,'单位 '+i)
    scale={'thousands':1000,'millions':1000000}[unit[0]] if unit else None
    pattern=r'\$ ' if tick in ('SYNA','JACK') else r'total assets(?: \(a\))? (?:\$ )?'
    m=re.match(pattern+r'([\d,]+(?:\.\d+)?) (?:\$ )?([\d,]+(?:\.\d+)?)',t[at:at+120],re.I)
    check(m and re.search('(?i)liabilities',t[at:at+130]),'合计 '+i)
    a,b=[Decimal(w.replace(',','')) for w in m.groups()]
    check(r['currency']=='USD' and a!=b,'币种和比较列 '+i)
    match=a*scale==Decimal(r['amount']) if scale else None
    if scale:check(b*scale!=Decimal(r['amount']) and a*(1000 if scale==1000000 else 1000000)!=Decimal(r['amount']),'反例')
    return dict(ticker=tick,acc=r['acc'],file=str(f),raw=sha(f),doc=ref['name'],body=ref['body_sha256'],header=start,total=at,
        date=d.isoformat(),mode=mode,notes=notes,scale=scale,first=str(a),second=str(b),matches=match,observations=r['observations'],
        raw_number_equal=a==Decimal(r['amount']),xml=r['xml'])
def run():
    guard(OUT,4<<30)
    rows=read(PROOF)['fields']
    check(sha(PROOF)=='71210a7cf75a631d9be115e6521709915af442e2faf279c12fe18b6b969d3c24' and
       read(PROOF)['source']==sha(RESULT) and rows.keys()==MARKS.keys() and len({r['acc'] for r in rows.values()})==33
       and sha(FULL)=='cb8872316040c458f1529e9839ce40c2d45e87e30c99e3ce1f6524edaf1b30b8','范围')
    headers=read(FULL)['items']
    result={};states=Counter();pairs=Counter()
    for i,r in rows.items():
        v=inspect(i,r,headers[r['acc']])
        result[i]=v
        states[v['mode']]+=len(v['observations'])
        pairs[v['mode'],v['xml'],str(v['matches'])]+=len(v['observations'])
    check(sum(states.values())==68,'旧版引用')
    record=dict(program=sha(SCRIPT),plan=sha(PLAN),snapshot=V,version=RULE,source=sha(PROOF),headers=sha(FULL),policy=POLICY,
        records=result,states=dict(states),cross=[[*k,n] for k,n in sorted(pairs.items())],eligible=False,corrected=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(REPORT,record),states,record['cross'],flush=True)
    check(read(REPORT)==record,'读回')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
