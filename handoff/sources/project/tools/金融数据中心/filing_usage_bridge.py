"""Find direct-quarter versus cumulative bridges without assuming provider methodology or backdating."""
import json,hashlib,zipfile
from collections import Counter,defaultdict
from datetime import date,timedelta
from decimal import Decimal
from pathlib import Path
from center import V,M,guard,sha,read,check,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from filing_usage_supplier import PROOF as SUP,SCOPE,LEDGER,POLICY as BASE
from filing_usage_periods import source
SCRIPT=Path(__file__)
OUT=WORK/'历史使用累计与单季金额'/sha(SCRIPT)[:16]
PROOF=OUT/'前段与当季.json'
POLICY=dict(BASE,目标='按实际季度起止日寻找共同起点的期间累计减前段累计与不同披露版本的关系。',范围='覆盖 267 个历史字段键。年度、首季及财季标签漂移分别列示。仅同一申报主体、概念、货币和共同累计起点。',判断规则='前段必须恰止于季度开始前一日，累计从前段首日开始，到当季最后一日结束。保留起点至期末不超过 400 个自然日的所有匹配申报组合，分开同期变动和同一累计起点下更换前段的效果。',业务边界='仅作金额解释线索。前段与后段版本可能不同，不能据此确定供应商算法或实际历史可得性。禁止混用更正。',完成条件='所有键有分类，累计区间、实际版本和金额都可追溯，测试同金额但错误起止及币种情形。')
def find_rows(cfg):
    by=defaultdict(list);members={}
    for a in cfg['anchors']:by[a['cik']].append(a)
    raw={}
    with zipfile.ZipFile(source) as z:
        for cik,anchors in by.items():
            b=z.read('CIK'+cik+'.json');members[cik]=hashlib.sha256(b).hexdigest()
            obj=json.loads(b,parse_float=Decimal);check(int(obj['cik'])==int(cik),'主体')
            for a in anchors:
                rows=obj['facts'][a['ns']][a['tag']]['units'][a['currency']]
                j=a['rid'];start=date.fromisoformat(a['begin_day']);end=date.fromisoformat(a['reportperiod'])
                previous=(start-timedelta(days=1)).isoformat()
                data=[]
                for pos,v in enumerate(rows):
                    if v.get('end') not in (a['reportperiod'],previous) or not v.get('start'):continue
                    first=date.fromisoformat(v['start'])
                    if first>start or (end-first).days>399:continue
                    if v['end']==previous:kind='PREVIOUS'
                    elif first==start:kind='DIRECT'
                    else:kind='CUMULATIVE'
                    data.append(dict(pos=pos,kind=kind,acc=v['accn'],start=v['start'],end=v['end'],form=v['form'],filed=v['filed'],value=str(v['val'])))
                check(any(v['pos']==int(a['pos']) and v['acc']==a['acc'] and v['kind']=='DIRECT' and Decimal(v['value'])==Decimal(a['raw_value']) for v in data),'原始位置')
                raw[j]=data
    return members,raw
def run():
    guard(OUT,4<<30);cfg=read(SCOPE);ledger=read(LEDGER);supplier=read(SUP)
    check(sha(SUP)=='8e8191c3b7865093e413c5612090aa222db31db124577d986dd56f0a95a314a4' and sha(SCOPE)==supplier['source']
        and sha(LEDGER)==supplier['ledger'] and sha(source)==cfg['source'] and cfg['plan']==sha(PLAN),'版本')
    info={z['ordinal']:z['fields'] for z in supplier['version_rows']};keys={};refs=defaultdict(list)
    for n,u in enumerate(supplier['entries']):
        j=u['rid'];pair=[info[u[k]] for k in ['ar','mr']]
        check(keys.setdefault(j,pair)==pair and ledger['details'][n]['key']==u['key'],'引用')
        refs[j].append(n)
    members,raw=find_rows(cfg);result=[];counts=Counter();totals=Counter()
    for j,(a,b) in sorted(keys.items()):
        target=cfg['anchors'][j];field=target['item'];x=raw[j];f=a['fiscalperiod']
        status='PERIOD_LABEL_DRIFT' if f!=b['fiscalperiod'] else 'ANNUAL' if a['dimension']=='ARY' else 'Q1' if f.endswith('Q1') else 'TEST'
        pairs=[];seen={};prior=set()
        if status=='TEST':
            for h in x:
                if h['kind']!='CUMULATIVE':continue
                for p in x:
                    if p['kind']!='PREVIOUS' or h['start']!=p['start']:continue
                    v=Decimal(h['value'])-Decimal(p['value'])
                    outcome=[t for t,z in zip(['AR','MR'],[a,b]) if z[field] and Decimal(z[field])==v]
                    pairs.append(dict(cumulative=h['pos'],prior=p['pos'],value=str(v),matches=outcome))
                    seen.setdefault(h['pos'],set()).update(outcome);prior.update(outcome)
            status=('MISSING_PAIR' if not pairs else 'BOTH_UNCHANGED' if a[field]==b[field] and len(prior)==2 else
                'PRIOR_VERSION_BRIDGE' if any(len(y)==2 for y in seen.values()) else 'BOTH_OTHER_VERSIONS' if len(prior)==2 else
                'ONLY_'+next(iter(prior)) if prior else 'NEITHER')
        counts[status]+=1;totals[status]+=len(refs[j])
        result.append(dict(rid=j,reads=refs[j],status=status,ar=a[field],mr=b[field],periods=[f,b['fiscalperiod']],series=x,pairs=pairs,eligible=False))
    check(len(result)==267 and sum(totals.values())==1265,'分母')
    obj=dict(program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,source=sha(SCOPE),supplier=sha(SUP),members=members,policy=POLICY,
        groups=dict(counts),uses=dict(totals),rows=result,eligible=False,applied=0)
    OUT.mkdir(exist_ok=True,parents=True);print(save_new(PROOF,obj),counts,totals);check(read(PROOF)==obj,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
