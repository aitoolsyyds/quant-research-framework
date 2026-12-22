"""Map reviewed representations to original quarterly inputs. Never use a rounded candidate as a correction."""
from collections import Counter,defaultdict
from datetime import date,datetime
from pathlib import Path
from decimal import Decimal
import argparse
from center import M,V,guard,read,sha,external_output_lock,check
from governance import RULE,WORK,PLAN
from evidence import save_new
from filing_revision_replay import OUT as QA,SOURCE,SCOPE,POLICY as BASE
from filing_q4_replay import PROOF
SCRIPT=Path(__file__)
OUT=WORK/'原件累计与直接披露对照'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='比较同申报直接披露、年度减累计与历史输入的差异，标出不能唯一定位的金额以及实际引用范围。',
 范围='全部 280 个字段、186 对累计与 1424 个历史字段使用位置，缺件或待核必须保留。',
 判断规则='每个标签单独比较数值及声明精度。十进制小数位只供取整区间判断，绝不改变数值。跨列同金额不增加独立证据。多值即使按精度相容也不自动选取。申报顺序、期间连续性和币种独立核对。',
 独立验收='按原始披露值从 XML 重新推导年度减累计，不以 Companyfacts 的算术差直接代替。对比此前同口径的 181、5、30 三组数及未完成范围。')
D=Decimal
def classify(facts):
    if not facts or any(t.get('value') is None or t.get('decimals') is None for t in facts):return 'NO_VALUE'
    values=set();left=[];right=[]
    for v in facts:
        x=D(v['value']);s=v['decimals']
        check(x.is_finite() and (s=='INF' or -30<=int(s)<=30),'精度')
        bound=D(0) if s=='INF' else D(10)**(-int(s))/2
        values.add(x);left.append(x-bound);right.append(x+bound)
    if len(values)==1:
        if len({t['decimals'] for t in facts})>1:return 'SAME_MIXED_PRECISION'
        return 'SINGLE' if len(facts)==1 else 'REPEATED'
    if max(left)<min(right):return 'ROUNDING_OVERLAP'
    if max(left)==min(right):return 'ROUNDING_BOUNDARY'
    return 'DISJOINT'
def tests():
    cases=[([], 'NO_VALUE'),([('1','INF')],'SINGLE'),([('1','0'),('1','0')],'REPEATED'),([('1','0'),('1','3')],'SAME_MIXED_PRECISION'),
       ([('30335165','0'),('30335000','-3')],'ROUNDING_OVERLAP'),([('1','0'),('2','0')],'ROUNDING_BOUNDARY'),
       ([('1','0'),('3','0')],'DISJOINT'),([('0','INF'),('1','INF')],'DISJOINT'),([('-734','0'),('734','0')],'DISJOINT')]
    for pairs,expected in cases:
        check(classify([dict(value=v,decimals=p) for v,p in pairs])==expected,'精度反例')
    return len(cases)
def run(n):
    guard(OUT,4<<30)
    prev=QA/('复核-'+str(n)+'.json');master=SOURCE/('复查-'+str(n)+'.json');q=read(prev);s=read(master)
    check(q['source']==sha(master) and set(s['files'])==set(q['files']) and n==len(s['files'])
      and sha(SCOPE)=='e6852d643859025f25e300f2ed99f8086fb88c1c60355e82ba52a432ef97db84'
      and sha(PROOF)=='9cbe41902c1ff17e2add10c2a1db962b1a1f24fceaa4784d60aeb03ea2ae52d8','绑定')
    cfg=read(SCOPE);lookup={};stats=Counter();review=[];flags=Counter()
    for k,h in s['files'].items():
        p=SOURCE/(k+'.json');v=QA/p.name
        check(sha(p)==h and sha(v)==q['files'][k] and read(v)['source']==h,'原件')
        doc=read(p)['detail'];tag=read(v)['data']
        for m,t in zip(doc['matches'],tag['items'],strict=True):
            r=m['request'];key=(r['ordinal'],r['item'],r['role'])
            check(key==tuple(t[w] for w in ('ordinal','item','role')) and key not in lookup,'字段重复')
            cat=classify(m.get('candidates',[]))
            amount=None
            if t['status'] in ('SINGLE_EQUAL','REPEATED_EQUAL') and cat in ('SINGLE','REPEATED'):
                amount=m['candidates'][0]['value']
                check(D(amount)==D(r['reference']),'原件直接金额')
            else:review.append(dict(accession=k,category=cat,details=m))
            stats[cat]+=1
            issues=sorted(set(doc['flags']+([] if tag['header_period'] else ['header_period'])))
            flags.update(issues)
            lookup[key]=dict(accession=k,amount=amount,category=cat,issues=issues,tag=r['tag'],unit=r['unit'],start=r['start'],end=r['end'])
    uses=defaultdict(list)
    for u in cfg['uses']:uses[u['ordinal'],u['item']].append([u['security_id'],u['observation_date']])
    results=[];totals=Counter();cases=defaultdict(set)
    earlier={(e['ordinal'],e['item']):e for e in cfg['earlier']}
    for r in cfg['selected']:
        k=r['ordinal'],r['item'];e=earlier.get(k)
        pieces={role:lookup.get((*k,role)) for role in (['direct','annual','interim'] if e else ['direct'])}
        delta=None
        direct=pieces['direct']
        if any(t is None for t in pieces.values()):verdict='PENDING'
        elif any(t['amount'] is None for t in pieces.values()):verdict='REVIEW'
        elif not e:verdict='DIRECT_ONLY'
        else:
            a=pieces['annual'];b=pieces['interim']
            check(a['accession']==direct['accession']==r['acc'] and b['accession']==e['interim_acc']
              and a['start']==b['start'] and a['end']==direct['end'] and
              (date.fromisoformat(direct['start'])-date.fromisoformat(b['end'])).days==1 and
              len({(v['unit'],v['tag']) for v in pieces.values()})==1,'累计时段')
            t=cfg['tasks']
            check(t[a['accession']]['cik']==t[b['accession']]['cik']==r['cik'] and
               datetime.fromisoformat(t[b['accession']]['acceptanceDateTime'])<datetime.fromisoformat(t[a['accession']]['acceptanceDateTime']),'提交顺序')
            delta=D(a['amount'])-D(b['amount'])
            verdict='DIFF_IS_AR' if delta==D(r['old_value']) else 'DIFF_IS_MR' if delta==D(r['mr_value']) else 'NEITHER'
        if direct and direct['amount'] is not None:check(D(direct['amount'])==D(r['mr_value'])!=D(r['old_value']),'版本金额')
        totals[verdict]+=1
        cases[verdict].update(map(tuple,uses[k]))
        results.append(dict(code=r['code'],ordinal=k[0],item=k[1],original=r['old_value'],restated=r['mr_value'],components=pieces,
          annual_less_interim=None if delta is None else str(delta),classification=verdict,uses=uses[k],eligible=False))
    check(sum(totals.values())==280 and sum(len(r['uses']) for r in results)==1424 and len(set.union(*cases.values()))==1236
        and len(lookup)==sum(q['counts'].values()),'字段覆盖')
    if n==421:check(len(lookup)==652 and not totals['PENDING'],'完整性')
    output=dict(plan=sha(PLAN),program=sha(SCRIPT),policy=POLICY,snapshot=V,version=RULE,scope=sha(SCOPE),source=sha(prev),prior=sha(PROOF),
       tests=tests(),prior_totals=read(PROOF)['stats']['matched'],flags=dict(flags),amount_status=dict(stats),review=review,
       counts=dict(totals),usage_by_group={k:len(v) for k,v in cases.items()},fields=results,eligible=False,corrected=0)
    OUT.mkdir(exist_ok=True,parents=True)
    dest=OUT/('累计-'+str(n)+'.json')
    print(dest,save_new(dest,output),totals,stats,len(review))
    check(read(dest)==output,'回读')
if __name__=='__main__':
    cli=argparse.ArgumentParser()
    cli.add_argument('--files',type=int,required=True)
    with external_output_lock(M/'中心.lock'):run(cli.parse_args().files)
