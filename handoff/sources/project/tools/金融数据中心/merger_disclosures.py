"""Locate balance and gross-profit observations by actual SEC keys without splicing issuers."""
from pathlib import Path
import json,zipfile
from collections import Counter,defaultdict
from datetime import date
from decimal import Decimal
from center import guard,M,V,check,sha,read,external_output_lock
from evidence import save_new
from governance import PLAN,WORK,RULE
from vintages import source,digest
from merger_periods import SCREEN,REPORT as R,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'合并前余额与毛利披露'/sha(SCRIPT)[:16]
REPORT=OUT/'申报定位.json'
POLICY=dict(BASE,目标='核对合并前报告期相同金额能否在同一份 SEC 文件定位，分开先后两次披露和不同计量期间。',
 范围='全部合并前六种维度逐键、所有实际名册候选 CIK 的 SEC Companyfacts 当期包。对每个重述候选保留全部命中与缺口。',
 输入='逐期金额与来源、历史合并事件和校验后的 Companyfacts ZIP。SEC 数据可能比供应商快照早。',
 判断规则='Assets 取同一截止日无起始日期，GrossProfit 取同日截止有起始日期。逐命名空间逐单位逐金额对比。季度长度75至105天、年或滚动350至380天只作候选。限定与名册记载币种一致，币种仍需复核。原报按申报号与日期另查。重述不回填披露日。',
 输出='保留SEC成员名、CRC、命名空间、标签、单位、位置、原申报号和原文。各行保留所有相同截止日索引。另列同件同值、分件同值、较长期间同值和缺证。',
 业务边界='同一申报内也可能含前身或重组。SEC 结构化数字及原件视为同一来源。名册CIK为候选。缺少直接标签不能视为没有营收。禁止用披露日期推断历史可得时间。',
 独立验收='按原始位置独立读取全部对应申报，核对日期、计量期间、金额、单位和命名空间；重建去重后的候选、日期交集和差异。无直接标签保留未知。')
def days(start,end):
    return (date.fromisoformat(end)-date.fromisoformat(start)).days+1
def extract(d):
    by=defaultdict(set)
    for x in d['records']:by[x['cik']].add(x['key'][3])
    members={};facts=[];index=defaultdict(list)
    with zipfile.ZipFile(source) as z:
        for cik in sorted(by):
            name='CIK'+cik+'.json'
            if name not in z.NameToInfo:
                members[cik]=None
                continue
            data=json.loads(z.read(name),parse_float=Decimal)
            check(int(data['cik'])==int(cik),'申报人')
            members[cik]=[name,z.getinfo(name).CRC,data.get('entityName')]
            for ns in ('us-gaap','ifrs-full'):
                for tag in ('Assets','GrossProfit'):
                    for unit,series in data['facts'].get(ns,{}).get(tag,{}).get('units',{}).items():
                        for j,v in enumerate(series):
                            end=v['end']
                            if end not in by[cik]:continue
                            obs={k:(str(value) if isinstance(value,Decimal) or k=='val' else value) for k,value in v.items()}
                            index[cik,end].append(len(facts))
                            facts.append(dict(cik=cik,ns=ns,tag=tag,unit=unit,ordinal=j,raw=obs))
    return members,facts,index
def compare(x,indices,facts,merger,exists):
    t,dim,day,end=x['key']
    low,high=(75,105) if dim.endswith('Q') else (350,380)
    assets=[];gp=[];other=[];direct=[];pre=[];post=[];later=[]
    for i in indices:
        f=facts[i]; r=f['raw']
        if f['unit']!=x['currency']:continue
        v=Decimal(r['val'])
        if f['tag']=='Assets' and not r.get('start') and x['assets'] and v==int(x['assets']):
            assets.append(i)
            if r['accn']==x['possible_id'] and day==r['filed'] and dim.startswith('AR'):direct.append(i)
            if r['filed']<merger:pre.append(i)
        if f['tag']=='GrossProfit' and r.get('start') and x['gp'] and v==int(x['gp']):
            n=days(r['start'],end)
            if low<=n<=high:
                gp.append(i)
                if r['filed']>merger:post.append(i)
            else:
                other.append(i)
                if n>high:later.append(i)
    same=sorted({facts[i]['raw']['accn'] for i in assets}&{facts[i]['raw']['accn'] for i in gp})
    if not exists:state='NO_CIK_MEMBER'
    elif not x['assets'] or not x['gp']:state='FIELD_GAP'
    elif same:state='SHARED_ACCESSION'
    elif assets and gp:state='SEPARATE_ACCESSIONS'
    elif assets:state='ASSET_ONLY'
    elif gp:state='GP_ONLY'
    else:state='NO_DIRECT_MATCH'
    return dict(key=x['key'],end_matches=indices,assets=assets,gp=gp,other=other,longer=later,ar_current=direct,
         shared=same,asset_before=pre,gp_after=post,state=state)
def run():
    guard(OUT,3<<30)
    check(sha(R)=='2f8a2d4c6be8b7a42df32f62e63f89cd372716acb9b750706301a28645e58d0f','逐期')
    d=read(R)
    check(d['screen']==sha(SCREEN) and d['plan']==sha(PLAN),'快照')
    dates=read(SCREEN)['events']
    ref=digest(source)
    check(ref=='5a8acf04cd25239dbfe29fc63aef7ba7c2ab6bbbd831eb6c326f85370281473e','来源')
    members,facts,index=extract(d)
    results={}
    for x in d['records']:
        k=tuple(x['key'])
        check(k not in results,'重复键')
        results[k]=compare(x,index[x['cik'],k[3]],facts,dates[k[0]],members[x['cik']] is not None)
    candidates=Counter()
    priority=[]
    for row in d['pairs']:
        k=tuple(row['mrq']);x=results[k]
        earlier=[a for a in row['arq'] if results[tuple(a)]['ar_current']]
        candidates[x['state']]+=1
        if earlier and x['gp_after'] and x['state']!='SHARED_ACCESSION':
            priority.append(dict(key=list(k),original=earlier,post=x['gp_after']))
    check(len(results)==36661 and sum(candidates.values())==1092 and len(members)==830 and digest(source)==ref,'覆盖')
    meta=Path(str(source)+'.meta.json')
    counts=Counter(x['state'] for x in results.values())
    doc=dict(program=sha(SCRIPT),plan=sha(PLAN),snapshot=V,version=RULE,policy=POLICY,source=sha(R),archive=ref,
        meta=sha(meta),acquired=read(meta)['downloaded_at_utc'],members=members,facts=facts,results=list(results.values()),
        all_states=dict(counts),candidates=dict(candidates),priority=priority,eligible=False,corrected=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(REPORT,doc),len(facts),counts,candidates,len(priority))
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
