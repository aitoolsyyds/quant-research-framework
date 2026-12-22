"""Reconstruct the complete comparison denominator straight from the SEC archives, not the SQL output."""
import json,zipfile,hashlib
from collections import Counter,defaultdict
from pathlib import Path
from decimal import Decimal
from datetime import datetime
from center import M,V,guard,read,sha,check,external_output_lock
from governance import RULE,WORK,PLAN
from evidence import save_new
from filing_cross_period import FS,ALL,FAMILY,SCOPE,FR,PACKAGE,source,POLICY as BASE
from filing_amendment_columns import PROOF as COLUMNS
SCRIPT=Path(__file__)
OUT=WORK/'跨年历史范围独立回查'/sha(SCRIPT)[:16]
PROOF=OUT/'双归档位置.json'
POLICY=dict(BASE,目标='不使用金额索引的 SQL 连接，从两份原始 ZIP 和全部申报分卷独立重建财务期间、来源位置及接收顺序。',判断规则='不将年末、半年、季度合并，同日期不同标签分别登记。保留非定期申报、报告期缺证、接收顺序逆转、重复修订及异值。',完成条件='每条原始位置及其所属、金额、接收时间可重建，冻结范围双向无差异。')
CONCEPTS={'revenue':{'Revenue','Revenues','SalesRevenueNet','SalesRevenueGoodsNet','SalesRevenueServicesNet','RevenueFromContractWithCustomerExcludingAssessedTax','RevenueFromContractWithCustomerIncludingAssessedTax'},
          'cor':{'CostOfRevenue','CostOfGoodsSold','CostOfGoodsAndServicesSold','CostOfSales'},'gp':{'GrossProfit'}}
def run():
    guard(OUT,4<<30);cfg=read(SCOPE);basis=read(FS);family=read(FAMILY);prior=read(ALL)
    check(sha(SCOPE)=='d509508e90a4d1a78d9c3836e515f7d5ae1999093a2f8225d650c029625ab64a'
        and sha(COLUMNS)=='ebc9fa418dc98a6dce973f95eb8040dee20288169d1933102326563129a2a673'
        and cfg['plan']==sha(PLAN) and cfg['source']==sha(FS) and cfg['facts']==sha(FR) and cfg['family']==sha(ALL)
        and sha(source)==basis['source'] and sha(PACKAGE)==basis['archive'] and prior['scope']==sha(FAMILY),'范围')
    targets=defaultdict(list);lookup={};grouped=defaultdict(list);dates={};objects={};members={}
    for a in basis['rows']:
        check(a['tag'] in CONCEPTS[a['item']],'不支持锚点')
        targets[a['cik']].append(a);lookup[a['rid']]=a
    locations={};used=defaultdict(set)
    with zipfile.ZipFile(source) as z:
        for cik,anchors in targets.items():
            name='CIK'+cik+'.json';data=z.read(name);objects[cik]=hashlib.sha256(data).hexdigest()
            info=json.loads(data,parse_float=Decimal)
            check(int(info['cik'])==int(cik),'主体')
            index=defaultdict(list)
            for a in anchors:
                for tag in CONCEPTS[a['item']]:index[a['begin_day'],a['reportperiod'],tag].append(a)
            for ns,tags in info['facts'].items():
                for tag,series in tags.items():
                    if tag not in set.union(*CONCEPTS.values()):continue
                    for unit,values in series['units'].items():
                        for j,row in enumerate(values):
                            for a in index.get((row.get('start'),row.get('end'),tag),()):
                                acc=row['accn'];key=a['rid'],ns,tag,unit,j
                                check(key not in locations,'重复定位')
                                locations[key]=row;used[cik].add(acc)
    with zipfile.ZipFile(PACKAGE) as z:
        for cik,needed in used.items():
            root='CIK'+cik+'.json';b=z.read(root);info=json.loads(b)
            check(str(info['cik']).zfill(10)==cik,'索引主体')
            for m in [root]+[r['name'] for r in info['filings']['files']]:
                data=b if m==root else z.read(m);members[m]=hashlib.sha256(data).hexdigest()
                obj=info['filings']['recent'] if m==root else json.loads(data)
                for j,acc in enumerate(obj['accessionNumber']):
                    if acc not in needed:continue
                    t=cfg['tasks'][acc]
                    check(acc not in dates and t['cik']==cik and t['member']==m and t['ordinal']==j and
                          all(t[col]==obj[col][j] for col in ('accessionNumber','filingDate','form','acceptanceDateTime','primaryDocument','reportDate','size','items','fileNumber')),'原始申报索引')
                    dates[acc]=obj['acceptanceDateTime'][j];check(datetime.fromisoformat(dates[acc]).tzinfo is not None,'时区')
    check(dates.keys()==cfg['tasks'].keys() and len(cfg['events'])==len(locations),'申报覆盖')
    seen=set();counts=Counter();conflict=set();unique=set();extras=Counter()
    for i,e in enumerate(cfg['events']):
        rid=e['rid'];k=e['acc'];a=lookup[rid];t=cfg['tasks'][k]
        key=(rid,e['ns'],e['tag'],e['unit'],e['pos']);f=locations.pop(key)
        check(e['form']==f['form'] and e['filed']==f['filed']==t['filingDate'] and e['raw_value']==str(f['val']) and k==f['accn']
           and e['cik']==a['cik']==e['member_cik'] and e['start_day']==f['start']==a['begin_day'] and e['end_day']==f['end']==a['reportperiod']
           and e['stamp']==dates[k] and e['period']==t['reportDate'] and e['form_difference']==(f['form']!=t['form']),'位置')
        role='UNKNOWN' if not e['period'] else ('SAME' if e['end_day']==e['period'] else 'LATER' if e['period']>e['end_day'] else 'PRIOR')
        different=(a['ns'],a['tag'])!=(e['ns'],e['tag']);why='UNIT' if e['unit']!=a['currency'] else 'CONCEPT' if different else 'EXACT'
        state='NOT_COMPARABLE' if why!='EXACT' else 'DIFFERENT' if Decimal(a['candidate'])!=f['val'] else 'EQUAL'
        orig,target,current=map(datetime.fromisoformat,(a['raw_time'],a['stamp'],dates[k]))
        check(role==e['role'] and why==e['scope'] and state==e['comparison'] and e['after_target']==(current>target)
             and e['after_original']==(current>orig) and e['family']==(k in family['groups'][a['acc']]),'口径与先后')
        counts[role+'_'+state]+=1;grouped[rid].append(i)
        if role=='LATER' and current<=target:extras['NOT_AFTER_TARGET']+=1
        if role=='LATER' and state=='DIFFERENT':
            conflict.add(rid)
            unique.add((a['cik'],a['begin_day'],a['reportperiod'],a['ns'],a['tag'],a['currency']))
        seen.add((e['cik'],e['ns'],e['tag'],e['unit'],e['pos']))
    check(not locations and counts==cfg['counts'] and grouped.keys()==lookup.keys(),'逐位置对照')
    for item,v in read(COLUMNS)['comparative'].items():
        later=[x for x in cfg['events'] if x['acc']==v['source'] and x['end_day']==v['period'] and lookup[x['rid']]['item']==item and x['scope']=='EXACT']
        check(later and all(Decimal(x['raw_value'])==v['restated'] and x['stamp']==v['received'] for x in later),'跨年度对照')
    result=dict(policy=POLICY,program=sha(SCRIPT),plan=sha(PLAN),snapshot=V,version=RULE,source=sha(SCOPE),control=sha(COLUMNS),
        companies=objects,members=members,positions=len(seen),observations=len(cfg['events']),counts=dict(counts),timing=dict(extras),
        references={str(k):v for k,v in grouped.items()},review=sorted(conflict),unique_changed=len(unique),eligible=False,applied=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(PROOF,result),len(objects),len(seen),len(grouped),len(conflict),len(unique),extras);check(read(PROOF)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
