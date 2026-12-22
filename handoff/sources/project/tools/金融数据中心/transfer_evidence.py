"""Keep venue presence, actual report, quote and prior-release coverage distinct."""
import argparse,csv
from decimal import Decimal
from collections import Counter,defaultdict
from pathlib import Path
from center import M,V,sha,check,read,external_output_lock,guard
from evidence import save_new
from governance import WORK,RULE,PLAN
from transfer_tape_check import OUT as TQ,POLICY as BASE
from transfer_tape import OUT as TT
from transfer_opening import OUT as SOURCE
from transfer_opening_check import OUT as VERIFY
from event_history_check import load_index
from kibot_reference import inventory,BRANCH
from datetime import datetime
SCRIPT=Path(__file__)
OUT=WORK/'转板逐日证据'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='将逐交易日的版本、代码和外部数据联查。区分同名、时间不符和已报送但无报价的证据层级。',
    范围='全部转入早于首日行情的证券。逐次列出事件起点至下一事件或原始行情首日之间的参考日期。取证范围随已独立验证的分段增加。',
    输入='两份行情版本和主档恢复清单、转入转出原件、交易所日表、已独立核对的报送原件和未复权日线。',
    输出='逐日市场、日期、股票代码与原件定位，单列同码证券歧义、未覆盖日期与实际缺口。缺乏独立资料不改变正式资格。',
    判断规则='场外成交通道、挂牌证券的成交报送和证券新增日分别验证。合并市场正报送、有效正量日线与同码新增日不迟于观察日才记三方线索。须避开后续市场变更。交易数量冲突单列，外部价格不得代填。',
    独立验收='按冻结任务键和旧试算读回是否触及该日。更正前还须核历史身份、交易权利、价格口径、复权、可用时点和许可。')
def load(batches):
    proof=VERIFY/'独立核验.json'
    check(sha(proof)=='2d0e666512b2580abbd2f92c91263721200994faccfe80fa14eb8c52bb4f0d26'
        and all(sha(VERIFY/k)==h for k,h in read(proof)['refs'].items())
        and sha(SOURCE/'转板核验.json')==read(VERIFY/'范围.json')['source']
        and all(sha(SOURCE/(n+'.json'))==h for n,h in read(SOURCE/'转板核验.json')['refs'].items()),'首日证据')
    headers={};hits={}
    for b in range(1,batches+1):
        f=TQ/str(b)/'回查.json'
        r=read(f)
        part=TT/('分段'+str(b)+'.json')
        file=f.parent/'独立报送.json'
        check(r['source']==sha(part) and r['program']==sha(SCRIPT.with_name('transfer_tape_check.py'))
             and r['population']==sha(proof) and r['records']==sha(file) and r['plan']==sha(PLAN)
             and r['version']==RULE and r['snapshot']==V and r['batch']==b and r['binding']==sha(TT/'任务.json'),'报送来源')
        headers[str(b)]=sha(f)
        for k,t,status,n,vol in read(file):
            check((k,t) not in hits,'样本重复')
            hits[k,t]=[status,n,vol]
    return headers,hits
def quote_rows(kb):
    inv=inventory()['raw']
    for t,z in kb.items():
        src=BRANCH/'raw/kibot/raw'/(t+'.csv')
        check(z['source']==inv[t] and str(src)==z['file'] and sha(src)==inv[t]['sha256'],'Kibot 原件')
        selected={q[0]:d for d,q in z['values'].items()}
        with src.open(newline='') as f:
            for i,r in enumerate(csv.reader(f,strict=True),1):
                if i not in selected:continue
                day=selected.pop(i)
                check(day==datetime.strptime(r[0],'%m/%d/%Y').date().isoformat() and r[1:]==z['values'][day][1],'外部日线定位')
        check(not selected,'日线未核')
def run(batches):
    guard(OUT,2<<30)
    refs,hits=load(batches)
    kb=read(SOURCE/'独立行情.json')
    quote_rows(kb)
    masks,days,bitmap=load_index()
    ix={d:n for n,d in enumerate(days)}
    bounds={(r['ticker'],r['date']):r for r in read(VERIFY/'首日边界.json')}
    results=[];tally=Counter();day1=Counter()
    observed=set()
    for event in read(SOURCE/'转板领先.json'):
        t,d=event['ticker'],event['date']
        end=bounds.pop((t,d))
        venue=event['destination'];sid=end['security_id']
        check(all(end['versions'][tag]['series']['stocks'][1][1]>d for tag in ('snapshot','base')),'版本起点')
        for day in event['sessions']:
            if day>=end['exclusive_end']:continue
            check((sid,day) not in observed,'重复日期')
            observed.add((sid,day))
            present={k:bool(int(v.get(t,'0'),16)>>ix[day]&1) for k,v in masks.items()}
            check(not present['stocks'],'股票键矛盾')
            signals={}
            for s in event['aliases']:
                nms=hits.get((day+'CNMS',s));otc=hits.get((day+'FORF',s))
                bar=kb.get(s,{}).get('values',{}).get(day)
                quality='ABSENT'
                if bar:
                    op,hi,lo,cl,v=map(Decimal,bar[1])
                    quality='BAR' if 0<lo<=min(op,cl)<=max(op,cl)<=hi and v>0 else 'INVALID_OR_ZERO'
                signals[s]=dict(nms=nms,otc=otc,kibot=bar,bar=quality,
                    volume_conflict=bool(nms and nms[0]=='POSITIVE' and bar and Decimal(nms[2])>Decimal(bar[1][-1])),
                    addition=[a for a in event['dates'][s] if a<=day],other_observed=event['other_keys'][s].get(day,[]))
            symbols=[s for s,a in signals.items() if a['nms'] and a['nms'][0]=='POSITIVE']
            own=signals[t]
            if venue=='OTC':state='OTC_REVIEW'
            elif len(symbols)>1:state='MULTIPLE_SYMBOLS'
            elif symbols and symbols!=[t]:state='OTHER_SYMBOL_REVIEW'
            elif symbols:
                if own['bar']!='BAR':state='REPORT_NO_CONFIRMED_BAR'
                elif venue=='NASDAQ' and own['addition']:state='NASDAQ_REPORT_AND_BAR'
                else:state='REPORT_AND_BAR'
            elif any(a['otc'] and a['otc'][0]=='POSITIVE' for a in signals.values()):state='OTC_REPORT_ONLY'
            elif all(a['nms'] for a in signals.values()):state='NO_POSITIVE_REPORT'
            else:state='UNREVIEWED_REPORT'
            if day==d:day1[state]+=1
            tally[state]+=1
            results.append(dict(security_id=sid,ticker=t,day=day,transfer=d,destination=venue,origin=event['origin'],
             observed=present,evidence=signals,nms_symbols=symbols,state=state,eligible=False))
    check(not bounds,'遗漏事件')
    trace=[r for r in results if r['state']=='NASDAQ_REPORT_AND_BAR']
    check(len({r['security_id'] for r in trace})==8 and len(trace)==9 and all(not any(r['observed'].values()) for r in trace),'三方回归')
    check(any(r['ticker']=='FSUN' and r['day']=='2024-07-15' for r in trace) and
        any(r['ticker']=='SSII' and r['state']=='OTC_REPORT_ONLY' for r in results),'日期与反例')
    summary=dict(rows=len(results),stages=dict(tally),first=dict(day1),strict_rows=len(trace),strict_ids=len({r['security_id'] for r in trace}),
        volume_review=[[r['ticker'],r['day']] for r in trace if r['evidence'][r['ticker']]['volume_conflict']])
    area=OUT/str(batches);area.mkdir(parents=True,exist_ok=True)
    cfg=dict(policy=POLICY,program=sha(SCRIPT),snapshot=V,version=RULE,plan=sha(PLAN),bitmap=bitmap,
             origin=sha(VERIFY/'独立核验.json'),sources=refs,batches=batches)
    binding=save_new(area/'范围.json',cfg)
    files={name:save_new(area/name,value) for name,value in [('逐日.json',results),('三方线索.json',trace)]}
    p=area/'逐日回查.json'
    print(p,save_new(p,dict(binding=binding,files=files,stats=summary,eligible=False)),summary)
if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('batches',type=int,choices=(2,4))
    with external_output_lock(M/'转板逐日证据.lock'):run(p.parse_args().batches)
