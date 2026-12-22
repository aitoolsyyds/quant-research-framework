"""Independent day-file and UTC-window replay. No new downloads or inference of payments."""
from collections import Counter,defaultdict
from datetime import datetime
from zoneinfo import ZoneInfo
from pathlib import Path
from decimal import Decimal
from bisect import bisect_left,bisect_right
import gzip,csv
from center import M,V,check,sha,read,external_output_lock,guard
from evidence import save_new
from governance import RULE,WORK
from settlement_reports import SCRIPT as MAIN,INDEX,RESULT,REPORT,TIMES,REVIEW,CAL,ROOT,URL,ADD
SCRIPT=Path(__file__)
OUT=WORK/'V2.2终止事件核查'/sha(SCRIPT)[:16]
PROOF=OUT/'独立报送复核.json'
def verify():
    guard(OUT,4<<30)
    a=read(INDEX);b=read(RESULT)
    check(sha(INDEX)==b['scope']=='55877e5ddd260948a2ef6bab597f2d174e257e96991edcec1d96e9d15ac8cfaf' and
          sha(MAIN)==a['program']==b['program'] and a['snapshot']==V and b['version']==RULE and
          not b['eligible'] and not b['applied'] and all(sha(Path(k))==h for k,h in a['source'].items()),'来源与边界')
    events=a['events'];files=a['files']
    days=sorted(x['session_date'] for x in csv.DictReader(gzip.open(CAL,'rt')))
    expected=defaultdict(set);vendors={};shifts=Counter()
    for e in read(REPORT)['events']:
        sid=e['id'];d=e['day'];r=events[sid];changes=r['changes']
        check(e['windows']==r['windows'] and d==r['day'] and len(r['last'])==1 and r['last'][0][0]<=d<r['last'][0][1],'原窗口')
        symbols={e['ticker'],r['last'][0][2]}|{x[3] for x in e['actions'] if x[1] in ('tickerchangefrom','tickerchangeto')}
        check(symbols==set(r['codes']) and not symbols.intersection(['','N/A']),'代码')
        end=max(w[2] for w in e['windows'])
        dates=days[bisect_left(days,d):bisect_right(days,end)]
        check(dates==r['dates'],'完整日历')
        for dt in dates:expected[dt].update((t,sid) for t in symbols)
        before=[x[0] for x in changes if x[1:4]==['exchangefrom','N/A','NASDAQ']]
        after=[x[0] for x in changes if x[1:4]==['exchangeto','N/A','OTC']]
        check(before==after and len(after)==sum(x[1]=='exchangeto' for x in e['actions'])<=1,'转场方向')
        if after:
            vendors[sid]=after[0];shifts['EARLY' if after[0]<d else 'LATE' if after[0]>d else 'SAME']+=1
    check(len(vendors)==492 and set(files)==set(expected),'原始事件')
    pools={d:{sid for _,sid in v if sid in vendors and events[sid]['day']<d<events[sid]['dates'][-1]}
           for d,v in expected.items() if '2021'<d<'2026'}
    selected=[d[:4]+'-'+d[4:6]+'-'+d[6:] for d in ADD]
    taken=set().union(*(v for d,v in pools.items() if files[d]['FORF'] and d not in selected[4:]))
    initial=len(taken)
    for d in selected[4:]:
        check(d==max(pools,key=lambda x:(len(pools[x]-taken),x)),'风险分层')
        taken.update(pools[d])
    counts=Counter();positions={};match=defaultdict(list)
    for i,(sid,d,k,t,n,row,pos,tag) in enumerate(b['hits']):
        key=(d,k,t,sid)
        date=events[sid]['contract']
        check(key not in positions and tag==('UNKNOWN' if not date else 'POST' if date<d else 'SAME' if date==d else 'PRE'),'重复或合同边界')
        positions[key]=(n,row,pos)
        if pos:match[sid,k].append((i,d))
    for d,pairs in expected.items():
        symbols=defaultdict(list)
        for t,sid in pairs:symbols[t].append(sid)
        for k in ['FORF','CNMS']:
            counts[k+'_expected']+=len(symbols)
            digest=files[d][k]
            if not digest:continue
            dt=d.replace('-','')
            p=ROOT/(k+'shvol'+dt+'.txt');meta=p.with_suffix('.json');m=read(meta)
            check(sha(meta)==digest and sha(p)==m['sha256'] and m['url']==URL+p.name,'监管来源')
            rows=p.read_bytes().decode('ascii').splitlines()
            check(rows[0]=='Date|Symbol|ShortVolume|ShortExemptVolume|TotalVolume|Market' and int(rows[-1].split('|')[0])==len(rows)-2,'头尾对账')
            counts[k+'_files']+=1;counts[k+'_tested']+=len(symbols);counts[k+'_rows']+=len(rows)-2
            seen=set()
            for n,line in enumerate(rows[1:-1],2):
                day,t,short,exempt,total,market=line.split('|')
                check(day==dt and t not in seen and bool(t) and (market=='O')==(k=='FORF'),'日内重复或日期')
                seen.add(t)
                if t not in symbols:continue
                for sid in symbols[t]:
                    check(positions.pop((d,k,t,sid),None)==(n,line.split('|'),Decimal(total)>0),'命中遗漏')
    check(not positions,'多余匹配')
    ref={(r[0],r[1]):r for r in read(TIMES)['observations']}
    groups=Counter();out=defaultdict(Counter);flags=[];acer=[]
    for sid,sig,day,end,n,labs,paid in b['windows']:
        orig=ref.pop((sid,sig));reg=events[sid]
        check(paid is None and orig[2]==day and datetime.fromisoformat(orig[3]).astimezone(ZoneInfo('America/New_York')).date().isoformat()==end,'退出开盘')
        span=days[bisect_right(days,day):bisect_left(days,end)]
        check(len(span)==n and all(day<x<end for x in span),'开区间')
        for k in ['FORF','CNMS']:
            hits=sorted(i for i,x in match[sid,k] if day<x<end)
            observed=sum(files[x][k] is not None for x in span)
            check(labs[k]==[observed,hits],'窗口重建')
            counts[k+'_windows']+=int(bool(observed));counts[k+'_positive']+=int(bool(hits))
        venue=vendors.get(sid)
        role='OTC' if venue else 'OTHER'
        groups[reg['group']]+=1
        active=[i for i in labs['FORF'][1] if venue and b['hits'][i][1]>=venue]
        available=sum(files[x]['FORF'] is not None and x>=venue for x in span) if venue else 0
        otc=labs['FORF'][1];nms=labs['CNMS'][1]
        for g in [role,'ALL']+(['LEGACY'] if orig[6] else []):
            c=out[g];c['windows']+=1;c['no_inner']+=int(not n)
            c['orf_tested']+=int(bool(labs['FORF'][0]));c['orf_hit']+=int(bool(otc))
            c['orf_on_or_after_tested']+=int(bool(available));c['orf_on_or_after_hit']+=int(bool(active))
            c['nms_tested']+=int(bool(labs['CNMS'][0]));c['nms_hit']+=int(bool(nms))
            c['both_hit']+=int(bool(nms and otc))
            c['orf_alternate_only']+=int(bool(otc) and all(b['hits'][i][3]!=reg['ticker'] for i in otc))
        if otc or nms:flags.append([sid,sig,venue,active,otc,nms,orig[6]])
        if reg['ticker']=='ACER':acer=[b['hits'][i][1:4]+[b['hits'][i][-1]] for i in otc]
    check(not ref and len(b['windows'])==2033 and counts==b['counts'],'逐项一致')
    check({tuple(x) for x in acer}>=set((d,'FORF','ACER',tag) for d,tag in zip(selected[:4],['PRE','PRE','SAME','POST'])),'合并后同代码反例')
    doc=dict(version=RULE,snapshot=V,scope=sha(INDEX),program=sha(SCRIPT),input=sha(RESULT),counts=dict(counts),
             shift=dict(shifts),selected=selected,before=initial,after=len(taken),cohorts=dict(groups),partitions=dict(out),
             control=acer,exceptions=flags,keys=['id','signal','otc_change','after_change','orf','cnms','prior_trial'],
             note='空集和期末日整日成交均不证明退出状态。同代码仅作线索。所有支付、交易身份及价格继续待核。',eligible=False,applied=0)
    OUT.mkdir(parents=True,exist_ok=True)
    print(PROOF,save_new(PROOF,doc),len(flags),initial,len(taken),shifts,dict(out))
if __name__=='__main__':
    with external_output_lock(M/'报价后交易报送.lock'):verify()
