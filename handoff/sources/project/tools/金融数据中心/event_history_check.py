"""Verify identity hints and raw-date absence without treating an external OHLC row as a fill."""
import argparse,csv,io,zipfile
from collections import Counter,defaultdict
from datetime import date,datetime
from decimal import Decimal
from pathlib import Path
from center import M,V,sha,guard,check,read,external_output_lock
from governance import PLAN,SNAP,WORK,RULE
from evidence import save_new,acquisition
from event_history import OUT as AUDIT,POLICY as BASE
from event_raw_sessions import OUT as SESS
from nasdaq_cross_check import OUT as CROSS
from nasdaq_status import OUT as NS
from kibot_reference import LEDGER
SCRIPT=Path(__file__)
OUT=WORK/'交易所缺口独立回查'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='从三张原始 ZIP 日期位图、主档角色和交易报送复核交易所边界附近的整行问题。',
    判断规则='按当日确切代码核查。主档列出的其他代码只作检索，不合并。独立成交记录与日线仅作应有观察证据，不代填。成交量口径待核时单列。',
    输出='每个事件原始行情是否出现、邻近日期、关联代码线索和外部观察。应有键保留精确表名、代码与日期。未取得资格不创建正式数值。',
    独立验收='用原始 ZIP 全表位图逆查当前价格分区。独立核日报物理行及行情四价。查交易所代码、监管市场、成交与停牌、同码多主体反例。')
def load_index():
    p=SESS/'原始观察.json'
    ref=read(p)
    cfg=read(SESS/'范围.json')
    proofs=acquisition()['tables']
    check(sha(p)=='7968ec517f52731b5bc12d34e58e4bd20d13c95c0a93be97ebdf6f1bdfd03755' and ref['binding']==sha(SESS/'范围.json')
         and cfg['script']==sha(SCRIPT.with_name('event_raw_sessions.py')) and cfg['base']==sha(SCRIPT.with_name('session_replay.py'))
         and cfg['plan']==sha(PLAN) and cfg['version']==RULE and cfg['snapshot']==V,'位图版本')
    masks={}
    for t,h in ref['parts'].items():
        path=SESS/(t+'.json')
        check(sha(path)==h and proofs[t]['sha256']==cfg['sources'][t],'位图文件')
        r=read(path)
        check(r['binding']==ref['binding'] and sum(r['years'].values())==proofs[t]['rows'],'位图覆盖')
        masks[t]=r['by_ticker']
    return masks,cfg['days'],sha(p)
def bit_dates(series,t,days,d):
    key=days.index(d)
    data=int(series.get(t,'0'),16)
    lower=data & ((1<<key)-1)
    rest=data>>(key+1)
    return dict(has_key=(data>>key)&1,previous=days[lower.bit_length()-1] if lower else None,
        next_day=days[key+(rest & -rest).bit_length()] if rest else None)
def verify(year):
    guard(OUT,2<<30)
    folder=AUDIT/str(year)
    p=folder/'回查.json'
    data=read(p)
    conf=read(folder/'范围.json')
    check(all(sha(folder/k)==v for k,v in data['refs'].items()) and all(sha(Path(k))==v for k,v in conf['sources'].items())
          and conf['script']==sha(SCRIPT.with_name('event_history.py')) and conf['version']==RULE and conf['plan']==sha(PLAN),'回查绑定')
    items=read(folder/'例外取证.json')
    yearfile=str(year)+'-01-01.json'
    check([r['case'] for r in items]==read(CROSS/yearfile)['conflicts'],'分母')
    official={(r[0],r[1]):r for r in read(NS/yearfile)['records']}
    root=Path(read(SNAP)['tickers']['path'])
    check(sha(root)==acquisition()['tables']['tickers']['sha256'],'主档原始')
    aliases=defaultdict(set);roles=defaultdict(list)
    with zipfile.ZipFile(root) as pkg,pkg.open('tickers.csv') as raw:
        for r in csv.DictReader(io.TextIOWrapper(raw,encoding='utf-8-sig',newline=''),strict=True):
            if r['table']=='holdings_investor':continue
            t=r['ticker'];aliases[t].update(r['relatedtickers'].split())
            roles[t].append(['SHARADAR:'+r['permaticker'],r['table'],r['name'],r['exchange'],r['category'],r['cusips'],
                 r['firstpricedate'],r['lastpricedate'],r['secfilings']])
    files=read(folder/'监管文件.json')
    masks,days,proof=load_index()
    check(bit_dates({'T':'5'},'T',['a','b','c'],'b')==dict(has_key=0,previous='a',next_day='c') and
          bit_dates({},'T',['a'],'a')==dict(has_key=0,previous=None,next_day=None),'位图反例')
    verdicts=[];missing=[]
    for item in items:
        case=item['case']
        t=case['symbol'];day=case['date']
        check(official[tuple(case['row'])]==item['exchange'],'日表序号')
        check(sorted(z[:8] for z in roles[t])==sorted(z[:8] for z in item['master']),'原始主档')
        exact={k:bit_dates(v,t,days,day) for k,v in masks.items()}
        other={c:[k for k,v in masks.items() if bit_dates(v,c,days,day)['has_key']] for c in sorted(aliases[t]-{t})}
        for k,hit in exact.items():
            for col,value in hit.items():
                if col!='has_key' and value and abs(int(value[:4])-year)>1:value=None
                check(item['coverage'][k][col]==value,'原始报价 '+t+' '+col)
        reports={}
        for market in ('CNMS','FORF'):
            meta=files[day+market]
            path=Path(meta['source']['path'])
            check(sha(path)==meta['source']['sha256'] and sha(path.with_suffix('.json'))==meta['meta'],'报送文件')
            raw=path.read_text(encoding='ascii').splitlines()
            check(int(raw[-1])==len(raw)-2==meta['lines'],'报送计数')
            candidates=[(i,z.split('|')) for i,z in enumerate(raw,1) if z.startswith(day.replace('-','')+'|'+t+'|')]
            observed=item['tape'][market]
            check(candidates==([(observed['line'],observed['raw'])] if observed else []),'报送数据')
            reports[market]=Decimal(candidates[0][1][4]) if candidates else None
        volume=None
        if item['kibot']:
            f=Path(item['kibot']['file'])
            with f.open(newline='') as stream:
                raw=[dict(row=n,values=z) for n,z in enumerate(csv.reader(stream),1) if datetime.strptime(z[0],'%m/%d/%Y').date().isoformat()==day]
            check(raw==item['kibot']['values'],'报价')
            if len(raw)==1:
                op,high,low,cl,volume=map(Decimal,raw[0]['values'][1:])
                check(0<low<=min(op,cl)<=max(op,cl)<=high and volume>=0,'高低开收')
        nms=reports['CNMS'] or Decimal(0)
        otc=reports['FORF'] or Decimal(0)
        if case['event']=='Security Additions' and nms>0 and exact['stocks']['has_key']==exact['funds']['has_key']==0:
            state='QUOTED_ELSEWHERE' if volume and volume>0 else 'VOLUME_ONLY'
            missing.append(dict(ticker=t,date=day,tables=[k for k in ('stocks','daily') if not exact[k]['has_key']],
               source_row=case['row'],security_ids=case['vendor_ids'],related={k:v for k,v in other.items() if v},
               reason=state,role='EXPECTED_KEY_REVIEW',eligible=False))
        elif case['event']=='Issue Deletions' and otc>0 and nms==0:state='OTC_AFTER_DELETION'
        elif case['event']=='Name/Symbol Changes' and nms>0:state='TRADED_SYMBOL'
        else:state='OPEN'
        check(state==item['observed'],'分级')
        verdicts.append(dict(ticker=t,date=day,observations=exact,aliases=other,state=state,
            volume_review=bool(volume is not None and nms>volume),eligible=False))
    stats=Counter(r['state'] for r in verdicts)
    check(stats==data['stats'],'独立分级')
    out=OUT/str(year)
    out.mkdir(parents=True,exist_ok=True)
    paths={k:save_new(out/k,v) for k,v in [('独立对照.json',verdicts),('应有行待核.json',missing)]}
    result=dict(plan=sha(PLAN),snapshot=V,rule=RULE,program=sha(SCRIPT),policy=POLICY,year=year,bitmap=proof,source=sha(p),master=sha(root),
        refs=paths,stats=stats,missing=len(missing),volume_review=[v['ticker'] for v in verdicts if v['volume_review']],eligible=False)
    f=out/'独立复核.json'
    print(f,save_new(f,result),stats,len(missing),result['volume_review'])
if __name__=='__main__':
    a=argparse.ArgumentParser()
    a.add_argument('year',type=int,choices=[2024,2025])
    with external_output_lock(M/'历史区间独立反查.lock'):verify(a.parse_args().year)
