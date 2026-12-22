"""Isolated risk diagnostics. No score or holdings path. Fixture receipt only."""
from decimal import Decimal, localcontext
from hashlib import sha256
from statistics import median
from pathlib import Path
import json
from domains.quant import factors
from clocks import local

PIN='b85f155cff7e009a4369217cc35c539e28a57aed3105314f448758d63bfa5cb8'
VERSION='PROJECT_STATE_SEED20180102_DAILY_v1'
SEED='2018-01-02'
def key(data):
    return sha256(json.dumps(data,sort_keys=True,allow_nan=False,separators=(',',':')).encode()).hexdigest()
def check(test,reason):
    if not test:raise ValueError(reason)

def axis(cal,observed):
    days=[d for d in cal if SEED<=d<=observed]
    check(days and days[0]==SEED and days[-1]==observed,'日历越界')
    return days

def inspect_row(row,packet,cal,receipt):
    out=dict(natr_pct=None,median_shares=None,rank_input=False,execution=False,issues=[])
    try:
        day=packet['observed']
        sid=row['id']
        bars=row['risk']
        check(receipt['scope']=='fixture-risk' and receipt['enabled'] is True,'未授权')
        check(receipt['version']==VERSION and receipt['snapshot']==packet['snapshot'] and
              receipt['observed']==day and receipt['pins'][sid]==key(bars),'原件或版本变动')
        check(type(bars) is list and bars,'缺日线')
        dates=axis(cal,day)
        cut=local(packet['cutoff'])
        seen={}
        for bar in bars:
            check(set(bar)==set('id day public received available version unit basis rights action high low close shares'.split()),'字段缺失或越界')
            d=bar['day']
            check(bar['id']==sid and bar['version']==row['version'],'身份或版本错配')
            check(d in cal and SEED<=d<=day and d not in seen,'日期越界或重复')
            seen[d]=bar
        check(list(seen)==sorted(seen),'日期错序')
        def ready(d):
            b=seen[d]
            check(b['rights']=='fixture' and b['action']=='verified','权限或权益待核')
            check(cal[d][1]<=local(b['public'])<=local(b['received'])<=local(b['available'])<=cut,'时间待核')
            return b
        out.update(end=day,first=SEED,version=VERSION,source=receipt['pins'][sid],sessions=len(bars))
        try:
            check(len(dates)>=20 and all(d in seen for d in dates[-20:]),'成交量窗口不完整')
            volume=[ready(d)['shares'] for d in dates[-20:]]
            check(all(type(x) is int and x>=0 for x in volume),'成交股数待核')
            out['median_shares']=median(volume)
            out['zero_days']=volume.count(0)
        except (ValueError,KeyError,AttributeError,TypeError):
            out['issues'].append('近20日成交股数或时点待核')
        check(list(seen)==dates and len(dates)>14,'波动窗口不完整')
        check(sha256(Path(factors.__file__).read_bytes()).hexdigest()==PIN,'公式版本改变')
        state=(0,Decimal(0),None)
        with localcontext(factors._CONTEXT):
            for d in dates:
                b=ready(d)
                check(b['unit']=='USD' and b['basis']=='split','波动价格单位或复权口径待核')
                triple=[Decimal(str(b[k])) for k in ('high','low','close')]
                check(all(n.is_finite() and 0<n<10**18 for n in triple),'价格异常')
                state=factors._wilder(14,state,*triple)
            out['natr_pct']=format(100*state[1]/state[2],'.4f')
            out['last_close']=str(state[2])
            out['atr']=format(state[1],'.6f')
    except (ValueError,KeyError,TypeError,ArithmeticError,AttributeError,OSError) as e:
        out['issues'].append(str(e) if type(e)==ValueError and str(e).isascii()==False else '风险原件待核')
    return out

def describe(x):
    pct=x['natr_pct']
    volume=x['median_shares']
    a='NATR14 '+(pct+'%' if pct is not None else '未知')
    b='近20日成交股数中位数 '+(f"{volume:,.1f} 股，零成交 {x['zero_days']} 日" if volume is not None else '未知')
    return ' · '.join([a,b]+x['issues'])
