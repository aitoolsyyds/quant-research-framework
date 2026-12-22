"""Pure research-only comparison for prequalified, independently pinned packets."""
from decimal import Decimal,Context,localcontext
import clocks,share_units
from datetime import datetime
import json
from hashlib import sha256
from zoneinfo import ZoneInfo
from domains.quant.ranking import _percentiles
from domains.portal.research_watch_v3 import BOARDS
NY=ZoneInfo('America/New_York')
def digest(data):
    return sha256(data).hexdigest()

import formula
from formula import RULES
LABELS={'month_1':'前 1 月月末复权价','month_12':'前 12 月月末复权价','gross_profit':'年报毛利',
        'assets':'总资产','close':'观察日复权价','close_10':'10 个交易日前复权价'}
def canon(packet):
    return json.dumps(packet,sort_keys=True,allow_nan=False,separators=(',',':')).encode()

def require(test, reason):
    if not test:
        raise ValueError(reason)

def when(value):
    t=datetime.fromisoformat(value)
    require(t.tzinfo is not None,'缺时区')
    return t.astimezone(NY)

def check_window(row,expected,cut,a,b):
    observations=row['window']
    require(type(observations) is list and len(observations)==len(expected),'历史窗口缺件')
    for item,(day,close) in zip(observations,expected.items()):
        require(set(item)==set('id day public received available adjusted volume volume_unit version unit action_status'.split()),'历史字段不符')
        require(item['id']==row['id'] and item['day']==day,'历史身份或交易日冲突')
        require(item['unit']==row['unit'] and item['version']==row['version'] and
                item['action_status']=='verified','历史单位、版本或公司行动待核')
        public,received,available=(when(item[k]) for k in ('public','received','available'))
        require(close<=public<=received<=available<=cut,'历史未到件或提前可见')
        require(item['volume_unit']==share_units.ADJUSTED,'成交股数口径不符')
        require(share_units.shares(item['volume'],item['volume_unit'])>0,'零成交待核')
        px=Decimal(str(item['adjusted']))
        require(px.is_finite() and px>0,'价格待核')
    require(Decimal(str(observations[0]['adjusted']))==Decimal(str(row[b])) and
            Decimal(str(observations[-1]['adjusted']))==Decimal(str(row[a])),'首尾值错配')

def check_filing(row,cut):
    filing=row['filing']
    require(set(filing)==set('id period_end reported received available accession revision basis currency gross_profit assets'.split()),'财报字段不符')
    require(filing['id']==row['id'] and filing['basis']=='annual' and filing['currency']=='USD'
            and filing['accession'] and filing['revision']==row['version'],'财报身份、期间或版本冲突')
    report,received,available=(when(filing[k]) for k in ('reported','received','available'))
    require(datetime.strptime(filing['period_end'],'%Y-%m-%d').date()<=report.date()
            and report<=received<=available<=cut,'财报收件晚于截止')
    require(filing['gross_profit']==row['gross_profit'] and filing['assets']==row['assets'],'财报数值错配')

def membership(row,cut,snapshot):
    event=row['membership']
    require(set(event)==set('id ticker market type start until status public received available snapshot source'.split()),'资格证据缺失')
    require(all(event[k]==row[k] for k in ('id','ticker','market','type')),'资格身份或股类冲突')
    require(event['snapshot']==snapshot and type(event['source']) is str and event['source'].strip(),'资格来源或版本待核')
    require(event['status']=='active','退市、转板或状态待核')
    require(when(event['start'])<=cut<when(event['until']),'资格已结束或尚未生效')
    public,received,available=(when(event[k]) for k in ('public','received','available'))
    require(public<=received<=available<=cut,'资格尚不可用或时间倒置')
    return available

def rank(packet, rule, receipt, now, held=()):
    """Only internal fixtures. No route to current display or trading."""
    if not isinstance(receipt,dict) or receipt.get('purpose')!='fixture':
        return dict(status='撤回或改件',rows=[],hold={k:'待核' for k in held},current=False)
    return _evaluate(packet,rule,receipt,now,held)

def _evaluate(packet,rule,receipt,now,held):
    """Shared arithmetic. Historical callers must first validate both independent releases."""
    with localcontext(Context(prec=34)):
        return _screen(packet,rule,receipt,now,held)

def _screen(packet,rule,receipt,now,held):
    pending={k:'待核' for k in held}
    def stop(reason):
        return dict(status=reason,rows=[],hold=pending,current=False)
    try:
        require(set(packet)==set('line snapshot observed first last cutoff signal action expires ids rows'.split()),'输入范围不符')
        line=packet['line']
        require(rule in BOARDS[line] and rule in RULES,'未登记方法')
        require(receipt['purpose'] in ('fixture','historical_research') and receipt['enabled'] is True and
                receipt['sha256']==digest(canon(packet)) and receipt['rule']==rule,'撤回或改件')
        plan=formula.config(rule,receipt.get("top_k",20))
        limit=plan["top_k"]
        expected=clocks.verify(packet,rule)
        cut,signal,action,end=[when(packet[k]) for k in ('cutoff','signal','action','expires')]
        require(cut<=signal<action<=end and signal<=when(now)<end,'时钟错误或过期')
        ids=packet['ids']
        require(type(ids) is list and all(type(i) is str and i.strip()==i and i for i in ids),'无效身份')
        rows={r['id']:r for r in packet['rows']}
        require(len(rows)==len(packet['rows'])==len(ids)==len(set(ids)) and set(ids)==set(rows),'缺键或重复')
        a,b,offset,direction,unit=RULES[rule]
        tickers=[r['ticker'].strip().upper() for r in rows.values()]
        require(len(set(tickers))==len(tickers) and all(tickers),'代码冲突')
        values={}
        rejected={}
        for sid,r in rows.items():
            require(set(r)==set('id ticker market type qualified received public risk liquidity issues unit version membership'.split())|{a,b,'window' if expected else 'filing'},'字段范围不符')
            if (r['market']!='XNAS' or r['type']!='common' or r['qualified'] is not True or r['issues']
                or not r['version'] or r['unit']!=unit or not when(r['public'])<=when(r['received'])<=cut):
                rejected[sid]='资格、版本、单位、时点或权益待核'
                continue
            if r[a] is None or r[b] is None:
                rejected[sid]='关键值缺失'
                continue
            try:
                membership(r,cut,packet['snapshot'])
                if expected:check_window(r,expected,cut,a,b)
                else:check_filing(r,cut)
            except (TypeError,KeyError,ValueError,ArithmeticError) as issue:
                rejected[sid]=str(issue)
                continue
            raw=formula.evaluate(rule,{a:r[a],b:r[b]},r['unit'],plan['basis'])
            values[sid]=raw if direction==1 else raw.copy_negate()
        if rejected:
            return dict(status='应有池关键证据不齐，暂停排名',rows=[],hold=pending,
                        pool=len(ids),scored=len(values),rejected=rejected,current=False)
        pct=_percentiles(values,list(values))
        order=sorted(values,key=lambda sid:(values[sid].copy_negate(),sid))
        result=[]
        decisions={}
        boundary=order[limit-1] if len(order)>=limit else None
        tied=boundary is not None and len(order)>limit and values[boundary]==values[order[limit]]
        for i,sid in enumerate(order,1):
            if i>limit and sid not in pending:continue
            r=rows[sid]
            evidence_time=max((when(x['available']) for x in r['window']),default=None) if expected else when(r['filing']['available'])
            latest=max(evidence_time,when(r['membership']['available']),when(r['received']),when(r['public']))
            explanation=f"{LABELS[a]} {r[a]} ÷ {LABELS[b]} {r[b]}"+(' − 1' if offset else '')
            detail=dict(rank=i,id=sid,ticker=r['ticker'],score=str(pct[sid]),raw=str(values[sid] if direction==1 else values[sid].copy_negate()),
                reason=f"{BOARDS[line][rule]} · {explanation} = {direction*values[sid]:.2%} · {'低值优先' if direction<0 else '高值优先'}",
                available_at=latest.isoformat(),evidence=digest(canon(r)),source_version=r['version'],
                window_length=len(expected),risk='NATR14 未知 · 流动性未知')
            if i<=limit:result.append(detail)
            if sid in pending:
                tie=tied and values[sid]==values[boundary]
                reason=f'同池第 {i} / {len(order)} 名，名额 {limit}'
                if tie:reason+='，边界同分，按永久编号升序'
                decisions[sid]=dict(rank=i,score=detail['score'],raw=detail['raw'],reason=reason,
                    formula=detail['reason'],available_at=detail['available_at'],evidence=detail['evidence'],
                    tied_at_limit=tie,cutoff=packet['cutoff'],signal=packet['signal'],expires=packet['expires'])
        for sid in pending.keys()-decisions.keys():
            decisions[sid]=dict(rank=None,reason='未能与本期可评分池的永久编号匹配，无法判断是否落榜')
        hold={sid:('待核' if sid not in values else
              f'续持 · 仍在前{limit}' if sid in order[:limit] else f'退出 · 已落出前{limit}') for sid in pending}
        label='隔离样例' if receipt['purpose']=='fixture' else '历史研究候选 · 未独立验效'
        return dict(status=label if result else '无候选',configuration=plan,version=digest(canon([receipt,plan,'v3.5',clocks.PIN,packet['snapshot']])),
                    pool=len(ids),scored=len(values),rows=result,rejected=rejected,hold=hold,hold_evidence=decisions,current=False)
    except (ArithmeticError,TypeError,ValueError,KeyError,AttributeError) as exc:
        return stop(str(exc))
