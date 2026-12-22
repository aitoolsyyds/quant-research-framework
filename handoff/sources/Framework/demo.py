"""Deterministic fictitious IDs only, never accept user-provided stock/position data."""
from availability import outcome
from clocks import window, schedule, local, timedelta
from rules import RULES, BOARDS, rank, digest, canon
def attach_fixture(packet,rule):
    """Known, synthetic vintage for interactive examples, never a fallback for a received packet."""
    from clocks import inputs
    a,b,offset,direction,unit=RULES[rule]
    dates=inputs(packet,schedule()) if offset else {}
    for row in packet['rows']:
        row['membership']=dict(id=row['id'],ticker=row['ticker'],market=row['market'],type=row['type'],
            start='2018-01-01T00:00:00-05:00',until='2020-01-01T00:00:00-05:00',status='active',
            public=row['public'],received=row['received'],available=row['received'],
            source='synthetic-membership-'+row['id'],snapshot=packet['snapshot'])
        if dates:
            row['window']=[dict(id=row['id'],day=day,public=t.isoformat(),received=t.isoformat(),available=t.isoformat(),
                           adjusted=row[a] if day==packet['last'] else row[b],volume='1000',volume_unit='split_adjusted_shares',
                           version=row['version'],unit=unit,action_status='verified') for day,t in dates.items()]
        else:
            t='2019-03-15T12:00:00-04:00'
            row['filing']=dict(id=row['id'],period_end='2018-12-31',reported=t,received=t,available=t,
                            accession='EXAMPLE-'+row['id'],revision=row['version'],basis='annual',currency='USD',
                            gross_profit=row[a],assets=row[b])
    return packet

def example(rule,case):
    a,b,offset,direction,unit=RULES[rule]
    line='long' if rule in BOARDS['long'] else 'short'
    clock=window(line,'2019-04-30' if line=='long' else '2019-07-02',schedule())
    cut=clock['cutoff']
    now=(local(cut)+timedelta(minutes=2)).isoformat()
    ids=['样例%02d'%n for n in range(1,23)] if case!='empty' else []
    rows=[dict(id=s,ticker=s,market='XNAS',type='common',qualified=True,received=cut,public=cut,
          risk=None,liquidity=None,issues=[],unit=unit,version='fixture1',
          **{a:100+(i*7%23),b:100 if offset else 500}) for i,s in enumerate(ids)]
    packet=dict(line=line,snapshot='fixture2',ids=ids,rows=rows,**{k:v for k,v in clock.items() if k!='end'},expires=clock['end'])
    attach_fixture(packet,rule)
    if case=="missing":rows[0][a]=None
    if case=='late':rows[0]['received']=now
    if case=='ineligible':
        for row in rows:row['type']=row['membership']['type']='ETF'
    receipt=dict(purpose='fixture',enabled=case!='withdraw',sha256=digest(canon(packet)),rule=rule)
    if case=='changed':rows[0][a]=999
    result=rank(packet,rule,receipt,packet['expires'] if case=='expired' else now,ids)
    state=outcome(packet,receipt,packet['expires'] if case=='expired' else now,result)
    result['availability']=state
    labels={'late':'锁定后才收件，不能回填','ineligible':'全部不符合普通股范围','withdrawn':'规则已撤回','expired':'版本已过期','changed':'原件已改变，需复核','empty':'观察池为空'}
    result['status']=labels.get(state['selection'],result['status'])
    result.update(example=True,rule=BOARDS[line][rule],clock=clock,signal=packet['signal'],cutoff=cut)
    import continuity
    result['follow']=continuity.fixture(rule,packet,result,packet['expires'] if case=='expired' else now,attach_fixture)
    if result["rows"]:attach_risk(result,packet,case)
    return result

def attach_risk(result,packet,case="normal"):
    """Synthetic split-adjusted HLC and daily share volume, independently bound."""
    import risk_window as risk
    cal=schedule()
    days=risk.axis(cal,packet['observed'])
    by_id={row['id']:row for row in packet['rows']}
    receipt=dict(scope='fixture-risk',enabled=True,version=risk.VERSION,snapshot=packet['snapshot'],
                 observed=packet['observed'],pins={})
    for item in result['rows']:
        sid=item['id']
        row=dict(by_id[sid])
        width=1+int(sid[-2:])%4
        closes={bar['day']:bar['adjusted'] for bar in row.get('window',[])}
        row['risk']=[]
        for i,d in enumerate(days):
            t=cal[d][1].isoformat()
            c=closes.get(d,100)
            row['risk'].append(dict(id=sid,day=d,public=t,received=t,available=t,version=row['version'],
                unit='USD',basis='split',rights='fixture',action='verified',high=c+width,low=c-width,close=c,
                shares=1000 if d in closes else 1000+i*width))
        if case=='risk_gap':
            if item['rank']==1:row['risk'].pop(1)
            if item['rank']==2:row['risk'][-1]['shares']=None
            if item['rank']==3:row['risk'][-1]['action']='unresolved'
        receipt['pins'][sid]=risk.key(row['risk'])
        diagnostic=risk.inspect_row(row,packet,cal,receipt)
        item['risk_detail']=diagnostic
        item['risk']=risk.describe(diagnostic)
    result['risk_version']=risk.key(receipt)
