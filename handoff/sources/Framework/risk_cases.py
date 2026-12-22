"""Finite synthetic counterexamples for the separately reviewed C03 display path."""
from unittest.mock import patch
from pathlib import Path
import historical_risk as hr,clocks,receipt as r

def exercise(h,p,review,good,write,put,read,stopped):
    assert not hr.APPROVED
    first=good['rows'][0]
    sid=first['id']
    row=next(v for v in p['rows'] if v['id']==sid)
    prices={v['day']:v['adjusted'] for v in row.get('window',[]) if p['line']=='short'}
    refs={k:put('Data/risk-'+k,k.encode()) for k in ('rights','pointer','counter')}
    origin=put('Data/risk-original',b'synthetic daily')
    cal=clocks.schedule()
    bars=[]
    for day in hr.risk.axis(cal,p['observed']):
        t=cal[day][1].isoformat()
        c=prices.get(day,100)
        bars.append(dict(id=sid,day=day,version='synthetic',source=origin['sha256'],public=t,received=t,available=t,
            unit='USD',basis='split',open=str(c),high=str(c+2),low=str(c-2),close=str(c),
            volume='1000',volume_unit=hr.units.ADJUSTED,action='verified'))
    pin=write(review)
    doc=dict(review=pin,owner=first['evidence'],purpose='historical_risk_display',formula=hr.risk.VERSION,
             originals=[origin],bars=bars,**refs,**{k:review[k] for k in ('from','until')})
    with patch.object(hr,'APPROVED',{}):
        def test(**delta):
            hr.APPROVED[pin,sid]=write(dict(doc,**delta))
            result=read()
            if result['rows']:
                assert result['rows'][1:]==good['rows'][1:]
                assert all(result['rows'][0][k]==v for k,v in first.items() if k!='risk')
                assert result['version']==good['version'] and not result['current']
            return result
        normal=test()
        import approval_cases
        expiry='2098-01-01T00:00:00Z'
        restricted=test(until=expiry)
        approval_cases.exercise(lambda:h.screen(p['line'],review['rule']),restricted,hr.APPROVED,(pin,sid),h,expiry)
        assert test()==normal
        sample=normal['rows'][0]
        assert '1000 股' in sample['risk'] and '%' in sample['risk'] and '公司行动已核' in sample['risk']
        if not prices:assert '4.0000%' in sample['risk']
        for k,v in [('purpose','diagnostic'),('formula','other'),('owner','other'),('review','other'),('until',review['from'])]:
            assert test(**{k:v})==good
        def last(**changes):return test(bars=bars[:-1]+[dict(bars[-1],**changes)])
        for k,v in [('id','other'),('source','other'),('available',p['action']),('public',p['action']),('day',bars[0]['day'])]:
            assert last(**{k:v})==good
        for altered in [test(bars=bars[1:]),last(low='500'),last(open=None),last(basis='raw')]:
            msg=altered['rows'][0]['risk']
            assert 'NATR14 未知' in msg and '1000 股' in msg
        for altered in [last(volume=None),last(volume_unit='unadjusted_shares')]:
            msg=altered['rows'][0]['risk']
            assert '中位数未知' in msg and '%' in msg
        if prices:
            stopped(last(close='99'))
            stopped(last(action='unknown'))
            stopped(last(volume='0'))
        else:
            assert last(action='unknown')['rows'][0]['risk']==hr.UNKNOWN
            assert '零成交 1 日' in last(volume='0')['rows'][0]['risk']
        for ref in [origin,*refs.values()]:
            path=r.ROOT/ref['path']
            raw=path.read_bytes()
            path.write_bytes(b'withdrawn')
            assert test()==good
            path.write_bytes(raw)
            assert test()==normal
        return normal
