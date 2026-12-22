"""Verify observed official differences and intentional project boundary behavior."""
from decimal import Decimal, localcontext
import json
from math import isclose
from pathlib import Path
import sys

from check_qlib import HERE, RUNTIME, FACTORS, load_module

sys.path.insert(0, str(FACTORS / '因子定义修正'))
from qlib_extrema_v1 import calculate_current_extrema


def high_precision_wvma(older_to_newer):
    with localcontext() as ctx:
        ctx.prec = 90
        values = [(abs(Decimal(current) / Decimal(previous) - 1) * Decimal(volume))
                  for previous, current, volume in older_to_newer]
        mean = sum(values) / len(values)
        std = (sum((value - mean) ** 2 for value in values) / (len(values) - 1)).sqrt()
        return float(std / (mean + Decimal(1e-12)))


def main():
    local = load_module('audit_project_component', RUNTIME / 'component.py')
    fixtures = load_module('audit_fixtures', RUNTIME / 'fixtures.py')
    baseline = json.loads((HERE / 'Qlib42_实际路由与官方算子对照.json').read_text())
    tested = []
    for row in baseline['rows']:
        sid = row['source_id']
        if sid == 'QLIB::WVMA':
            for compare in row['comparison']:
                if compare['profile'] != 'nearly_constant':
                    continue
                end = compare['endpoint']
                closes = {i: 100. + (i % 7) * 2e-12 for i in range(end-5, end+1)}
                expected = high_precision_wvma((closes[i-1], closes[i], 1000. + (i % 5)*1e-7) for i in range(end-4, end+1))
                assert isclose(expected, compare['local'], rel_tol=1e-12, abs_tol=1e-13)
                tested.append({'source_id':sid,'profile':compare['profile'],'expected':expected,'local':compare['local'],'official_float':compare['authority']})
        if sid not in ('QLIB::IMAX', 'QLIB::IMIN', 'QLIB::IMXD'):
            continue
        for profile in ('normal', 'missing', 'future', 'ties', 'short_history'):
            fixture = fixtures.fixture(5)
            q = dict(fixture['schedules'][-1]);t = q['index']; p = fixture['ids'][0]
            if profile == 'short_history':
                t = 2; q.update(index=t, period_id='201501', signal_at=fixture['calendar'][t]['ready_at'])
            if profile in ('missing','future'):
                field = 'low' if sid.endswith('IMIN') else 'high'
                rowdata = fixtures.cell(fixture,p,t-1,field)
                if profile == 'missing':
                    rowdata.update(value=None,state='SOURCE_NULL')
                else:
                    rowdata['available_at'] = '2030-01-01T00:00:00Z'
            elif profile == 'ties':
                for i in range(t-4,t+1):
                    fixtures.cell(fixture,p,i,'high')['value'] = 120.
                    fixtures.cell(fixture,p,i,'low')['value'] = 80.
            ctx = local.Context(fixture);ctx.reset(p,q)
            actual = calculate_current_extrema(sid,ctx)
            if profile == 'normal':
                expected, = [x['authority'] for x in row['comparison'] if x['profile']=='regular' and x['security']==p and x['endpoint']==t]
            elif profile == 'ties':
                expected = 0. if sid.endswith('IMXD') else 0.2
            else:
                expected = None
            assert actual['raw'] == expected, (sid,profile,actual,expected)
            if profile == 'future':
                assert ctx.held and ctx.held[0].startswith('DEPENDENCY_CLOCK_REJECT:')
            tested.append({'source_id':sid,'profile':profile,'expected':expected,'actual':actual,'context_held':ctx.held})
    assert len(tested) == 19
    (HERE/'Qlib4_差异复核结果.json').write_text(json.dumps(tested,ensure_ascii=False,indent=2)+'\n')
    print('Verified 15 extrema cases and 4 independent high-precision WVMA comparisons')


if __name__ == '__main__':
    main()
