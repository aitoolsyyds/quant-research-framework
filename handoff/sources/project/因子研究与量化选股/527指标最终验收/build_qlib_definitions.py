"""Bind the reviewed definitions to official expressions, current code and declared data roles."""
import csv
import hashlib
import json
import re
from fractions import Fraction
from math import isclose
from pathlib import Path
from zipfile import ZipFile

from check_qlib import HERE, SOURCE, ARCHIVE, STAGE, RUNTIME, CATALOG, load_module


def load(path):
    return json.loads(path.read_text())


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def check_ols(local, fixtures, routes):
    # A separate exact normal-equations reference keeps empty transaction
    # slots in x, tests a tight price grid, and evaluates the actual route.
    checks = []
    for name, last_five in {
        'nonlinear': [100., 101., 100.5, 105., 106.],
        'missing_middle': [100., 101., None, 105., 106.],
        'large_price_offset': [1e12, 1e12+1, 1e12+2, 1e12+5, 1e12+7],
        'constant': [100.] * 5,
        'below_rsquare_std_floor': [100., 100.000001, 100.000002, 100., 100.000003],
    }.items():
        data = fixtures.fixture(1)
        q = data['schedules'][-1]
        data['schedules'] = [q]
        p = data['ids'][0]
        for idx, value in enumerate(last_five, q['index'] - 4):
            cell = fixtures.cell(data, p, idx, 'close')
            cell.update(value=value, state='VALID' if value is not None else 'SOURCE_NULL')
        x, y = zip(*((Fraction(i), Fraction(v)) for i,v in enumerate(last_five) if v is not None))
        mx, my = sum(x)/len(x), sum(y)/len(y)
        xx = sum((a-mx)**2 for a in x)
        yy = sum((b-my)**2 for b in y)
        xy = sum((a-mx)*(b-my) for a,b in zip(x,y))
        slope = xy/xx
        pred = my + slope * (4-mx)
        expected = {
            'BETA': float(slope / y[-1]),
            'RESI': float((y[-1] - pred) / y[-1]),
            'RSQR': float(xy*xy/(xx*yy)) if yy/(len(x)-1) > Fraction('0.00002')**2 else None,
        }
        for key, reference in expected.items():
            sid = 'QLIB::'+key
            ctx = local.Context(data)
            ctx.reset(p,q)
            row, = local.evaluate(routes[sid],ctx)
            actual = row['raw']
            assert (actual is reference if None in (actual,reference) else isclose(actual,reference,rel_tol=1e-7,abs_tol=2e-15)),(name,key,actual,reference)
            checks.append({'source_id':sid,'case':name,'actual':actual,'independent':reference})
    return checks


def main():
    local = load_module('audit_component_current', RUNTIME/'component.py')
    fixtures = load_module('audit_fixtures_current', RUNTIME/'fixtures.py')
    definitions = load(CATALOG)['records']
    plan_path = STAGE/'C_REAL价格265共享接入_v44/plan.json'
    real = load(plan_path)['records']
    bridge_path = plan_path.with_name('bridge.py')
    official = load(HERE.parent/'定义权威复核_2026-12-10/qlib_exact_expression_check.json')
    receipt = {r['source_id']:r for r in load(HERE/'Qlib42_实际路由与官方算子对照.json')['rows']}
    resolved = load(HERE/'Qlib4_差异复核结果.json')
    corrected_path = HERE.parent/'因子定义修正/qlib_extrema_v1.py'
    significant = {'IMAX','IMIN','IMXD','WVMA','RSQR'}
    col_url = 'https://github.com/microsoft/qlib/blob/54355232463878d2eebb91fe0ee5fa7fa1f5976c/qlib/contrib/data/loader.py'
    common = '只使用评分时点已可用的日线。价格统一使用同一拆股调整基准，成交量按项目对应单位保留。'
    chinese_fields = {'open':'拆股调整开盘价','high':'拆股调整最高价','low':'拆股调整最低价','close':'拆股调整收盘价','volume':'拆股调整成交股数'}
    definitions_source = list(csv.DictReader((HERE/'Qlib定义释义.tsv').open(), delimiter='\t'))
    assert len(definitions_source) == 42
    with ZipFile(ARCHIVE) as zipfile:
        name, = (n for n in zipfile.namelist() if n.endswith('/qlib/contrib/data/loader.py'))
        assert hashlib.sha256(zipfile.read(name)).hexdigest() == official['official_loader_sha256']
    output = {}
    for interpretation in definitions_source:
        label = interpretation['指标']
        sid = 'QLIB::'+label
        comparison = receipt[sid]
        current = definitions[sid]
        route = local.ROUTES[sid]
        binding = real[sid]
        params = current['parameters']
        expression = comparison['expression']
        assert params == route['parameters'] == binding['parameters']
        assert binding['selected_route_id'] == route['route_id'] == comparison['local_route']
        assert comparison['selected_column'] == params['column'] and params['formula'] == expression
        assert params['parameter'] in (None, 5, 59)
        expected_fields = set(re.findall(r'\$([a-z]+)', expression))
        assert set(binding['fields']) == {'stocks.'+f for f in expected_fields}
        assert {r['input'] for r in current['field_role_contract']} == expected_fields
        offsets = {field:sorted(99-i for i in slots) for field,slots in local.qdeps(expression,99).items()}
        assert set(offsets) == expected_fields and min(min(v) for v in offsets.values()) >= 0
        convention = label in significant
        version = 'QLIB_ARGEXTREMA_COMPLETE_VALID_WINDOW_v1' if label in ('IMAX','IMIN','IMXD') else comparison['local_version']
        observed_diffs = [x for x in comparison['comparison'] if not x['match']]
        assert not observed_diffs or all(x['profile'] == ('nearly_constant' if label=='WVMA' else 'short_history') for x in observed_diffs)
        if observed_diffs:
            assert any(x['source_id']==sid for x in resolved)
        lo, hi = interpretation['源代码起止行'].split('-')
        convention_text = '项目约定' if convention else '权威定义一致'
        parameter_text = ('公式自身使用当日数据，作者未提供可调窗口。' if params['parameter'] is None else
                          '59 个交易时段为项目所选 Alpha360 官方列的滞后参数。' if params['parameter'] == 59 else
                          '5 个交易时段为项目从 Alpha158 官方窗口中选定的版本。')
        details = {
            'source_id':sid, 'purpose':interpretation['用途'], 'formula':expression,
            'parameters':params, 'parameter_basis':parameter_text, 'fields':sorted(expected_fields),
            'input_mapping':{field:chinese_fields[field] for field in sorted(expected_fields)},
            'point_in_time':common, 'relative_session_offsets':offsets, 'boundary':interpretation['边界'],
            'author_source':f'{col_url}#L{lo}-L{hi}', 'project_version':version,
            'authority_status':'VERIFIED_WITH_PROJECT_CONVENTION' if convention else 'VERIFIED_AUTHORITY_ALIGNED',
            'quality_contract':'unknown/invalid clock held; known missing handled by the reviewed formula',
            'local_route_id':route['route_id'],
            'previous_production_version_preserved':version!=comparison['local_version'],
        }
        if label in ('IMAX','IMIN','IMXD'):
            details['corrected_callable'] = f'{corrected_path}:calculate_current_extrema'
            details['corrected_sha256'] = digest(corrected_path)
        details['cloud_note'] = (
            f'V1.2 定义验收（{convention_text}）。项目列 <code>{params["column"]}</code>，{parameter_text}'
            f'公式 <code>{expression}</code>。用途为{details["purpose"]}字段为'+ '、'.join(chinese_fields[field] for field in sorted(expected_fields))+'。'+common+
            details['boundary']+f' 当前版本 <code>{version}</code>。[作者表达式]({details["author_source"]})。'
        )
        assert sid not in output
        output[sid] = details
    assert set(output)==set(receipt)
    ols = check_ols(local, fixtures, local.ROUTES)
    metadata = {
        'definitions':output, 'independent_regression_checks':ols,
        'hashes':{'official_ops':digest(SOURCE),'bridge_plan':digest(plan_path),'bridge_code':digest(bridge_path),'frozen_catalog':digest(CATALOG)},
        'verification':'42 exact column, expression, effective parameter and data binding checks; 588 bounded comparisons, issue follow-up and 15 independent regression checks',
        'historical_computation_started':False,
    }
    (HERE/'Qlib42_当前权威定义.json').write_text(json.dumps(metadata,ensure_ascii=False,indent=2)+'\n')
    print(f'{len(output)} Qlib definitions and {len(ols)} independent regression checks verified')


if __name__=='__main__':
    main()
