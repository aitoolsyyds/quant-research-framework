"""Check the four OSAP cash definitions, including selected archived input facts."""
from collections import defaultdict
from datetime import datetime
from decimal import Decimal
from fractions import Fraction as F
from hashlib import sha256
import json
from math import isclose
from pathlib import Path
import sys
from zipfile import ZipFile

HERE = Path(__file__).resolve().parent
FACTORS = HERE.parents[1]
AUTHORITY = FACTORS/'定义权威复核_2026-12-10'
STAGE = FACTORS/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
sys.path.insert(0,str(FACTORS/'因子定义修正'))
from current import calculate_corrected, cash_quality
from che_corrections_v1 import calculate as former_cash

PREFIX = 'OSAP:2026.10:'
COMMIT = '9f053398c4995651d822e90d81526d0644c6f3e5'
CASH = '作者 CHE 包含现金与短期投资。项目使用同一期已选年报的 cashneq＋investmentsc 重建。'
RATIO = '流动资产除以流动负债。流动资产明确缺失时，使用广义现金＋应收账款＋存货。流动负债明确缺失时使用应付账款。作者在变化率计算前将流动比率的 0/0 转为空值。'
RULES = {
    'salecash': ('以年度销售收入除以广义现金。',('revenue','cashneq','investmentsc')),
    'DelCOA': ('从流动资产减广义现金得到流动经营资产。当前与 12 个月前的差，除以两期总资产平均数。',('assetsc','cashneq','investmentsc','assets')),
    'currat': (RATIO,('assetsc','cashneq','investmentsc','receivables','inventory','liabilitiesc','payables')),
    'pchcurrat': (RATIO+'再以当前与 12 个月前的流动比率之差除以前值。作者将空值结果置 0，项目对变化率自身的非有限结果及无法核实的报表字段暂缓。',('assetsc','cashneq','investmentsc','receivables','inventory','liabilitiesc','payables')),
}


class Values:
    """Only explicitly selected values are read, no implicit zero or forward fill."""
    def __init__(self,current,previous=None):
        self.rows = {0:current,12:previous or {}}
        self.reads = []

    def value(self,field,lag=0):
        self.reads.append((field,lag))
        value = self.rows[lag][field]
        if isinstance(value,Exception):
            raise value
        return value


def check_case(name,current,prior=None,*,known_failure=None,expected=None):
    ctx = Values(current,prior)
    try:
        value = calculate_corrected(PREFIX+name,ctx)['raw']
    except ValueError as e:
        assert known_failure==str(e),(name,known_failure,str(e))
        return dict(reason=str(e),reads=ctx.reads)
    assert known_failure is None and value==expected,(name,known_failure,value,expected)
    return dict(expected=str(expected),actual=float(value),reads=ctx.reads)


def main():
    cards = {r['source_id']:r for r in json.loads((FACTORS/'资料整理/全量因子指标目录_2026-12-01/osap/osap_331_source_cards_v1.0.0.json').read_text())}
    registered = json.loads((STAGE/'D_REAL统一计算入口_v46/catalog.json').read_text())['records']
    source_facts = AUTHORITY/'现金映射15项_真实财报有界核验.json'
    actual = {r['source_id']:r for r in json.loads(source_facts.read_text())['results']}
    report = {}
    with ZipFile(AUTHORITY/'osap_official_pinned.zip') as archive:
        for name,(formula,fields) in RULES.items():
            sid = PREFIX+name
            card = cards[sid]
            source = card['sources']['implementation']
            root = 'CrossSection-'+COMMIT+'/'
            source_name = root+source['local_path'].split(root,1)[1]
            source_body = archive.read(source_name)
            assert source['commit']==COMMIT and sha256(source_body).hexdigest()==source['sha256']
            if name in {'currat','pchcurrat'}:
                assert b'fill_nan(None)' in source_body
                assert source_body.index(b'fill_nan(None)')<source_body.index(b".alias('pchcurrat')")
                assert b"pl.when(pl.col('pchcurrat').is_null())" in source_body
            records = defaultdict(dict)
            for f in actual[sid]['used_new']:
                records[f['reportperiod']][f['field']] = Decimal(f['value'])
            periods = sorted(records,reverse=True)
            assert len(periods)==(2 if name in ('DelCOA','pchcurrat') else 1)
            archived = Values(records[periods[0]],records[periods[1]] if len(periods)==2 else None)
            verified = calculate_corrected(sid,archived)
            assert isclose(float(verified['raw']),actual[sid]['corrected'],rel_tol=1e-12)
            if sid in cash_quality.SOURCES:
                assert verified['project_version']==cash_quality.VERSION
                assert verified['raw']==former_cash(sid,archived)
            edge = {}
            if name=='salecash':
                edge['published_zero_investment_is_valid'] = check_case(name,dict(revenue=120,cashneq=20,investmentsc=0),expected=6)
                edge['known_no_short_term_investment_fact'] = check_case(name,dict(revenue=120,cashneq=20,investmentsc=None),known_failure='MISSING_BROAD_CASH_COMPONENT')
                edge['zero_broad_cash'] = check_case(name,dict(revenue=120,cashneq=0,investmentsc=0),known_failure='HELD_UNBOUND_SOURCE_ZERO_DIVISION')
            elif name=='DelCOA':
                prev = dict(assetsc=100,cashneq=5,investmentsc=3,assets=170)
                edge['missing_current_assets'] = check_case(name,dict(assetsc=None,cashneq=10,investmentsc=2,assets=200),prev,known_failure='SOURCE_DEFINED_NULL')
                edge['missing_previous_total_assets'] = check_case(name,dict(assetsc=120,cashneq=10,investmentsc=2,assets=200),dict(prev,assets=None),known_failure='SOURCE_DEFINED_NULL')
                edge['two_cash_periods'] = check_case(name,dict(assetsc=120,cashneq=10,investmentsc=2,assets=200),prev,expected=F(16,185))
                edge['late_fact'] = check_case(name,dict(assetsc=ValueError('FUTURE_FACT')),prev,known_failure='FUTURE_FACT')
            elif name=='currat':
                edge['substitutions'] = check_case(name,dict(assetsc=None,cashneq=10,investmentsc=20,receivables=25,inventory=45,liabilitiesc=None,payables=40),expected=F(5,2))
                edge['zero_over_zero_is_known_null_before_change'] = check_case(name,dict(assetsc=0,liabilitiesc=0),known_failure='SOURCE_DEFINED_NULL')
                edge['nonzero_over_zero'] = check_case(name,dict(assetsc=50,liabilitiesc=0),known_failure='HELD_SOURCE_NONFINITE')
            else:
                prev = dict(assetsc=100,liabilitiesc=50)
                edge['two_periods'] = check_case(name,dict(assetsc=120,liabilitiesc=40),prev,expected=F(1,2))
                edge['author_fill_for_known_missing_ratio'] = check_case(name,dict(assetsc=100,liabilitiesc=None,payables=None),prev,expected=0)
                edge['ratio_zero_over_zero_converted_before_change'] = check_case(name,dict(assetsc=0,liabilitiesc=0),prev,expected=0)
                edge['previous_ratio_zero'] = check_case(name,dict(assetsc=100,liabilitiesc=50),dict(assetsc=0,liabilitiesc=50),known_failure='HELD_SOURCE_NONFINITE')
                edge['unknown_rejected'] = check_case(name,dict(assetsc=120,liabilitiesc=ValueError('UNVERIFIED_FILING_FIELD')),prev,known_failure='UNVERIFIED_FILING_FIELD')
            v = verified['project_version']
            fiscal = '项目使用已知年报和项目可用时点。所有加减项先使用同币种同尺度的财务字段。'
            if name=='DelCOA':
                fiscal += '总资产或流动资产已知缺失时返回明确缺失状态。'
            note = f'V1.2 定义验收。{formula} {CASH} {fiscal} 输出为无量纲比值。版本 <code>{v}</code>。[作者源码]({source["url"]})。'
            report[sid] = dict(purpose=card['use_and_applicability']['purpose'],formula=formula,author=source['url'],author_source_sha256=source['sha256'],
                field_roles={f'sharadar.{f}':'年度同币种事实' for f in fields},route_version=v,output_unit='无量纲比值',
                current_entry='因子定义修正/current.py:calculate_corrected',source_to_local_output=[{'project':registered[sid]['components'][0],'scalar_type':'real'}],
                earlier_bounded_facts_receipt=dict(filename=source_facts.name,sha256=sha256(source_facts.read_bytes()).hexdigest(),periods=periods),
                checks=[dict(expected=actual[sid]['corrected'],actual=[float(verified['raw'])])],boundary=edge,
                status='VERIFIED_WITH_PROJECT_CONVENTION',cloud_note=note)
    (HERE/'现金定义4_当前权威定义.json').write_text(json.dumps(
        dict(definitions=report,full_history_run_started=False),ensure_ascii=False,indent=2)+'\n')


if __name__=='__main__':
    main()
