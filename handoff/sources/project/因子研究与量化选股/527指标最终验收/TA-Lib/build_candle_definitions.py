"""Build traceable candle definitions from the reviewed official source and live bindings."""
import csv
import hashlib
import json
from pathlib import Path
import re
from zipfile import ZipFile

import yaml

HERE = Path(__file__).resolve().parent
FACTORS = HERE.parents[1]
STAGE = FACTORS/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
SOURCE_CARDS = FACTORS/'资料整理/全量因子指标目录_2026-12-01/technical'
REF = FACTORS/'定义权威复核_2026-12-10'
COMMIT = '092329eef3c36a7d7894cede70d8c685e0673516'
ROOT = f'https://github.com/TA-Lib/ta-lib/blob/{COMMIT}/'
FIELDS = {'open':'开盘价','high':'最高价','low':'最低价','close':'收盘价'}


def read(path):
    return json.loads(path.read_text())


def sha(data):
    return hashlib.sha256(data).hexdigest()


def main():
    rebuilt_path = HERE/'蜡烛61_作者源码重编与已用库比对.json'
    rebuilt = read(rebuilt_path)
    integrated_path = HERE/'蜡烛61_本轮有界执行/artificial_outputs.json'
    integrated = read(integrated_path)
    cards = {r['id']:r for r in read(SOURCE_CARDS/'talib_catalog_all_v3.json')['records']}
    pseudo = read(SOURCE_CARDS/'pattern_rules_v4.json')
    catalog = read(STAGE/'D_REAL统一计算入口_v46/catalog.json')['records']
    rows = list(csv.DictReader((HERE/'蜡烛形态定义释义.tsv').open(), delimiter='\t'))
    definitions = {}
    with ZipFile(REF/'talib_official_pinned.zip') as archive:
        global_c = archive.read(f'ta-lib-{COMMIT}/src/ta_common/ta_global.c').decode()
        setting_def = {n:dict(range=r,lookback=int(w),factor=float(k)) for n,r,w,k in re.findall(r'\{ TA_(\w+), TA_RangeType_(\w+), (\d+), ([.\d]+) \}',global_c)}
        assert len(setting_def)==11
        for reviewed in rows:
            key = reviewed['指标']; sid = 'TALIB::'+key
            assert sid not in definitions
            actual = rebuilt['rows'][sid]; card = cards[sid]; route = catalog[sid]
            rel = f'ta_codegen/input/{key.lower()}/{key.lower()}'
            source_bytes = archive.read(f'ta-lib-{COMMIT}/{rel}.c')
            spec_bytes = archive.read(f'ta-lib-{COMMIT}/{rel}.yaml')
            source = source_bytes.decode(); spec = yaml.safe_load(spec_bytes)
            assert sha(source_bytes)==actual['source_C_sha256']
            assert sha(spec_bytes)==actual['source_yaml_sha256']
            assert spec['name']==key and spec['outputs'][0]['name']=='outInteger'
            assert card['formula_or_executable_rule']['definition_c'] in source
            values = list(map(int,reviewed['允许值'].split(',')))
            documented = set(map(int,re.findall(r'^\|\s*([+-]?\d+)\s*\|',card['output_values'],re.M)))
            assert set(values)==documented
            assert {int(k) for k in actual['counts_by_code']} <= documented
            assert {r['exact_rational_expected'] for r in actual['rare_nonzero_witnesses']} <= documented
            got = integrated['baseline'][sid]
            assert got['scalar_kind']=='integer' and got['raw'] in documented and got['status']=='VALID'
            if key in ('CDLHIKKAKE','CDLHIKKAKEMOD'):
                witness = [x for x in integrated['literal'] if x['row']['source_id']==sid and x['case']=='confirmation_cross']
                assert len(witness)==1 and witness[0]['row']['raw']==200
            used = actual['actual_field_dependencies']
            assert set(used).issubset(FIELDS) and got['project_version']==actual['effective_project_version']
            settings = {name:val for name,val in setting_def.items() if re.search(r'\b'+name+r'_(?:rangeType|avgPeriod|factor)\b',source)}
            parameter = ('穿透比例 '+str(actual['parameters']['optInPenetration'])+' 采用该函数官方默认值。'
                         if actual['parameters'] else '该函数没有可选数值参数。')
            settings_text = '采用 TA-Lib 官方默认蜡烛阈值。' if settings else '本形态未使用可调整的蜡烛阈值。'
            source_lines = source.splitlines()
            start = next(i for i, line in enumerate(source_lines, 1) if re.match(r'int\s+\w+_lookback\(',line))
            stop = max(i for i, line in enumerate(source_lines, 1) if line.strip()=='return TA_SUCCESS;')
            local_label = actual['local_output_id']
            field_text = '、'.join(FIELDS[f] for f in ('open','high','low','close') if f in used)
            type_note = f'官方输出为整数 <code>outInteger</code>，本地列名 <code>{local_label}</code> 同样按整数写入。'
            allowed = '、'.join(str(n) for n in values)
            note = (f'V1.2 定义验收。{parameter}{settings_text}首次有效输出至少需要 {actual["minimum_input_bars"]} 根日线。'
                    f'实际涉及{field_text}，使用相同拆股调整口径。日线齐备并到可用时间后才计入。'
                    f'历史不足或所需值明确缺失返回缺失，输入状态未知或晚到暂缓。{type_note}'
                    f'允许值为 {allowed}。0 表示本日没有该形态输出。{reviewed["符号含义"]}'
                    f'版本 <code>{actual["effective_project_version"]}</code>。[固定作者计算条件]({ROOT}{rel}.c#L{start}-L{stop})。')
            formulas = card['formula_or_executable_rule']
            definitions[sid] = {
                'source_id':sid,'name_zh':card['name_zh'],'purpose_and_trigger':reviewed['用途和主要触发条件'],
                'output_values':values,'sign_meaning':reviewed['符号含义'], 'parameters':actual['parameters'],
                'parameter_basis':'official function defaults','settings_used':settings,'first_output_bar_count':actual['minimum_input_bars'],
                'window_unit':'completed daily trading sessions','actual_price_fields':used,'price_unit':'split-adjusted USD per share on one snapshot basis',
                'known_missing':'NULL','unknown_quality_or_late':'HELD','official_source':f'{ROOT}{rel}.c#L{start}-L{stop}',
                'official_parameter_source':f'{ROOT}{rel}.yaml','official_settings_source':f'{ROOT}src/ta_common/ta_global.c',
                'formal_formula':'official fixed C predicates and exact comparisons at official_source',
                'original_doc_formula':formulas.get('formula_markdown'),
                'documented_pseudocode':pseudo.get(key,{}).get('rule'),
                'formula_source_sha256':actual['source_C_sha256'],'parameter_source_sha256':actual['source_yaml_sha256'],
                'effective_project_version':actual['effective_project_version'],'production_lane':actual['production_lane'],
                'author_output':'outInteger','actual_output':local_label,'actual_scalar_kind':'integer',
                'local_component_path':route['component_path'],
                'authority_status':'VERIFIED_WITH_PROJECT_CONVENTION' if key=='CDLRICKSHAWMAN' else 'VERIFIED_AUTHORITY_ALIGNED',
                'cloud_note':note,
            }
    assert set(definitions)==set(rebuilt['rows'])==set(integrated['baseline']) and len(definitions)==61
    data = {'definitions':dict(sorted(definitions.items())),'source_data':{'official_commit':COMMIT,'rebuild_receipt_sha256':sha(rebuilt_path.read_bytes()),'integrated_receipt_sha256':sha(integrated_path.read_bytes())},'full_history_run_started':False}
    (HERE/'蜡烛61_当前权威定义.json').write_text(json.dumps(data,ensure_ascii=False,indent=2)+'\n')
    print('Verified official output codes, executable predicates and published terminology for',len(definitions),'candles')


if __name__=='__main__':
    main()
