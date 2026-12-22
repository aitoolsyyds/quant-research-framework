"""Pin actual public source statements, not only abbreviated catalogue formulas."""
import hashlib
import json
import sys
from pathlib import Path
sys.dont_write_bytecode = True
P = Path(__file__).resolve().parent
ROOT = Path.cwd()
RUN = ROOT / '因子研究与量化选股/研究推进_2026-12-01'
SOURCE = ROOT / '因子研究与量化选股/数据备份/OSAP_2026.10/公式源码/解压源码/CrossSection-9f053398c4995651d822e90d81526d0644c6f3e5/Signals/pyCode'
sys.path.insert(0, str(RUN / '阶段6计算正确性验收/A_全533候选分批规格修订_v2'))
from read_specs import effective_specs
specs = {r['source_id']: r for r in effective_specs()}
ids = json.loads((P / 'scope.json').read_text())['formula_ids']
rows = []
for sid in ids:
    record = specs[sid]
    name = sid.split(':')[-1]
    source = next(SOURCE.rglob(name + '.py'))
    lines = source.read_text().splitlines()
    start = next((i for i, line in enumerate(lines) if 'SIGNAL CONSTRUCTION' in line), 0)
    end = next((i for i, line in enumerate(lines) if i > start and '# SAVE' in line), len(lines))
    entry = {
        'source_id': sid,
        'source_version': record['source_version'],
        'exact_formula_metadata': record['exact_formula'],
        'source_file': {'path': str(source), 'bytes': source.stat().st_size, 'sha256': hashlib.sha256(source.read_bytes()).hexdigest()},
        'actual_source_lines': [{'line': i + 1, 'text': lines[i]} for i in range(start, end)],
        'metadata_fields': record['required_fields'],
        'role_bindings': record['stage6_conditions_preserved']['explicit_input_bindings'],
        'source_local_gates': record['local_gates'],
        'project_scope': 'fixed3native202012; ARY+6month/12carry; modelDATE->strict nextsessionclose; nativeasof latestvintage; actualpublicationNULL',
        'author_equivalence': 'NOT_CLAIMED_Compustatcohort_link_currency_preparation_unproven',
        'raw_division_zero_policy': 'Without explicit source zero guard, hold zero-denominator branch until runtime/export semantics bound; do not invent annual NaN policy'
    }
    if name == 'OperProfRDLagAT':
        entry['special_branch'] = 'Causal source-observed monthly FFILL of xrd/revt/cogs/xsga/at, then xrd NULL->0; source missing distinct from parse/domain/nonreliance bad facts; no sameperiod vintage fallback'
    if name == 'SurpriseRD':
        entry['special_branch'] = 'Both xrd known, four strict comparisons ->1 else0; missing xrd base ->NULL; zero/nonfinite intermediate branch held until defined; project literal1.05 threshold not runtime-equivalence'
    rows.append(entry)
(P / 'source_contract_evidence.json').write_text(json.dumps({'status': 'ACTUAL_PUBLIC_SOURCE_BOUND_BEFORE_FIELD_QA', 'sources': rows, 'source_ids_exact': True}, ensure_ascii=False, indent=2) + '\n')
print(json.dumps({'source_contracts': len(rows), 'metadata_shortformula_not_assumed_complete': True}))
