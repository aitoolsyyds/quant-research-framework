"""Reporting-only coverage. Reuse the existing metadata inventory; never run factors."""
from pathlib import Path
from datetime import datetime, timezone
from zoneinfo import ZoneInfo
import json
import hashlib
import os
import re
import sys as _sys
from importlib.util import module_from_spec as _module_from_spec, spec_from_file_location as _file_spec
from cold_195372 import apply_195372
from legacy_b_only import accepted_receipts
from paired_cold_receipts import apply_paired_receipts
_rollup_spec = _file_spec('_tech265_versioned_acceptance', '/Users/LOCAL_USER/Documents/项目/量化研究/05_数据与运行支撑/项目地图/V1.2并行分派/technical/wave10/rollup.py')
_rollup = _module_from_spec(_rollup_spec)
_sys.path.insert(0, '/Users/LOCAL_USER/Documents/项目/量化研究/05_数据与运行支撑/项目地图/V1.2并行分派/technical/wave10')
try:
    _rollup_spec.loader.exec_module(_rollup)
finally:
    _sys.path.pop(0)

BASE = Path(__file__).resolve().parent.parent
G = BASE / 'Goal接手推进_2026-12-03'
REPORT = Path(__file__).resolve().parent
SOURCE = G / 'technical_metadata_coverage_snapshot_v1/snapshot.py'
V12 = BASE.parent / '05_数据与运行支撑/项目地图/V1.2并行分派/technical'
AFTER_CROSS15 = V12 / 'after_cross15_parallel_candidate'
COLD_RECOVERY = V12 / 'history_throughput_reuse/198060_cold_resume_candidate/reporting_candidate/cold_198060.py'
PAIRED_COLD_RECOVERY = V12 / 'paired_2010_188808_2011_198252_candidate/after_board_recovery_candidate/attempt-001'
COLD_RECOVERY_195372 = V12 / (
    'history_throughput_reuse/verified_prefix_replay_candidate/'
    'resumable_sidecar_v1_candidate/195372_2012_original_witness_candidate/attempt-001'
)
_cold_spec = _file_spec('_tech265_198060_original_readback', COLD_RECOVERY)
_cold_recovery = _module_from_spec(_cold_spec)
_cold_spec.loader.exec_module(_cold_recovery)


def add_v12_sources(source, read):
    plan_paths = set(V12.glob('wave[0-9]*/*/PREFLIGHT.json'))
    plan_paths.update(V12.glob('parallel_native_candidate/*/PREFLIGHT.json'))
    plan_paths.update(AFTER_CROSS15.glob('*/PREFLIGHT.json'))
    for plan_path in sorted(plan_paths):
        owner = plan_path.parent
        match = re.fullmatch(r'(20\d\d)_(\d\d)_([1-9]\d*)', owner.name)
        if match is None:
            continue
        year, bucket, native_id = match.groups()
        native = int(native_id)
        output = owner / 'runs' / native_id
        if not (output / 'SCOPE.json').is_file():
            continue
        plan = read(plan_path)
        assert plan['native'] == native and plan['scope'] == f'tech265.{bucket}.{year}'
        days = plan.get('target_days')
        if days is None:
            days = read(owner / 'TARGETS.json')['targets'][native_id]
        source('v12_compact', year, owner, {native: owner}, {native_id: days},
               dict(native=native, output_root=str(output)))


def v12_check(owner, native, row, read, metadata):
    readback_path = owner / 'READBACK.json'
    if not readback_path.is_file():
        return
    readback = read(readback_path)
    record = readback['record']
    assert row.get('ready') and record['ready'] == row['ready'] and record['native'] == native
    assert record['keys'] == row['target_keys']
    assert readback['original_native_check_status_preserved'] is True
    assert readback['structure_differences'] == readback['numeric_differences'] == 0
    assert type(record['samples']) is int and record['samples'] >= 0
    task = owner / 'native' / f'{native}_isolated_check'
    launch_path, exit_path = task / 'check.launch.json', task / 'check.exit.json'
    launch, terminal = read(launch_path), read(exit_path)
    assert terminal['source'] == 'OWN_SUBPROCESS_WAIT' and terminal['native_exit'] == 0
    assert terminal['reason'] is None and terminal['pid'] == launch['pid']
    assert terminal['identity'] == launch['identity'] and terminal['identity'][0] == terminal['pid']
    assert launch['argv'][-1] == str(native) and Path(launch['argv'][-2]).parent == owner.parent
    row.update(
        complete_checked=True, checked_keys=record['keys'], samples=record['samples'],
        check_proof=dict(
            pid=terminal['pid'], launch=metadata[str(launch_path.resolve())],
            exit=metadata[str(exit_path.resolve())], readback=metadata[str(readback_path.resolve())],
        ),
    )


def verified_supplements(checked_rows):
    """Report selected comparisons outside the original sample contract."""
    receipts = (
        V12 / 'wave19_next_coverage/SUPPLEMENT_RESULT.json',
        V12 / 'parallel_native_candidate/stage_gate_candidate/after_fiscal_candidate/SUPPLEMENT_RESULT.json',
        AFTER_CROSS15 / 'controller_launch/SUPPLEMENT_RESULT.json',
    )
    by_owner = {(r['native'], r['year']): r for r in checked_rows}
    results = {}

    def read_bound(ref):
        path = Path(ref['path'])
        assert path.resolve() == path and path.is_relative_to(V12)
        raw = path.read_bytes()
        assert len(raw) == ref['bytes'] and hashlib.sha256(raw).hexdigest() == ref['sha256']
        return json.loads(raw)

    for receipt in receipts:
        if not receipt.is_file():
            continue
        batch = json.loads(receipt.read_bytes())
        assert batch['status'] == 'PASS_BOTH_SUPPLEMENTS' and batch['formal_credit_delta'] == 0
        terminal = read_bound(batch['native_wait'])
        assert terminal['source'] == 'ACTUAL_PARENT_WAIT' and terminal['native_exit'] == 0
        for check in batch['checks']:
            summary = read_bound(check['summary'])
            year = Path(check['summary']['path']).parent.parent.name.split('_')[0]
            key = (check['native'], year)
            assert key not in results and check['exit'] == 0 and summary['native'] == check['native']
            assert summary['status'] == 'PASS_INDEPENDENT_SUPPLEMENT' and summary['target_comparisons'] == 5292
            assert not summary['failures'] and summary['formal_credit_delta'] == 0
            assert read_bound(summary['readback'])['record']['native'] == check['native']
            assert summary['readback'] == by_owner[key]['check_proof']['readback']
            for evidence in summary['results']:
                read_bound(evidence)
            results[key] = dict(native=key[0], year=key[1], comparisons=summary['target_comparisons'],
                                receipt=str(receipt), summary=check['summary'])
    return list(results.values())


def run():
    stamp = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    out = REPORT / 'snapshots' / stamp
    out.mkdir(parents=True)
    raw = SOURCE.read_text()
    old = 'HERE=Path(__file__).resolve().parent;G=HERE.parent;BASE=G.parent;'
    assert raw.count(old) == 1
    raw = raw.replace(old, f'HERE=Path({str(out)!r});G=Path({str(G)!r});BASE=G.parent;')
    # New isolated resource-profile runs keep the original full-year targets.
    inject = """
for profile in sorted(G.glob('technical_*_profile2g_v*/PLAN.json')):
 cfg=read(profile);own=profile.parent
 if 'native' not in cfg or 'old_owner' not in cfg:continue
 n=int(cfg['native']);year=str(cfg['year']);meta=Path(cfg['old_owner']);output=own/'runs'/str(n)
 if not output.exists():continue
 t=read(meta/'TARGETS.json')['targets'];assert str(n)in t
 source('isolated_profile',year,meta,{n:own},{str(n):t[str(n)]},dict(native=n,output_root=str(output)))
add_v12_sources(source, read)
seen_output=set()
"""
    assert raw.count('seen_output=set()') == 1
    raw = raw.replace('seen_output=set()', inject)
    # Computation completion is separate from subsequent checking.
    old = "owner=Path(item['owner_map'].get(str(native),str(meta)));row['phase_owner']=str(owner)"
    new = "row['complete_READY']=full;row['observation_dates_sha256']=digest(days);" + old
    new += ";check_meta=owner if(owner/f'CHECK_{native}.json').exists()else meta"
    assert raw.count(old) == 1
    raw = raw.replace(old, new)
    raw = raw.replace("elif(meta/f'CHECK_{native}.json').exists():", "elif(check_meta/f'CHECK_{native}.json').exists():")
    raw = raw.replace("check=read(meta/f'CHECK_{native}.json');", "check=read(check_meta/f'CHECK_{native}.json');")
    raw = raw.replace("row['phase_owner']=str(old)", "row['phase_owner']=str(old);row['samples']=term['counts']['numeric']['checked']")
    old = "if mapped and native==122988:"
    assert raw.count(old) == 1
    raw = raw.replace(old, """if item['group']=='v12_compact':
    v12_check(owner,native,row,read,META)
   elif mapped and native==122988:""")
    old = "assert sum(x['target_keys']for x in summary.values())==3243359220"
    assert raw.count(old) == 1
    raw = raw.replace(old, """for entry in summary.values():
 if entry['group']=='v12_compact':entry.update(target_keys=0,target_native_years=0,owner_scope_count=0)
""" + old)
    ns = dict(__file__=str(SOURCE), __name__='_report_existing_metadata_inventory',
              add_v12_sources=add_v12_sources, v12_check=v12_check)
    exec(compile(raw, str(SOURCE) + ':reporting_only_mapping', 'exec'), ns)
    snapshot = ns['result']
    canonical = {}
    for year in range(2010, 2026):
        y = json.loads((G / 'technical_full_history_scope_v1' / f'{year}.json').read_text())
        for job in y['jobs']:
            canonical[(int(job['native']), str(year))] = job
    total = sum(j['component_keys'] for j in canonical.values())
    assert total == 3243359220 and len(canonical) == 44268
    selected, excluded = {}, []
    for r in snapshot['records']:
        key = (r['native'], r['year'])
        j = canonical.get(key)
        if not j or r.get('target_keys') != j['component_keys'] or r.get('observation_dates_sha256') != j['observation_dates_sha256']:
            excluded.append(dict(native=r['native'], year=r['year'], output=r['output'], reason='not_identical_to_full_canonical_security_year'))
            continue
        selected.setdefault(key, []).append(r)
    recovery_198060 = _cold_recovery.apply_198060(selected)
    paired_recovery, unresolved = apply_paired_receipts(selected, snapshot['unresolved'], PAIRED_COLD_RECOVERY)
    recovery_195372, unresolved = apply_195372(selected, unresolved, COLD_RECOVERY_195372)
    computed, accepted, structure_only, partial = [], [], [], []
    legacy_b = accepted_receipts(V12 / 'history_throughput_reuse', selected)
    legacy_samples = {}
    legacy_credited = []
    for key, (row, evidence) in legacy_b.items():
        if any(existing.get('complete_checked') and not existing['issues'] for existing in selected[key]):
            continue
        row.update(complete_checked=True, checked_keys=row['target_keys'], samples=evidence['samples'],
                   check_proof=evidence['check_proof'])
        legacy_credited.append(row)
        for state, count in evidence['states'].items():
            legacy_samples[state] = legacy_samples.get(state, 0) + count
    for key, rows in selected.items():
        ready = [r for r in rows if r.get('complete_READY')]
        checked = [r for r in rows if r.get('complete_checked') and not r['issues']]
        positive = [r for r in checked if r.get('samples', 0) > 0]
        if ready:
            computed.append(max(ready, key=lambda r: r['committed_keys']))
        if positive:
            accepted.append(max(positive, key=lambda r: r['samples']))
        elif checked:
            structure_only.append(checked[0])
        if not ready:
            partial.append(dict(native=key[0], year=key[1], max_committed_keys=max(r['committed_keys'] for r in rows)))

    def metric(rows):
        keys = sum(r['target_keys'] for r in rows)
        return dict(security_years=len(rows), keys=keys, percent=100 * keys / total)

    all_checked = accepted + structure_only
    assert {(r['native'], r['year']) for r in all_checked} <= {(r['native'], r['year']) for r in computed}
    supplements = verified_supplements(all_checked)
    supplement_issues = []
    for path in sorted(V12.glob('wave[0-9]*/independent_receipt/RESULT.json')):
        receipt = json.loads(path.read_bytes())
        if receipt['status'] != 'ISSUES':
            continue
        supplement = receipt['independent_arithmetic']
        supplement_issues.append(dict(native=receipt['native'], scope_id=receipt['scope_id'],
                                      comparisons=supplement['executed_real_comparisons'],
                                      mismatches=sum(item.get('differences') or 0 for item in supplement['results']),
                                      receipt=str(path)))
    summary = dict(
        schema_version=1, status='REPORTING_COVERAGE_NOT_OFFICIAL_TRANSACTION',
        at=datetime.now(ZoneInfo('Australia/Melbourne')).isoformat(timespec='seconds'),
        observation_start=snapshot['observation_start'], observation_end=snapshot['at'],
        scope='2010-2025 frozen base technical265/316 components; pending CHNR delta excluded',
        denominator=dict(keys=total, security_years=len(canonical), definitions=265, components=316),
        calculation_complete=metric(computed), acceptance_passed=metric(all_checked),
        acceptance_with_numeric_samples=metric(accepted),
        structure_and_contract_check_passed=metric(all_checked),
        structure_only_zero_numeric_samples=metric(structure_only),
        numeric_sample_total=sum(r.get('samples', 0) for r in accepted),
        cold_recovery_198060=recovery_198060,
        cold_recovery_195372=recovery_195372,
        paired_cold_recovery=paired_recovery,
        verified_selected_supplements=supplements,
        verified_selected_supplement_comparisons=sum(row['comparisons'] for row in supplements),
        legacy_b_only_44_2010=metric(legacy_credited) | {'frozen_sample_states': legacy_samples},
        independent_supplement_issues=supplement_issues,
        partial_security_years=len(partial),
        partial_full316_committed_keys_lower_bound=sum(r['max_committed_keys'] for r in partial),
        partial_component_runs_excluded_from_completion=True,
        unresolved=unresolved, excluded_noncanonical=excluded,
        zero_sample_rows=[dict(native=r['native'], year=r['year'], keys=r['target_keys'], output=r['output']) for r in structure_only],
        computed_rows=[dict(native=r['native'], year=r['year'], keys=r['target_keys'], output=r['output']) for r in computed],
        accepted_rows=[dict(native=r['native'], year=r['year'], keys=r['target_keys'], samples=r.get('samples', 0), check_proof=r.get('check_proof')) for r in accepted],
        snapshot=str(out / 'SNAPSHOT.json'),
        inventory_source=dict(path=str(SOURCE), sha256=hashlib.sha256(SOURCE.read_bytes()).hexdigest()),
        payload_reads=0, formula_calls=0, formal_credit=0, atomic_across_live_queues=False,
        verification_scope='Original successful check metadata, hashes, identities, bindings and Parquet sizes; no new payload readback or all-key arithmetic recomputation')
    summary = _rollup.from_formal(summary)
    tmp = REPORT / '技术265进度_当前.json.tmp'
    tmp.write_text(json.dumps(summary, ensure_ascii=False, indent=2) + '\n')
    tmp.replace(REPORT / '技术265进度_当前.json')
    publish_report(summary)
    print(json.dumps({k: summary[k] for k in ['at', 'calculation_complete', 'acceptance_passed', 'acceptance_with_numeric_samples', 'structure_only_zero_numeric_samples', 'numeric_sample_total', 'partial_security_years']}, ensure_ascii=False))
    print('unresolved', len(summary['unresolved']), 'excluded', len(excluded))
    return summary


def publish_report(s):
    calc, passed = s['calculation_complete'], s['acceptance_passed']
    numeric, zero = s['acceptance_with_numeric_samples'], s['structure_only_zero_numeric_samples']
    den = s['denominator']
    data = REPORT / '技术265进度_当前.json'
    report = REPORT / '技术265进度统计.md'
    command = f"python3 '{Path(__file__).resolve()}'"
    supplement_note = '\n'.join(
        f"证券 {row['native']}（{row['year']}）补充独立比较 {row['comparisons']:,} 项通过。"
        f"[补充复验回执]({row['receipt']})"
        for row in s['verified_selected_supplements']
    )
    exception_note = '\n'.join(
        f"补充独验待处理：证券 {item['native']}，共复核 {item['comparisons']:,} 项，"
        f"{item['mismatches']:,} 项差异。原检查范围保留，补充数值验收仍未通过。"
        f"[补充独验回执]({item['receipt']})"
        for item in s['independent_supplement_issues'] if not item.get('status','').startswith('HISTORICAL_STD5_')
    )
    legacy = s['legacy_b_only_44_2010']
    legacy_note = ''
    if legacy['security_years']:
        samples = legacy['frozen_sample_states']
        finite = samples.get('FINITE', 0)
        state_samples = sum(samples.values()) - finite
        legacy_note = (f"2010年第44桶复用旧计算并通过原独验的证券年已计入验收列，共{legacy['security_years']}个、"
                       f"{legacy['keys']:,}键。原定独验包括{finite}个有限值和{state_samples}个非有限状态。")
    body = f'''统计时间：{s['at']}。范围为2010—2025已冻结的技术265基础轴，265条定义、316个输出分量。尚未采用的CHNR新增差量不混入基础分母。

| 技术265统一口径 | 计算完成 | 验收通过（原检查合同） |
| --- | ---: | ---: |
| 完整证券年 | {calc['security_years']:,} / {den['security_years']:,} | {passed['security_years']:,} / {den['security_years']:,} |
| 输出组件键 | {calc['keys']:,} / {den['keys']:,} | {passed['keys']:,} / {den['keys']:,} |
| 按输出键计算的覆盖率 | **{calc['percent']:.4f}%** | **{passed['percent']:.4f}%** |

计算完成以完整证券年的全部目标日期、316个输出分量齐全并有匹配的READY和COMMIT为准。验收通过以原全年检查收据、真实原生退出0、全结构零差异及原定样本合同通过为准。按证券和年份去重，分段累计值不重复相加。

验收通过的{passed['security_years']}个证券年中，{numeric['security_years']}个有原预定数值样本，覆盖{numeric['keys']:,}键，覆盖率{numeric['percent']:.4f}%，实际检查样本{s['numeric_sample_total']:,}个。另外{zero['security_years']}个证券年、{zero['keys']:,}键的原数值样本数为0，只证明全结构与原合同检查通过。上述覆盖键数不等于逐键独立算术复算量。

{legacy_note}

{supplement_note}

{exception_note}

{_rollup.render_notes(s)}

尚有{s['partial_security_years']}个证券年处于分段生产，已提交完整316分量块至少{s['partial_full316_committed_keys_lower_bound']:,}键，不加入“计算完成”列。只完成有限分量或递归分量的局部任务也不冒充完整证券年。输出状态包含定义要求的HELD或SOURCE_NULL，不等于全部已有可用数值。

本次复用既有覆盖盘点程序，只读元数据、匹配原收据哈希和进程身份，并核表文件大小和绑定。未重新读取Parquet数值或计算因子。未解决的盘点异常{s['unresolved'].__len__()}项，非标准完整证券年排除{s['excluded_noncanonical'].__len__()}项。各任务并发运行，本统计有明确观察起止时间，不是全机原子快照。

这是一份统一报告统计，尚未将技术记录追加到主线程负责的正式三账。各分支的正式入账数与本报告数不能直接重复相加。

后续总进度汇报固定列出技术265的计算完成、验收通过、统计时间及数值样本边界。不得因统一统计未刷新而省略技术行；应标明最近快照时间和待刷新状态。

数据与逐证券年证据见[技术265进度JSON]({data})和[本次元数据清单]({s['snapshot']})。

刷新命令只更新本报告、统计JSON及总清单的技术265行和专属统计段，不改其他分支的正文、计算任务或正式三账：

```bash
{command}
```
'''
    report.write_text('# 技术265统一进度\n\n' + body)
    todo = BASE / '02量化研究_全量ToDo清单.md'
    begin, end = '<!-- TECH265_PROGRESS_BEGIN -->', '<!-- TECH265_PROGRESS_END -->'
    section = begin + '\n### 技术265计算与验收分列\n\n' + body + '\n' + end
    row = f"| 技术265 | 报告验收{passed['percent']:.4f}%，{passed['keys']:,}键 | {den['keys']-passed['keys']:,}键待验收 | 已计算{calc['percent']:.4f}%，{calc['keys']:,}键。尚未统一追加正式三账；其中{zero['security_years']}个验收证券年原数值样本为0，详见下方分列统计。 |"
    for attempt in range(5):
        old = todo.read_bytes()
        text = old.decode()
        rule = '- 整体进度汇报固定包含技术265，分别列计算完成与验收通过、统计时间和样本边界。未刷新时注明最近快照，不省略该分支。'
        anchor = '- `[ ]` 表示仍有工作。行首注明进行中、待做、待授权或候选。'
        if rule not in text:
            assert anchor in text
            text = text.replace(anchor, anchor + '\n' + rule, 1)
        text, count = re.subn(r'^\| 技术265 \|[^\n]*$', lambda _: row, text, flags=re.M)
        assert count == 1, 'EXACT_ONE_TECHNICAL_ROW_REQUIRED'
        if begin in text:
            assert text.count(begin) == text.count(end) == 1
            text = text[:text.index(begin)] + section + text[text.index(end)+len(end):]
        else:
            # Keep the original table schema intact for the main thread's other updates.
            text = text.replace(row, row + '\n\n' + section, 1)
        text = text.replace('未合并去重的技术局部成果不计入', '技术265统一报告见下表，尚未正式追加三账，仍不并入此正式分账下界')
        text = text.replace('技术265的成果目前分散', '技术265的旧成果曾分散')
        # Re-read before replacing so concurrent main-thread edits are not discarded.
        tmp = todo.with_name(todo.name + f'.tech265-{os.getpid()}.tmp')
        tmp.write_text(text)
        if todo.read_bytes() != old:
            tmp.unlink()
            continue
        os.replace(tmp, todo)
        assert row in todo.read_text() and begin in todo.read_text()
        return
    raise RuntimeError('Main Markdown changed repeatedly; report/JSON saved, total-table merge must be retried')


if __name__ == '__main__':
    run()
