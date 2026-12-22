"""Build the formal fiscal schedule from local accepted metadata and cached footers."""
import ast
from collections import Counter
import hashlib
import io
import json
from pathlib import Path
import resource
import struct
import sys
import zipfile

import pyarrow as pa
import pyarrow.parquet as pq

H = Path(__file__).resolve().parent
B = H.parent
CTL = B.parents[1]/'中控/新中控接手_2026-12-01'
D52 = B/'D_财报四锚点供给读集_v52'
D68 = B/'D_历史收入研发ARY共享准备_v68'
A66 = B/'A_正式月度61网格与列式原型_v66'
PINS = {}
PACKS = {}


def require(ok, why):
    if not ok:
        raise ValueError(why)


def sha(b):
    return hashlib.sha256(b).hexdigest()


def raw(path, expected=None):
    path = path.resolve()
    require(path.suffix in {'.json','.py','.zip','.bin'}, 'METADATA_ALLOWLIST_SUFFIX')
    data = path.read_bytes()
    pin = dict(path=str(path),bytes=len(data),sha256=sha(data))
    if expected:
        require(all(pin[k]==expected[k] for k in pin),'METADATA_PIN_MISMATCH')
    PINS[str(path)] = pin
    return data


def read(path, expected=None):
    return json.loads(raw(path,expected))


def write(name,obj):
    with (H/name).open('x') as f:
        json.dump(obj,f,ensure_ascii=False,indent=2);f.write('\n')


def get_footer(item):
    ref = item['local']
    path = Path(ref['path'])
    if item['mode']=='A45_CACHED_FOOTER':
        data = raw(path,ref)
    else:
        if path not in PACKS:
            arr = raw(path,ref)
            PACKS[path] = zipfile.ZipFile(io.BytesIO(arr)) if item['mode']=='CACHED_ZIP_FOOTER' else arr
        archive = PACKS[path]
        if item['mode']=='CACHED_ZIP_FOOTER':
            data = archive.read(item['member'])
        elif item['mode']=='KEY_PACK':
            data = archive[item['offset']:item['offset']+item['bytes']]
        else:
            raise ValueError('UNRESOLVED_FOOTER_NOT_A_SOURCE_FALLBACK')
    require((len(data),sha(data))==(item['bytes'],item['sha256']),'FOOTER_MEMBER_HASH')
    return data


def extract_functions(path, names, env):
    tree = ast.parse(raw(path),filename=str(path))
    nodes = [n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name in names]
    require({n.name for n in nodes}==set(names),'EXACT_FROZEN_FUNCTIONS')
    exec(compile(ast.Module(body=nodes,type_ignores=[]),str(path),'exec'),env)
    return [env[n] for n in names]


def main():
    formal=read(CTL/'正式样本计算范围_v1.json')
    current=read(CTL/'当前正式样本计算批次.json')
    rules=read(CTL/'正式样本计算共用规则_v1.json')
    review=read(CTL/'C91全527范围盘点中控收回_v1.json')
    c91=read(B/'C_全527正式生产范围盘点_v91/next_production_scope.json')
    pilot=read(CTL/'D61财报162四锚点真实接入独立中控限定验收_v1.json')
    read(CTL/'D51财报162通知修复独立中控验收_v1.json')
    d73=read(CTL/'D73全177财报窄输入三路结构质量中控独立验收_v1.json')
    g5=read(CTL/'G5_全财报清洗中控验收_v1.json')
    read(CTL/'A66月度网格与V4编码独立中控限定验收_v1.json')
    layout=read(A66/'delivery_manifest.json')
    axis=next(p for p in layout['files'] if p['relative_path']=='eligibility_axes.npz')
    grid_pin=next(p for p in layout['files'] if p['relative_path']=='qualification_grid.json')
    grid=read(Path(grid_pin['path']),grid_pin)
    read(CTL/'D87通知时点修复中控限定验收_v1.json')
    s527=read(B/'B_正式范围八类最小适配审计_v47/source_index527.json')
    f={r['source_id'] for r in s527['rows'] if r['family']=='FISCAL162'}
    maps=read(D52/'field_map.json')
    fields={r['source_id']:r for r in maps['sources']}
    units=read(B/'B_财报162输出单位边界_v43/unit_mapping.json')['sources']
    specs={}
    for folder in ('D_财报155上下文缺失与合并修复_v31','D_有符号角色七项共享上下文_v32'):
        x=read(B/folder/'specs.json')['records']
        require(not specs.keys()&x.keys(),'SPEC_DUPLICATE')
        specs.update(x)
    pure,=extract_functions(B/'B_REAL财报162共享接入_v36/bridge.py',('effective_fields',),{})
    require(f==fields.keys()==units.keys()==specs.keys() and len(f)==162 and not f.intersection(s527['skip6']),
            'EXACT_FISCAL_SOURCE_UNIVERSE')
    require(len(s527['rows'])==review['target']['sources']==527 and len(s527['skip6'])==6
            and formal['calculation_grids']['monthly_sources']==230 and pilot['keys']==2592
            and not current['full_study_efficacy_started'] and not rules['effect_tests_started'],'FORMAL_CONTEXT')
    require(next(x for x in c91['families'] if x['family']=='FISCAL162')['registered_axis']
            =={'MONTHLY_DECISION':{'sources':162,'components':162}}, 'C91_MONTHLY_AXIS')
    records=[]
    groups={}
    d73_fields={'revenue','revenueusd','rnd'}
    for sid in sorted(f):
        s,m,u=specs[sid],fields[sid],units[sid]
        require(s['source_version']==m['source_version']==u['source_version']
                and s['project_version']==m['project_version']==u['project_version']
                and set(pure(s))==set(m['effective_fields'])
                and u['components']==['raw_exact'] and u['raw_kind']=='rational_exact',
                'DEFINITION_VERSION_OR_ROLE_DRIFT: '+sid)
        eff=set(m['effective_fields'])
        prep=set(m['additional_preparation_fields'])
        group=('A_ARY_ONLY' if s['dimensions']==['ARY'] else
               'B_OSAP_MIXED_QUARTER' if s['style']=='quarter8' else
               'D_JKP_STRICT4Q_FLOW' if s['style']=='JKP_FLOW' else
               'E_JKP_STRICT4Q_STATISTICS' if s['style']=='JKP_STATISTICS' else 'C_JKP_BALANCE_AND_GROWTH')
        entry=s.get('source_entry') or {}
        a=dict(source_id=sid,family='FISCAL162',group=group,operator_group=s['group'],style=s['style'],
               model=s.get('model') or s.get('source_model'),dimensions=s['dimensions'],
               strict_four_quarters=s['strict_four_quarters'],source_version=s['source_version'],
               project_version=s['project_version'],source_parameters=s.get('source_parameters',u['parameters']),
               period_lag_contract={k:entry[k] for k in ('lag_policy','calendar_lag_months','source_clock','source_local_gates',
                    'model_carry_months','source_missing_branch','single_quarter') if k in entry},
               effective_numeric_fields=sorted(eff),additional_validated_preparation_fields=sorted(prep),
               D73_ARY_fields_may_reuse=sorted((eff|prep)&d73_fields),ARY_fields_missing_from_D73=sorted((eff|prep)-d73_fields),
               ARQ_absent_from_D73='ARQ' in s['dimensions'],output_unit=u['output_unit'],
               formula_operator_pin=s['operator'],formula_context_pin=s['context'],
               prior_execution='D61_FOUR_ANCHORS_LIMITED_FIELD_CLOCK_AND_REPRESENTATIVE_ARITHMETIC_ACCEPTANCE',
               full_month_state='FORMAL_FULL_POOL_SUPPLY_AND_ADAPTER_NOT_EXECUTED',
               first_batch_candidate=group=='A_ARY_ONLY')
        a['D73_standalone_sufficient']=(not a['ARY_fields_missing_from_D73'] and not a['ARQ_absent_from_D73'])
        records.append(a)
        groups.setdefault(group,[]).append(a)
    require({k:len(v) for k,v in groups.items()}==
        {'A_ARY_ONLY':28,'B_OSAP_MIXED_QUARTER':8,'C_JKP_BALANCE_AND_GROWTH':47,
         'D_JKP_STRICT4Q_FLOW':75,'E_JKP_STRICT4Q_STATISTICS':4}, 'EXACT_DISJOINT_DEPENDENCY_GROUPS')
    union=sorted({f for a in records for f in a['effective_numeric_fields']+a['additional_validated_preparation_fields']})
    require(union==maps['numeric_fields_union'] and len(union)==30,'SHARED_FIELD_UNION')
    write('fiscal162_sources.json',dict(status='EXACT_FORMAL_SCHEDULE_METADATA_ONLY',
        all_162_individual_rows=records, skipped_six_unchanged=s527['skip6']))

    m=[x for x in grid['periods'] if x['period']=='202012'][0]
    axis_count=grid['counts']['next_session']['eligible_security_months']
    require(len(grid['periods'])==192 and axis_count==489677 and m['next_session']['eligible']==2590,'EXACT_NEXT_SESSION_CENSUS')
    require(Path(axis['path']).stat().st_size==axis['bytes'],'AXIS_STAT_ONLY')
    packs=read(D68/'residual_footers_v1/projection_completed.json')
    env=dict(require=require,sha=sha,pq=pq,pa=pa,struct=struct)
    role_footer, select_meta=extract_functions(D68/'metadata_plan.py',('role_footer','select_meta'),env)
    lane_columns=dict(keys=packs['columns']['keys'],facts=maps['fact_columns'],quality=maps['quality_columns'])
    totals={k:Counter() for k in lane_columns}
    computed=[]
    for part in packs['source_parts']:
        item=dict(part_id=part['part_id'],ordinal=part['ordinal'],roles={})
        for role,cols in lane_columns.items():
            orig=part['roles'][role]
            source=orig['source']
            st=Path(source['path']).stat()
            require([st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns]==source['identity'],'G5_STAT_DRIFT')
            blob=get_footer(orig['metadata'])
            meta,stop=role_footer(blob,orig['metadata'],source['bytes'])
            exact=select_meta([part['ordinal']],cols,meta,stop)
            require([r['ordinal'] for r in exact]==[r['ordinal'] for r in orig['groups']],
                    'ORDINAL_MAP_DIFF_FROM_D71')
            measured=dict(files=1,groups=len(exact),rows=sum(r['rows'] for r in exact),
                          chunks=sum(len(r['spans']) for r in exact),
                          compressed=sum(s[1] for r in exact for s in r['spans']),
                          uncompressed=sum(s[2] for r in exact for s in r['spans']))
            totals[role].update(measured)
            item['roles'][role]=dict(source=source,footer_metadata=orig['metadata'],groups=exact)
        computed.append(item)
    require(all(x['files']==177 and x['groups']==528 and x['rows']==3240442 for x in totals.values())
         and g5['rows']==3240442 and d73['retained_unique_ordinals']==180986,'EXACT_PHYSICAL_SCOPE')
    references=packs['source_reference_metadata_pins']
    readset=dict(status='FULL_TYPED_PAGE_CEILING_FROM_EXISTING_CACHED_FOOTERS_ONLY_NOT_RELEASED',
          source_reads=0,raw_source_new_footers=0,exact_existing_reference_pins=references,
          references_bytes=sum(r['bytes'] for r in references),columns=lane_columns,totals=totals,
          source_part_rows=3240442,body_max=sum(q['compressed'] for q in totals.values()),parts=computed,
          dimensions_policy='No page pruning assumed for MR/ART/unknown; retained intended inputs ARY and ARQ, plus evidence that can qualify/invalidate them. Exact reduced set requires actual one-pass key/native routing and physical ordinal validation.')
    write('shared_physical_ceiling.json',readset)
    write('plan_summary.json',dict(status='D89_METADATA_ONLY_162_GROUPS_FIRST_FULL_MONTH_NOT_RELEASED',
        formal_envelope=formal['study_output_period'],scoped_months=192,eligible_period_securities=axis_count,
        total_fiscal_raw_keys_for_same_fiscal_adopted_grid=axis_count*162,
        A66_axes_metadata_pin_only=axis,first_formula_batch_fields={
            'effective':sorted({f for a in groups['A_ARY_ONLY'] for f in a['effective_numeric_fields']}),
            'with_preparation':sorted({f for a in groups['A_ARY_ONLY'] for f in
                    a['effective_numeric_fields']+a['additional_validated_preparation_fields']})},
        first_full_pool_candidate=dict(period='202012',eligible_count=2590,phase_A_keys=2590*28,
            after_all_162_keys=2590*162,unknown_excluded_from_eligible_denominator=m['next_session']['unknown'],
            original_202012_pilot_input_at=m['B53_like_score_at'],
            candidate_formal_score_at=m['stored_delayed_key_clock'],
            qualification_members_differ_on_equal_count=m['membership_changes']),
        groups=[dict(group=k,sources=len(groups[k]),full_period_keys=len(groups[k])*axis_count,
            source_ids=[a['source_id'] for a in groups[k]]) for k in sorted(groups)],
        D73_ARY_direct_field_reuse_candidates=sum(bool(a['D73_ARY_fields_may_reuse']) for a in records),
        D73_only_satisfies_specs=[a['source_id'] for a in records if a['D73_standalone_sufficient']],
        D73_has_no_ARQ=True,D73_historical_asof_certified=False,physical_ceiling=totals,
        prospective_cap_requires_evidence_before_numeric=True,current_formal_source_count=527,
        source_body_opens=0,raw_formula_calls=0,label_effect_calls=0))
    write('metadata_receipt.json',dict(status='METADATA_AND_CACHED_FOOTERS_ONLY',pins=list(PINS.values()),
         bytes=sum(p['bytes'] for p in PINS.values()),prepared_numeric_values_opened=0,raw_source_footer_opens=0,
         raw_source_body_opens=0,variables_not_decoded=['A66 eligibility_axes.npz','D57 candidates','D73 tapes'],
         peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)))
    print('D89_METADATA_PASS',len(records),len(computed),{q:v['compressed'] for q,v in totals.items()},flush=True)


if __name__=='__main__':
    main()
