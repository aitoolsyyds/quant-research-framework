"""Read-only source validation and freeze of documentation deliverables."""
from pathlib import Path
from collections import Counter
import hashlib,json,re
BASE=Path(__file__).resolve().parent
def dump(path,value):path.write_text(json.dumps(value,ensure_ascii=False,indent=2)+'\n')

def main():
    data=json.loads((BASE/'talib_catalog_all_v3.json').read_text());rows=data['records']
    first=json.loads((BASE/'batch_01_40_v3.json').read_text());first_ids={r['id'] for r in first['records']}
    remaining=[r for r in rows if r['id'] not in first_ids]
    for i in range(0,len(remaining),50):
        batch=remaining[i:i+50];dump(BASE/f'batch_{i//50+2:02d}_{len(batch)}_v3.json',{'schema_version':data['schema_version'],'source_commit':data['source_commit'],'record_count':len(batch),'records':batch})
    errors=[];source=json.loads((BASE/'source_manifest.json').read_text())
    for s in source['sources']:
        p=BASE/s['path']
        if not p.exists() or p.stat().st_size!=s['bytes'] or hashlib.sha256(p.read_bytes()).hexdigest()!=s['sha256']:errors.append(s['path'])
    tree=json.loads((BASE/'sources/repository_tree.json').read_text())
    defined={x['path'].split('/')[-1][:-5].upper() for x in tree['tree'] if re.fullmatch(r'ta_codegen/input/[^/]+/[^/]+\.yaml',x['path'])}
    actual={r['name'] for r in rows};assert defined==actual
    default_errors=[];param_count=0
    for r in rows:
        y=r['parameter_schema_yaml'];m=re.search(r'optional_inputs:\n(.*?)(?=^outputs:|\Z)',y,re.S|re.M)
        defaults=dict(re.findall(r'  - name: (\w+)\n(?:(?!  - name:).)*?    default: ([^\n]+)',m.group(1),re.S)) if m else {}
        assert set(defaults)=={p['name'].strip('`') for p in r['parameters']}
        for p in r['parameters']:
            a=p['default'];b=defaults[p['name'].strip('`')];enum=re.fullmatch(r'.*\((-?\d+)\)',a)
            if enum:a=enum.group(1)
            try:ok=float(a)==float(b)
            except ValueError:ok=a==b
            param_count+=1
            if not ok:default_errors.append([r['name'],p['name'],a,b])
    assert not errors and not default_errors
    pending_compact=[r['name'] for r in rows if not r['formula_or_executable_rule']['formula_markdown']]
    report={'status':'PASS_SOURCE_AND_SCHEMA_ONLY','records':len(rows),'repo_definitions':len(defined),'source_files_checked':len(source['sources']),'source_errors':errors,'parameter_defaults_compared':param_count,'parameter_default_errors':default_errors,'chinese_names':sum(bool(r['name_zh']) for r in rows),'function_specific_research_records':sum(bool(r['research_protocol_zh']) for r in rows),'category_counts':dict(Counter(r['category'] for r in rows)),'first40_compact_formula_rules_complete':all(r['formula_or_executable_rule']['formula_markdown'] for r in first['records']),'all246_have_full_definition_rule':all(r['formula_or_executable_rule']['definition_c'] for r in rows),'all246_have_exact_lookback_rule':all(r['lookback']['exact_definition'] for r in rows),'pending_compact_publication_rules':pending_compact,'pending_complex_default_lookback_numeric':len([r for r in rows if r['lookback']['default_minimum_bars_static_simple_expression_only'] is None]),'v1_v2_preserved':all(hashlib.sha256((BASE/n).read_bytes()).hexdigest()==v for n,v in data['supersedes_without_overwriting'].items()),'empirical_tests_run':False,'installed_dependencies':False,'notion_written':False,'independent_semantic_review':'PENDING_CONTROLLER','publication_claim':'40条中文发布候选+246条源规则目录；其余缺简式者按名单继续人工精简审阅，不把源码齐备当全部中文发布验收通过。'}
    dump(BASE/'validation_v3.json',report)
    dump(BASE/'pending_review_v3.json',{'compact_publication_rule_pending':pending_compact,'complex_lookback_numeric_pending':[r['name'] for r in rows if r['lookback']['default_minimum_bars_static_simple_expression_only'] is None],'all_records_require':'独立语义/方法审阅；未运行TA-Lib，未做行情实验。单位与原文差异需按每条notes确认。'})
    (BASE/'catalog_index_v3.tsv').write_text('id\tname_zh\tcategory\trole\tcompact_rule\tdedup_family\n'+''.join('\t'.join([r['id'],r['name_zh'],r['category'],r['role'],'YES' if r['formula_or_executable_rule']['formula_markdown'] else 'SOURCE_CODE_ONLY',r['deduplication']['family_id']])+'\n' for r in rows))
    # Do not recursively freeze the manifest itself. Sources and previous versions remain untouched.
    files=[]
    for p in sorted(BASE.rglob('*')):
        if p.is_file() and '__pycache__' not in p.parts and p.name!='DELIVERY_MANIFEST_v3.json':files.append({'path':str(p.relative_to(BASE)),'bytes':p.stat().st_size,'sha256':hashlib.sha256(p.read_bytes()).hexdigest()})
    dump(BASE/'DELIVERY_MANIFEST_v3.json',{'version':'technical-v3','source_commit':data['source_commit'],'files':files,'status':'FROZEN_DOCUMENTATION_DELIVERY_NOT_RESEARCH_PASS'})
    print(json.dumps(report,ensure_ascii=False))

if __name__=='__main__':main()
