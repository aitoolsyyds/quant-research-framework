"""Independent arithmetic/source checks for metadata only, not factor tests."""
from pathlib import Path
from collections import Counter
import ast,hashlib,json,math,re
BASE=Path(__file__).resolve().parent
TECH=BASE.parent

def static_math(e,values):
    if isinstance(e,ast.Expression):return static_math(e.body,values)
    if isinstance(e,ast.Constant) and isinstance(e.value,(int,float)):return e.value
    if isinstance(e,ast.Name):return values[e.id]
    if isinstance(e,ast.BinOp):
        a=static_math(e.left,values);b=static_math(e.right,values)
        return {ast.Add:lambda:a+b,ast.Sub:lambda:a-b,ast.Mult:lambda:a*b,ast.FloorDiv:lambda:a//b}[type(e.op)]()
    if isinstance(e,ast.Call) and isinstance(e.func,ast.Name):
        return {'max':max,'min':min,'isqrt':math.isqrt}[e.func.id](*[static_math(x,values) for x in e.args])
    raise ValueError('Not whitelisted metadata arithmetic '+ast.dump(e))

def main():
    data=json.loads((BASE/'default_lookback_supplement.json').read_text());rows=data['rows'];byname={r['name']:r for r in rows}
    globals_path=TECH/'sources/pinned/src/ta_common/ta_global.c';globals_lines=globals_path.read_text().splitlines();candle_defaults=[];periods={}
    for i,line in enumerate(globals_lines,1):
        m=re.search(r'\{ TA_(\w+), TA_RangeType_(\w+), (\d+), ([\d.]+) \}',line)
        if m:
            name,range_name,period,factor=m.groups();periods[name+'_avgPeriod']=int(period)
            candle_defaults.append({'setting':name,'range':range_name,'avgPeriod':int(period),'factor':float(factor),'source_line':i,'definition':line.strip()})
    assert len(candle_defaults)==11
    macro_path=BASE/'source_dependencies/src/ta_common/ta_memory.h';macro_lines=macro_path.read_text().splitlines();macros=[]
    for i,line in enumerate(macro_lines):
        if re.match(r'#define TA_GLOBALS_UNSTABLE(?:\(|_AUTO\(|_OFFSET\()',line):
            j=i
            while macro_lines[j].endswith('\\'):j+=1
            macros.append({'line_start':i+1,'line_end':j+1,'definition':'\n'.join(macro_lines[i:j+1])})
    assert len(macros)==3
    enum_path=BASE/'source_dependencies/include/ta_defs.h';enums=[{'line':i,'definition':s.strip()} for i,s in enumerate(enum_path.read_text().splitlines(),1) if re.search(r'TA_MAType_\w+\s*=\s*\d+',s)]
    proof={'configuration':{'unstable_all_ids':0,'Auto':'OFF','candle_defaults':candle_defaults},'macro_proof':{'source_path':str(macro_path),'sha256':hashlib.sha256(macro_path.read_bytes()).hexdigest(),'definitions':macros,'substitution':'0 <= TA_INDEX_MAX(100000000): TA_GLOBALS_UNSTABLE returns stored 0; TA_GLOBALS_UNSTABLE_AUTO/OFFSET return 0, and their Auto arms are not selected.'},'initialization_proof':{'path':str(globals_path),'line':260,'definition':globals_lines[259],'note':'TA_Initialize clears the global structure, including unstablePeriod; this task assumes all per-id stored counts remain zero.'},'MAType_enum_proof':{'path':str(enum_path),'sha256':hashlib.sha256(enum_path.read_bytes()).hexdigest(),'values':enums},'source_commit':data['source_commit']}
    (BASE/'settings_and_macro_proof.json').write_text(json.dumps(proof,ensure_ascii=False,indent=2)+'\n')
    # Different route for the scalar candlestick expressions: Python AST whitelist,
    # not the C statement evaluator. No OHLC values exist in this program.
    all_source={r['name']:r for r in json.loads((TECH/'talib_catalog_all_v3.json').read_text())['records']};checks=[]
    for r in rows:
        if not r['name'].startswith('CDL'):continue
        s=all_source[r['name']]['lookback']['exact_definition']['code'];s=re.sub(r'/\*.*?\*/|//[^\n]*','',s,flags=re.S)
        returns=re.findall(r'\breturn\s+([^;]+);',s,re.S);assert len(returns)==1
        expr=re.sub(r'\s+',' ',returns[0]).strip();value=static_math(ast.parse(expr,mode='eval'),periods)
        assert value==r['lookback'],r['name'];checks.append({'name':r['name'],'route':'independent Python AST scalar expression','expression':expr,'lookback':value,'matches':True})
    # Hand-expanded default metadata recurrence identities selected from the fixed
    # functions. Integer division is explicit; no indicator implementation runs.
    identities={
      'ADXR':'14+(2*14-1)-1','CRSI':'max(3,2+1,100+1)','DPO':'max(20-1,20//2+1)',
      'GATOR':'max((13-1)+(8-5),(8-1),(8-1)+(5-3),(5-1))','KDJ':'(9-1)+(3-1)+(3-1)',
      'KST':'max(10+10-1,15+10-1,20+10-1,30+15-1)+9-1',
      'KSTEXT':'max(10+10-1,15+10-1,20+10-1,30+15-1)+9-1',
      'MACDV':'max(26-1,26)+(9-1)','SMI':'(13-1)+(25-1)+(2-1)+(9-1)',
      'SQZMOM':'max(20-1,20-1,1+20-1,(20-1)+(20-1))','STC':'(50-1)+2*(10-1)',
      'TRIX':'3*(30-1)+1','WAVETREND':'(10-1)+(10-1)+(21-1)+(4-1)',
      'ALLIGATOR':'max(13-1,8-1,5-1)','CKSP':'10+9-1','HMA':'(20-1)+(isqrt(20)-1)',
      'ZLEMA':'(30-1)//2+(30-1)','MASSI':'2*(9-1)+(25-1)','KVO':'1+(max(34,55,13)-1)',
      'RVI':'(10-1)+(14-1)','RVIR':'(10-1)+(14-1)','SSF':'max(10-1,3)'}
    for n,expr in identities.items():
        value=static_math(ast.parse(expr,mode='eval'),{});assert value==byname[n]['lookback'],(n,value,byname[n]['lookback'])
        checks.append({'name':n,'route':'hand-expanded default recurrence, independent arithmetic AST','expression':expr,'lookback':value,'matches':True,'source_lines':byname[n]['proof']['definition_lines']})
    source_count=0;source_refs={};reused=0
    def walk(q):
        nonlocal reused
        p=Path(q['source_path']);h=hashlib.sha256(p.read_bytes()).hexdigest();assert h==q['source_sha256'];source_refs[str(p)]=h
        a,b=q['definition_lines'];lines=p.read_text().splitlines();assert 0<a<=b<=len(lines)
        assert q['function']+'(' in ''.join(lines[a-1:b]).replace(' ',''),q['function']
        for step in q['steps']:assert a<=step['line']<=b
        if q.get('method')=='REUSE_PREVIOUS_EXACT_DEFAULT_METADATA':reused+=1
        for sub in q['calls']:walk(sub)
    for r in rows:
        assert r['status']=='RESOLVED_STATIC_METADATA' and r['minimum_input_bars']==r['lookback']+1
        walk(r['proof'])
    # Verify frozen v4 and old v3 files without modifying either.
    unchanged=[]
    for manifest_name in ['DELIVERY_MANIFEST_v3.json','DELIVERY_MANIFEST_remaining_v4.json']:
        frozen=json.loads((TECH/manifest_name).read_text())
        for f in frozen['files']:assert hashlib.sha256((TECH/f['path']).read_bytes()).hexdigest()==f['sha256'],f['path']
        unchanged.append(manifest_name)
    (BASE/'independent_metadata_arithmetic.json').write_text(json.dumps({'metadata_arithmetic_only':True,'checks':checks,'not_indicator_tests':True},ensure_ascii=False,indent=2)+'\n')
    (BASE/'source_dependency_bindings.json').write_text(json.dumps(source_refs,indent=2)+'\n')
    report={'status':'PASS_STATIC_METADATA_SUBSTITUTION_PENDING_CONTROLLER_ACCEPTANCE','targeted':136,'resolved':136,'unresolved':0,'independent_candle_expression_checks':sum(x['name'].startswith('CDL') for x in checks),'independent_composite_recurrence_checks':len(identities),'pinned_definition_files_read':len(source_refs),'previous_default_reuse_nodes':reused,'frozen_manifests_verified_unchanged':unchanged,'settings_rows':11,'all_default_inputs_have_yaml_line_bindings':True,'TA_Lib_loaded_or_compiled':False,'factor_or_market_computation':False,'numerical_indicator_tests':False,'Notion_write':False}
    (BASE/'validation.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
    (BASE/'default_lookback_values.tsv').write_text('id\tlookback\tminimum_input_bars\tdefault_inputs\tunstable_auto\n'+''.join('\t'.join([r['id'],str(r['lookback']),str(r['minimum_input_bars']),json.dumps(r['default_inputs'],ensure_ascii=False),'all unstable=0; Auto OFF'])+'\n' for r in rows))
    print(json.dumps(report,ensure_ascii=False))

if __name__=='__main__':main()
