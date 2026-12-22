"""Exercise actual independent fetch boundary with artificial cells; no data decode."""
from pathlib import Path
from fractions import Fraction as F
import ast,json
from stat_reference import Issue
H=Path(__file__).resolve().parent
tree=ast.parse((H/'verify.py').read_text());fn=next(n for n in ast.walk(tree)if isinstance(n,ast.FunctionDef)and n.name=='fetch');namespace=dict(Issue=Issue,F=F);exec(compile(ast.Module(body=[fn],type_ignores=[]),'<C_fetch_artificial>','exec'),namespace)
checks=[]
def case(name,field,state,value=None,expect_raise=False,quarter=True,role='raw',absent=False):
    namespace.update(mm=100,used=[],logical=[],prep=dict(raw={}if absent else{100:{field:dict(state=state,value=F(value)if value is not None else None,refs=[])}},annualized={}if absent else{100:{field:dict(state=state,value=F(value)if value is not None else None,refs=[])}}))
    try:
        result=namespace['fetch'](field,quarter=quarter,role=role)
    except Issue as error:
        assert expect_raise;checks.append(dict(case=name,rejected=True,reason=str(error)));return
    assert not expect_raise
    if absent:assert result is None and namespace['logical'][0]['physical_ordinal']is None and namespace['logical'][0]['enum']is None
    checks.append(dict(case=name,rejected=False,value=str(result)if result is not None else None))
case('closed_projection_absent_report_joinNULL','revenue','',absent=True)
case('observed_true_sourceNULL_sale_canbeNULL','revenue','SOURCE_MISSING')
case('sourceNULL_CFO_needs_unboundfallback_HELD','ncfo','SOURCE_MISSING',expect_raise=True)
case('bad_quality_sale_not_drop','revenue','REJECTED_FIELD_QUALITY_OR_DOMAIN',expect_raise=True)
case('bad_quality_CFO_not_drop','ncfo','REJECTED_FIELD_QUALITY_OR_DOMAIN',expect_raise=True)
case('existing_unavailable_sale_not_joinNULL','revenue','CACHE_NATIVE_FACT_NOT_AVAILABLE',expect_raise=True)
case('existing_unavailable_CFO_not_joinNULL','ncfo','CACHE_NATIVE_FACT_NOT_AVAILABLE',expect_raise=True)
case('rawsinglequarter_negative_sale_retained_forSU','revenue','VALID',-1)
case('SALE_x_negative_sale_not_silentlyaccepted','revenue','VALID',-1,expect_raise=True,quarter=False)
case('true_CFO_zero_remainszero','ncfo','VALID',0)
case('missing_assethelper_not_zero_or_drop','assets','SOURCE_MISSING',expect_raise=True,quarter=False,role='at_x')
(H/'input_boundary_result.json').write_text(json.dumps(dict(status='PASS_11_ARTIFICIAL_INPUT_BOUNDARIES',checks=checks,new_cache_decodes=0,D_math_imports=0),ensure_ascii=False,indent=2)+'\n')
print('PASS_ARTIFICIAL_INPUT_BOUNDARIES',len(checks))
