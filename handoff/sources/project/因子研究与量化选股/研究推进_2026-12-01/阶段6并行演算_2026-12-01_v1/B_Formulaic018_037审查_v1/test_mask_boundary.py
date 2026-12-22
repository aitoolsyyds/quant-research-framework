"""Artificial missing-current-open counterexample only; never calls real runner."""
from pathlib import Path
from fractions import Fraction as F
import importlib.util,json,sys,math
sys.dont_write_bytecode=True
H=Path(__file__).resolve().parent;C=H.parent/'C_Formulaic018_037计算_v5'
s=importlib.util.spec_from_file_location('original_C_public_kernels',C/'kernels.py');k=importlib.util.module_from_spec(s);s.loader.exec_module(k)
s=importlib.util.spec_from_file_location('B_pair_pure_helpers',H/'recompute_pair.py');b=importlib.util.module_from_spec(s);s.loader.exec_module(b)
cl=[float(300+t)for t in range(201)]
a=[2*x for x in cl];a[-1]=float('nan')
z=[600.]*201
opens={0:a,1:z};closes={0:cl,1:cl}
s=importlib.util.spec_from_file_location('C_independent_reference',C/'oracle.py');ref=importlib.util.module_from_spec(s);s.loader.exec_module(ref)
ref_keys={};direct_errors={}
for label,fn in [('production_component',k.component037),('reference_component',ref.scalar037)]:
 try:fn(a,cl)
 except (ValueError,OverflowError)as error:direct_errors[label]=dict(type=type(error).__name__,message=str(error))
 else:raise AssertionError('unusedcurrentOpenNaN unexpectedly accepted')
source_keys={};correct_keys={};short={}
for p in opens:
 o=opens[p];c=closes[p];good=all(math.isfinite(v)for v in o+c)
 pair=k.component037(o,c)if good else None
 refpair=ref.scalar037(o,c)if good else None;ref_keys[p]=None if refpair is None else refpair[0]
 source_keys[p]=None if pair is None else pair[0]
 x=[F.from_float(o[i])-F.from_float(c[i])for i in range(200)];y=list(map(F.from_float,c[1:]));xy,xx,yy=b.rawmom(x,y);correct_keys[p]=F((xy>0)-(xy<0))*xy*xy/(xx*yy)
 short[p]=None if not math.isfinite(o[-1])else F.from_float(o[-1])-F.from_float(c[-1])
ra=k.rank(source_keys);ea=b.ranks(correct_keys);rb=k.rank(short)
source_final={p:None if ra[p]is None or rb[p]is None else ra[p]+rb[p]for p in opens}
correct_final={p:None if ea[p]is None or rb[p]is None else ea[p]+rb[p]for p in opens}
assert ref.ranks(ref_keys)==ra
assert source_final[0]is correct_final[0]is None
assert source_final[1]==2 and correct_final[1]==F(3,2)
r=dict(status='CONFIRMED_ARTIFICIAL_REUSABLE_MASK_BOUNDARY',origin='ARTIFICIAL_NOT_SOURCE_DATA_ERROR',case='security0 missing only currentopen; allrequiredlagged(O-C)200 pluscurrentC valid. security1 allvalid.',production_path='same good037 all201O/C guard fromrun_real.py then originalCcomponent037/rank; realrunner notexecuted',source_corr_denominator=1,required_operand_corr_denominator=2,source_current_OC_denominator=1,required_current_OC_denominator=1,source_complete_security1_value=str(source_final[1]),minimal_dependency_security1_value=str(correct_final[1]),current_real_endpoint_affected=False,current_real_reason='all2590current O/C valid in independentlyverifiedactualsample',recommendation='futureversion either separate component1requiredmask O[:-1],C[:] andcomponent2 O[-1],C[-1]; or explicitlyname strongerprojectmask anddo notclaimminimal source dependency. Do not silentlypatchcurrentfrozenversion.',C_modified=False,reference_masked_rank_equal_production=True,direct_helpers_both_convert_unneeded_current_open=direct_errors,common_mode='run_real good037 all201finite gate shared before calling productionandreference; bothhelpers also cast all201opens includingcurrent andreturncoupledcurrentOC; independentarithmetic doesnotindependentlyvalidate masks')
(H/'artificial_mask_boundary.json').write_text(json.dumps(r,indent=2)+'\n');print(json.dumps(r))

