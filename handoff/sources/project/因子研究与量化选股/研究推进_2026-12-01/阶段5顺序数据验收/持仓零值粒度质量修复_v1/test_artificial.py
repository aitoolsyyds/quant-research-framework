from pathlib import Path
from decimal import Decimal,localcontext
from datetime import datetime,timezone
import sys,json,hashlib
import numpy as np
import pyarrow as pa,pyarrow.compute as pc
from proposed_resolution import old_mismatch,zero_safe_mismatch
HERE=Path(__file__).resolve().parent

def dump(name,value):
    (HERE/name).write_text(json.dumps(value,ensure_ascii=False,indent=2,default=str)+'\n')

def main():
    typ=pa.decimal256(76,18);tokens=['0','-0','0.000000000000000000','0E-18',None,'100','-100','200','1250','100000','-100000','1230000','100000.000000000000000001','1E-18','1E50'];values=pa.array([None if x is None else Decimal(x) for x in tokens],type=typ);strings=pc.cast(values,pa.string()).to_pylist();tests=[];results=[]
    def ok(name,value):assert value,name;tests.append({'check':name,'pass':True})
    ok('actualArrowDecimal256_zero_string_is_0E_minus18',all(strings[i]=='0E-18' for i in [0,1,2,3]))
    for trailing in [2,5]:
        before=old_mismatch(values,trailing).to_pylist();after=zero_safe_mismatch(values,trailing).to_pylist();expected=[]
        for token in tokens:
            with localcontext() as ctx:
                ctx.prec=110;expected.append(False if token is None else Decimal(token)%Decimal(10)**trailing!=0)
        ok('math_oracle_quantum_'+str(10**trailing),after==expected)
        ok('old_false_positive_all_four_zero_lexemes_'+str(trailing),all(before[i] and not after[i] for i in [0,1,2,3]))
        ok('nonzero_behavior_unchanged_'+str(trailing),all(before[i]==after[i] for i in range(len(tokens)) if tokens[i] is not None and Decimal(tokens[i])!=0))
        results.append({'trailing_integer_zeros':trailing,'quantum':10**trailing,'tokens':tokens,'Arrow_cast_strings':strings,'old_flags':before,'zero_safe_flags':after,'stdlib_decimal_remainder_oracle':expected})
    # Artificial multi-field overlay demonstration. No real part/quality read.
    val=pa.array([Decimal(0),Decimal(1230000),Decimal(100000),Decimal(0),None],type=typ)
    units=pa.array([Decimal(0),Decimal(0),Decimal(100),Decimal(1250),None],type=typ)
    oldvalue=old_mismatch(val,5);oldunits=old_mismatch(units,2);newvalue=zero_safe_mismatch(val,5);newunits=zero_safe_mismatch(units,2)
    base=np.array([1|4,1|4|1024,1,1|512,1],dtype=np.uint32);before=base|np.where(pc.or_(oldvalue,oldunits).to_numpy(zero_copy_only=False),8192,0).astype(np.uint32);after=(before&np.uint32(0xFFFFFFFF^8192))|np.where(pc.or_(newvalue,newunits).to_numpy(zero_copy_only=False),8192,0).astype(np.uint32)
    ok('clear8192_only_if_all_field_resolution_flags_clear',after.tolist()==[5,9221,1,8705,1])
    ok('other_rowbits_never_changed',np.array_equal(before&np.uint32(0xFFFFFFFF^8192),after&np.uint32(0xFFFFFFFF^8192)))
    olderrors=[{'ordinal':i,'field_index':f,'code':2007} for f,flags in enumerate([oldvalue.to_pylist(),oldunits.to_pylist()]) for i,b in enumerate(flags) if b]
    newerrors=[{'ordinal':i,'field_index':f,'code':2007} for f,flags in enumerate([newvalue.to_pylist(),newunits.to_pylist()]) for i,b in enumerate(flags) if b]
    ok('errors2007_retains_both_real_nonzero_grain_violations',newerrors==[{'ordinal':1,'field_index':0,'code':2007},{'ordinal':3,'field_index':1,'code':2007}])
    ok('QC_counts_recomputed_perfield_not_blanket_zero',sum(newvalue.to_pylist())==1 and sum(newunits.to_pylist())==1)
    dump('artificial_results.json',{'at_utc':datetime.now(timezone.utc).isoformat(),'status':'CONFIRMED_ARTIFICIAL_ZERO_FALSE_POSITIVE_WAIT_REAL_D_DIFFERENCES','checks':tests,'tests':len(tests),'predicate_results':results,'synthetic_overlay':{'old_row_masks':before.tolist(),'new_row_masks':after.tolist(),'old_errors2007':olderrors,'new_errors2007':newerrors,'old_field_QC':[sum(oldvalue.to_pylist()),sum(oldunits.to_pylist())],'new_field_QC':[sum(newvalue.to_pylist()),sum(newunits.to_pylist())]},'original_source_reads':0,'real_facts_or_quality_reads':0,'real_overlay_created':False,'frozen_v3_modified':False,'python':sys.version,'pyarrow':pa.__version__})
    print('PASS',len(tests))
if __name__=='__main__':main()
