"""Arrow vectorized normal path, Python Decimal only exceptional leaves."""
from decimal import Decimal,InvalidOperation
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
CODES={0:'VALID',1:'SOURCE_NULL',2:'EMPTY_STRING',3:'NOT_APPLICABLE',4:'INVALID_NUMERIC',5:'NONFINITE',6:'PRECISION_LOSS',7:'INVALID_DATE',8:'INVALID_BOOLEAN',9:'INVALID_NATIVE_ID',10:'UNKNOWN_CODE_PRESERVED',11:'RANGE_OVERFLOW',12:'UNIT_ROLE_UNRESOLVED'}
NUMERIC=r'^[+-]?([0-9]+(\.[0-9]*)?|\.[0-9]+)([eE][+-]?[0-9]+)?$'
def mark(status,mask,code):return pc.if_else(pc.fill_null(mask,False),pa.scalar(code,pa.uint8()),status)
def true_count(mask):return int(pc.sum(pc.cast(pc.fill_null(mask,False),pa.int64())).as_py() or 0)
def exact_cast(values,target,stats,power=0):
    """Bisection only on failed vector casts. Every successful block remains Arrow."""
    try:
        parse_type=target
        if power:
            if not pa.types.is_decimal(target):raise ValueError('unit scaling requires exact decimal')
            if not -target.precision<=target.scale+power<=target.precision:raise ValueError('configured decimal shift outside supported exact range')
            parse_type=pa.decimal256(target.precision,target.scale+power)
        out=pc.cast(values,parse_type,safe=True)
        if power:out=out.view(target)
        return out,pa.array(np.zeros(len(values),dtype=np.uint8))
    except (pa.ArrowInvalid,pa.ArrowNotImplementedError,OverflowError):
        if len(values)>1:
            cut=len(values)//2;a,sa=exact_cast(values.slice(0,cut),target,stats,power);b,sb=exact_cast(values.slice(cut),target,stats,power)
            return pa.concat_arrays([a,b]),pa.concat_arrays([sa,sb])
        token=values[0].as_py()
        if token is None:return pa.nulls(1,target),pa.array([0],pa.uint8())
        code=11
        if pa.types.is_decimal(target):
            stats['exceptional_decimal_calls']+=1
            try:
                d=Decimal(token);sign,digits,exp=d.as_tuple();exp+=power
                if not d.is_finite():code=5
                elif not d.is_zero() and len(digits)+exp>target.precision-target.scale:code=11
                elif exp < -target.scale and any(digits[max(0,len(digits)+exp+target.scale):]):code=6
                else:code=6
            except (InvalidOperation,TypeError,ValueError):code=4
        return pa.nulls(1,target),pa.array([code],pa.uint8())
def convert(raw,field):
    raw=raw.combine_chunks() if isinstance(raw,pa.ChunkedArray) else raw;n=len(raw);status=pa.array(np.zeros(n,dtype=np.uint8));stats={'exceptional_decimal_calls':0}
    status=mark(status,pc.is_null(raw),1);status=mark(status,pc.equal(raw,''),2)
    if field.get('not_applicable'):status=mark(status,pc.equal(raw,'N/A'),3)
    use=pc.if_else(pc.equal(status,0),raw,pa.scalar(None,pa.string()));kind=field['kind']
    if kind=='decimal':
        nf=pc.is_in(pc.utf8_lower(use),value_set=pa.array(['nan','+nan','-nan','inf','+inf','-inf','infinity','+infinity','-infinity']))
        status=mark(status,nf,5);valid=pc.match_substring_regex(use,NUMERIC);status=mark(status,pc.and_(pc.equal(status,0),pc.invert(pc.fill_null(valid,False))),4)
        use=pc.if_else(pc.equal(status,0),raw,pa.scalar(None,pa.string()));typ=pa.decimal256(field.get('decimal_precision',76),field.get('decimal_scale',18))
        power=field.get('scale_power10',0)
        if power and not field.get('conversion_confirmed',False):status=mark(status,pc.equal(status,0),12);power=0
        out,errors=exact_cast(use,typ,stats,power);status=pc.if_else(pc.not_equal(errors,0),errors,status)
    elif kind=='date':
        lexical=pc.match_substring_regex(use,r'^[0-9]{4}-[0-9]{2}-[0-9]{2}$');safe=pc.if_else(pc.fill_null(lexical,False),use,pa.scalar(None,pa.string()))
        ts=pc.strptime(safe,format='%Y-%m-%d',unit='s',error_is_null=True)
        good=pc.and_(pc.fill_null(lexical,False),pc.fill_null(pc.equal(pc.strftime(ts,format='%Y-%m-%d'),use),False))
        good=pc.and_(good,pc.invert(pc.fill_null(pc.starts_with(use,'0000-'),False)))
        status=mark(status,pc.and_(pc.equal(status,0),pc.invert(good)),7);out=pc.if_else(good,pc.cast(ts,pa.date32()),pa.scalar(None,pa.date32()))
    elif kind=='bool':
        good=pc.is_in(use,value_set=pa.array(['Y','N']));status=mark(status,pc.and_(pc.equal(status,0),pc.invert(good)),8);out=pc.if_else(good,pc.equal(use,'Y'),pa.scalar(None,pa.bool_()))
    elif kind=='native_id':
        good=pc.match_substring_regex(use,r'^[1-9][0-9]*$');status=mark(status,pc.and_(pc.equal(status,0),pc.invert(pc.fill_null(good,False))),9)
        use=pc.if_else(pc.equal(status,0),raw,pa.scalar(None,pa.string()));out,errors=exact_cast(use,pa.int64(),stats);status=pc.if_else(pc.not_equal(errors,0),errors,status)
    elif kind=='id_list':out=pc.split_pattern(use,pattern=' ')
    else:
        out=use
        if field.get('allowed_codes'):
            good=pc.is_in(use,value_set=pa.array(field['allowed_codes']));status=mark(status,pc.and_(pc.equal(status,0),pc.invert(good)),10)
    qc={v:true_count(pc.equal(status,k)) for k,v in CODES.items()};qc['rows']=n;qc['exceptional_decimal_calls']=stats['exceptional_decimal_calls']
    if pa.types.is_decimal(out.type) or pa.types.is_integer(out.type) or pa.types.is_floating(out.type):
        qc['observed_numeric_zero']=true_count(pc.equal(out,0));qc['observed_numeric_negative']=true_count(pc.less(out,0))
    assert sum(qc[v] for v in CODES.values())==n
    return out,status,qc
ISSUE_SCHEMA=pa.schema([('parquet_physical_ordinal',pa.int64()),('field',pa.string()),('code',pa.string())])
def clean_batch(raw,fields,rg,ordinal_start,native_lookup=None,table='unknown'):
    n=len(raw);arrays={};qc={};issues=[];bad=np.zeros(n,dtype=bool)
    ordinals=pa.array(np.arange(ordinal_start,ordinal_start+n,dtype=np.int64))
    for f in fields:
        name=f['name'];out,status,counts=convert(raw[name],f);arrays[name]=out;qc[name]=counts
        indexes=np.flatnonzero(pc.not_equal(status,0).to_numpy(zero_copy_only=False))
        for i in indexes:issues.append((ordinal_start+int(i),name,CODES[status[int(i)].as_py()]))
        bad|=pc.greater_equal(status,4).to_numpy(zero_copy_only=False)
    native=pa.nulls(n,pa.int64());candidate=pa.nulls(n,pa.int64());state=pa.array(['OUT_OF_SCOPE']*n);entity=pa.array(['documentation' if table=='descriptions' else 'security' if table in ('metrics','sp500') else 'unknown']*n)
    if table=='tickers':
        context=pc.is_in(raw['table'],value_set=pa.array(['stocks','funds','fundamentals','insiders']));nf={'name':'permaticker','kind':'native_id'}
        value=pc.if_else(context,raw['permaticker'],pa.scalar(None,pa.string()));native,ns,nq=convert(value,nf)
        state=pc.if_else(context,pc.if_else(pc.equal(ns,0),'EXACT','UNRESOLVED'),'OUT_OF_SCOPE');entity=pc.if_else(context,'security',pc.if_else(pc.equal(raw['table'],'holdings_investor'),'investor','unknown'))
        qc['__native_security_id']=nq
        for i in np.flatnonzero(pc.and_(context,pc.not_equal(ns,0)).to_numpy(zero_copy_only=False)):issues.append((ordinal_start+int(i),'__native_security_id',CODES[ns[int(i)].as_py()]))
    elif table in ('metrics','sp500'):
        lookup=native_lookup or {};keys=pa.array(list(lookup),pa.string());values=pa.array(list(lookup.values()),pa.int64());idx=pc.index_in(raw['ticker'],value_set=keys);candidate=pc.take(values,idx)
        if table=='metrics':native=candidate;state=pc.if_else(pc.is_valid(native),'EXACT_SNAPSHOT_JOIN','UNRESOLVED')
        else:state=pc.if_else(pc.is_valid(candidate),'CONDITIONAL_SNAPSHOT_LABEL_UNVERIFIED_HISTORICAL','UNRESOLVED')
    rowmask=np.full(n,1,dtype=np.uint32);rowmask[bad]|=2
    unresolved=pc.equal(state,'UNRESOLVED').to_numpy(zero_copy_only=False);rowmask[unresolved]|=4
    if table=='sp500':rowmask|=8
    arrays.update(parquet_physical_ordinal=ordinals,source_row_group=pa.array(np.full(n,rg,dtype=np.int32)),source_row_offset=pa.array(np.arange(n,dtype=np.int64)),native_security_id=native,candidate_native_security_id=candidate,native_key_state=state,entity_kind=entity,row_issue_mask=pa.array(rowmask))
    exceptions=pa.Table.from_pylist([dict(zip(ISSUE_SCHEMA.names,r)) for r in issues],schema=ISSUE_SCHEMA)
    return pa.table(arrays),exceptions,qc
