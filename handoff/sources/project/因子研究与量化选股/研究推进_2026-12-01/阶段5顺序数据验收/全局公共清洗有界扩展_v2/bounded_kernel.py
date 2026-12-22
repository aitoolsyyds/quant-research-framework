"""Reuse G1 exact converter; vector quality, no per-empty-token Python objects."""
import numpy as np
import pyarrow as pa,pyarrow.compute as pc
from legacy import convert,true_count,CODES
ERROR_SCHEMA=pa.schema([('parquet_physical_ordinal',pa.int64()),('field_index',pa.uint16()),('code',pa.uint16())])
def encode_fields(columns):
    encoded=[]
    for c in columns:
        c=c.combine_chunks() if isinstance(c,pa.ChunkedArray) else c
        lengths=pc.cast(pc.binary_length(pc.cast(c,pa.binary())),pa.string())
        item=pc.binary_join_element_wise(pa.scalar('S'),lengths,pa.scalar(':'),c,pa.scalar(''))
        encoded.append(pc.if_else(pc.is_null(c),pa.scalar('N:'),item))
    return pc.binary_join_element_wise(*encoded,pa.scalar(''))
SUPPORTED_CHECKS={'integral','nonnegative','allowed_codes','range'}
def validate_rules(spec):
    for f in spec['fields']:
        for rule in f.get('domain_checks',[]):
            if rule['check'] not in SUPPORTED_CHECKS:raise ValueError('UNSUPPORTED_DOMAIN_CHECK: '+rule['check'])
def domain_mask(values,rules):
    mask=np.zeros(len(values),dtype=np.uint8);reasons=[]
    for rule in rules:
        kind=rule['check'];valid=pc.is_valid(values)
        if kind=='integral':bad=pc.and_(valid,pc.match_substring_regex(pc.cast(values,pa.string()),r'\.[0-9]*[1-9][0-9]*$'));bit=1;code=1000
        elif kind=='nonnegative':bad=pc.and_(valid,pc.less(values,0));bit=2;code=1001
        elif kind=='allowed_codes':bad=pc.and_(valid,pc.invert(pc.is_in(values,value_set=pa.array(rule['values'],type=values.type))));bit=4;code=1002
        elif kind=='range':
            from decimal import Decimal
            bad=pa.array(np.zeros(len(values),dtype=bool));bit=8;code=1003
            for side,operator in [('min',pc.less),('max',pc.greater)]:
                if side in rule:bad=pc.or_(bad,operator(values,pa.scalar(Decimal(str(rule[side])),type=values.type)))
            bad=pc.and_(valid,pc.fill_null(bad,False))
        else:raise ValueError('UNSUPPORTED_DOMAIN_CHECK')
        bad=pc.fill_null(bad,False);mask[bad.to_numpy(zero_copy_only=False)]|=bit;reasons.append((code,bad))
    return pa.array(mask),reasons

def clean(raw,spec,rg,offset,ordinal_start,native_lookup):
    validate_rules(spec)
    n=len(raw);ordinal=pa.array(np.arange(ordinal_start,ordinal_start+n,dtype=np.int64));arrays={};quality={'parquet_physical_ordinal':ordinal};qc={};errors=[];bad=np.zeros(n,dtype=bool)
    for index,f in enumerate(spec['fields']):
        values,status,counts=convert(raw[f['name']],f);arrays[f['name']]=values;quality[f['name']]=status;qc[f['name']]=counts
        mask=pc.greater_equal(status,4);bad|=mask.to_numpy(zero_copy_only=False);number=true_count(mask)
        if number:errors.append(pa.table({'parquet_physical_ordinal':pc.filter(ordinal,mask),'field_index':pa.array(np.full(number,index,dtype=np.uint16)),'code':pc.cast(pc.filter(status,mask),pa.uint16())}))
        dm,violations=domain_mask(values,f.get('domain_checks',[]));quality['domain__'+f['name']]=dm
        qc[f['name']]['domain_violation_rows']=true_count(pc.not_equal(dm,0))
        for code,mask in violations:
            number=true_count(mask)
            if number:errors.append(pa.table({'parquet_physical_ordinal':pc.filter(ordinal,mask),'field_index':pa.array(np.full(number,index,dtype=np.uint16)),'code':pa.array(np.full(number,code,dtype=np.uint16))}))
    ar=pc.starts_with(raw['dimension'],'AR');mr=pc.starts_with(raw['dimension'],'MR');dim=raw['dimension'];fiscal=raw['fiscalperiod'];annual=pc.is_in(dim,value_set=pa.array(['ARY','MRY']));quarter=pc.is_in(dim,value_set=pa.array(['ARQ','ART','MRQ','MRT']))
    fy=pc.match_substring_regex(fiscal,r'^[0-9]{4}-FY$');fq=pc.match_substring_regex(fiscal,r'^[0-9]{4}-Q[1-4]$');fiscal_bad=pc.fill_null(pc.or_(pc.and_(annual,pc.invert(fy)),pc.and_(quarter,pc.invert(fq))),False)
    date_bad=pc.fill_null(pc.or_(pc.and_(ar,pc.less(arrays['date'],arrays['reportperiod'])),pc.and_(mr,pc.not_equal(arrays['date'],arrays['reportperiod']))),False)
    keys=pa.array(list(native_lookup),pa.string());vals=pa.array(list(native_lookup.values()),pa.int64());native=pc.take(vals,pc.index_in(raw['ticker'],value_set=keys));unresolved=pc.is_null(native)
    rowmask=np.ones(n,dtype=np.uint32);rowmask[bad]|=2;rowmask[unresolved.to_numpy(zero_copy_only=False)]|=4;rowmask[fiscal_bad.to_numpy(zero_copy_only=False)]|=256;rowmask[date_bad.to_numpy(zero_copy_only=False)]|=512
    arrays.update(parquet_physical_ordinal=ordinal,source_row_group=pa.array(np.full(n,rg,dtype=np.int32)),source_row_offset=pa.array(np.arange(offset,offset+n,dtype=np.int64)),native_security_id=native,native_key_state=pc.if_else(unresolved,'UNRESOLVED','EXACT_NATIVE_SNAPSHOT_NOT_ISSUER_ME'),row_issue_mask=pa.array(rowmask),revision_state=pc.if_else(ar,'AR',pc.if_else(mr,'MR','UNKNOWN')),history_use_restriction=pc.if_else(ar,pa.scalar(0,pa.uint8()),pa.scalar(1,pa.uint8())),public_date=pc.if_else(ar,arrays['date'],pa.scalar(None,pa.date32())))
    keyarrays={'parquet_physical_ordinal':ordinal}
    for i,k in enumerate(spec['candidate_keys']):keyarrays['k'+str(i)]=pc.cast(arrays[k],pa.string())
    keyarrays['raw_key_encoded']=encode_fields([raw[k] for k in spec['candidate_keys']]);keyarrays['raw_payload_encoded']=encode_fields([raw[f['name']] for f in spec['fields']])
    side=pa.concat_tables(errors) if errors else pa.Table.from_pylist([],schema=ERROR_SCHEMA)
    return pa.table(arrays),pa.table(quality),side,qc,pa.table(keyarrays)
