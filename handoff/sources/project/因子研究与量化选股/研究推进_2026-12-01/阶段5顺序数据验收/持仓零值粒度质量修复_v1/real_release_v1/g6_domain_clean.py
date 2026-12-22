"""Future G6 opt-in adapter. Frozen exactconvert unchanged; no original source run authorized."""
import numpy as np
import pyarrow as pa,pyarrow.compute as pc
from common_repair import *
from legacy import convert,true_count,CODES
from bounded_kernel import domain_mask,validate_rules,encode_fields,ERROR_SCHEMA

def clean(raw,spec,rg,offset,ordinal_start,lookups):
    if spec['table'] not in ('holdings','holdings_ticker','holdings_investor'):raise PermissionError('G6-only corrected adapter;do not change G3/G4')
    validate_rules(spec);n=len(raw);ordinal=pa.array(np.arange(ordinal_start,ordinal_start+n,dtype=np.int64));arrays={};quality={'parquet_physical_ordinal':ordinal};qc={};errors=[];bad=np.zeros(n,dtype=bool);domainbad=np.zeros(n,dtype=bool)
    # Same convert/domain/error vector loop as signed kernel. No new parser/math.
    for index,f in enumerate(spec['fields']):
        values,status,counts=convert(raw[f['name']],f);arrays[f['name']]=values;quality[f['name']]=status;qc[f['name']]=counts
        mask=pc.greater_equal(status,4);bad|=pc.and_(mask,pc.not_equal(status,10)).to_numpy(zero_copy_only=False);number=true_count(mask)
        if number:errors.append(pa.table({'parquet_physical_ordinal':pc.filter(ordinal,mask),'field_index':pa.array(np.full(number,index,dtype=np.uint16)),'code':pc.cast(pc.filter(status,mask),pa.uint16())}))
        dm,violations=domain_mask(values,f.get('domain_checks',[]));quality['domain__'+f['name']]=dm;domainbad|=pc.not_equal(dm,0).to_numpy(zero_copy_only=False);qc[f['name']]['domain_violation_rows']=true_count(pc.not_equal(dm,0))
        for code,mask in violations:
            number=true_count(mask)
            if number:errors.append(pa.table({'parquet_physical_ordinal':pc.filter(ordinal,mask),'field_index':pa.array(np.full(number,index,dtype=np.uint16)),'code':pa.array(np.full(number,code,dtype=np.uint16))}))
    t=spec['table'];rowmask=np.ones(n,dtype=np.uint32);rowmask[bad]|=2;rowmask[domainbad]|=512
    def context_flag(field,mask,bit,code,label):
        mask=pc.fill_null(mask,False);hits=mask.to_numpy(zero_copy_only=False);rowmask[hits]|=bit;quality['context__'+field+'__'+label]=pc.cast(mask,pa.uint8());qc[field][label]=true_count(mask)
        number=true_count(mask)
        if number:errors.append(pa.table({'parquet_physical_ordinal':pc.filter(ordinal,mask),'field_index':pa.array(np.full(number,next(i for i,f in enumerate(spec['fields']) if f['name']==field),dtype=np.uint16)),'code':pa.array(np.full(number,code,dtype=np.uint16))}))
    native=pa.nulls(n,pa.int64());native_state=pa.array(['NOT_APPLICABLE_INVESTOR_ENTITY' if t=='holdings_investor' else 'UNRESOLVED_NO_APPROVED_SECURITY_BRIDGE']*n)
    if t in ['daily','funds']:
        context='stocks' if t=='daily' else 'funds';mapping=lookups.get(context,{})
        native=pc.take(pa.array(list(mapping.values()),type=pa.int64()),pc.index_in(raw['ticker'],value_set=pa.array(list(mapping),type=pa.string())))
        native_state=pc.if_else(pc.is_null(native),'UNRESOLVED_TABLE_CONTEXT','EXACT_NATIVE_SNAPSHOT_'+context.upper()+'_NOT_HISTORICAL')
    if t!='holdings_investor':rowmask[pc.is_null(native).to_numpy(zero_copy_only=False)]|=4
    arrays.update(native_security_id=native,candidate_native_security_id=pa.nulls(n,pa.int64()),native_key_state=native_state,entity_kind=pa.array([spec['entity_kind']]*n),ordinary_pool_membership=pa.nulls(n,pa.bool_()),public_date=pa.nulls(n,pa.date32()))
    if t=='actions':
        f=next(f for f in spec['fields'] if f['name']=='value');book=f['action_unit_selector']['codebook'];codes=pa.array([x['indicator'] for x in book]);idx=pc.index_in(raw['action'],value_set=codes)
        arrays['action_value_source_unit']=pc.take(pa.array([x['unittype'] for x in book]),idx);arrays['action_role_code']=pc.take(codes,idx)
        arrays['action_value_semantics']=pa.array(['SOURCE_REPORTED_ROLE_VALUE_NOT_CANONICAL_CASH']*n)
        context_flag('value',pc.is_valid(arrays['value']),2048,2001,'ROLE_SPECIFIC_NO_GLOBAL_CONVERSION')
        context_flag('action',pc.is_null(idx),2048,2002,'UNKNOWN_ACTION_ROLE')
    if t=='events':
        f=next(f for f in spec['fields'] if f['name']=='eventcodes');value=arrays['eventcodes'];known=pc.is_in(value,value_set=pa.array(f['event_single_codes']));present=pc.is_valid(value)
        arrays['event_code_state']=pc.if_else(known,'SINGLE_DOCUMENTED_CODE',pc.if_else(present,'MULTICODE_GRAMMAR_OR_CODE_UNVERIFIED','MISSING'))
        context_flag('eventcodes',pc.and_(present,pc.invert(known)),4096,2003,'EVENT_GRAMMAR_UNVERIFIED_PRESERVED')
    if t=='insiders':context_flag('transactionvalue',pc.is_valid(arrays['transactionvalue']),2048,2004,'SOURCE_UNIT_CONFLICT_NO_ECONOMIC_CONVERSION')
    if t.startswith('holdings'):
        date=arrays['date'];quarter=pc.match_substring_regex(pc.cast(date,pa.string()),r'-(03-31|06-30|09-30|12-31)$')
        context_flag('date',pc.and_(pc.is_valid(date),pc.invert(quarter)),1024,2005,'NOT_CALENDAR_QUARTER_END')
        if 'investorid' in arrays:context_flag('investorid',pc.and_(pc.is_valid(arrays['investorid']),pc.not_equal(pc.utf8_length(arrays['investorid']),6)),1024,2006,'INVESTOR_ID_EXPECTED_SIX_CHARS_SOURCE_RETAINED')
        for f in spec['fields']:
            if 'reports1decimal' not in f.get('precision_contract',''):continue
            power=f['scale_power10'];zeros=power-1
            if zeros<1:continue
            text=pc.cast(arrays[f['name']],pa.string());pattern=r'^(?:-?0(?:\.0*)?|-?[0-9]+'+'0'*zeros+r'(?:\.0*)?)$'
            context_flag(f['name'],pc.and_(pc.not_equal(arrays[f['name']],pa.scalar(0,type=arrays[f['name']].type)),pc.and_(pc.is_valid(text),pc.invert(pc.match_substring_regex(text,pattern)))),8192,2007,'SOURCE_REPORTING_RESOLUTION_MISMATCH_RETAINED')
        if t=='holdings':arrays['position_unit_type']=raw['securitytype']
    arrays.update(parquet_physical_ordinal=ordinal,source_row_group=pa.array(np.full(n,rg,dtype=np.int32)),source_row_offset=pa.array(np.arange(offset,offset+n,dtype=np.int64)),row_issue_mask=pa.array(rowmask))
    keys={'parquet_physical_ordinal':ordinal}
    for i,k in enumerate(spec['candidate_keys']):keys['k'+str(i)]=pc.cast(arrays[k],pa.string())
    keys['raw_key_encoded']=encode_fields([raw[k] for k in spec['candidate_keys']]);keys['raw_payload_encoded']=encode_fields([raw[f['name']] for f in spec['fields']])
    return pa.table(arrays),pa.table(quality),pa.concat_tables(errors) if errors else pa.Table.from_pylist([],schema=ERROR_SCHEMA),qc,pa.table(keys)
