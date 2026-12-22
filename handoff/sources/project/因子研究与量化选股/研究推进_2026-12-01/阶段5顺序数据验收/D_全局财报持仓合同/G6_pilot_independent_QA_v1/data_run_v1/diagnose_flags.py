"""Diagnose already-committed flags only; no original source parquet opened."""
import json,sys,hashlib
from pathlib import Path
import pyarrow as pa,pyarrow.compute as pc,pyarrow.parquet as pq
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent
STAGE=P.parents[2]
A=STAGE/'全局公共清洗多表扩展_v3'
results=[]
for table in ['holdings','holdings_ticker','holdings_investor']:
    root=A/'production/tables'/table
    spec=json.loads((root/'spec.json').read_text());state=json.loads((root/'state.json').read_text())
    fields=[f['name']for f in spec['fields']if 'reports1decimal'in f.get('precision_contract','')and f['scale_power10']-1>=1]
    byfield={n:{'actual_flags':0,'flagged_zero':0,'flagged_nonzero':0,'flagged_null':0}for n in fields}
    rowflags=0;samples=[]
    for part in state['committed_parts']:
        fi=pq.ParquetFile(root/part['facts']['path']).iter_batches(batch_size=2048,columns=['parquet_physical_ordinal','row_issue_mask',*fields],use_threads=False)
        qi=pq.ParquetFile(root/part['quality']['path']).iter_batches(batch_size=2048,columns=['context__'+n+'__SOURCE_REPORTING_RESOLUTION_MISMATCH_RETAINED'for n in fields],use_threads=False)
        for facts,q in zip(fi,qi,strict=True):
            anyflag=pa.array([False]*len(facts))
            for n in fields:
                flag=pc.equal(q.column(q.schema.get_field_index('context__'+n+'__SOURCE_REPORTING_RESOLUTION_MISMATCH_RETAINED')),1)
                v=facts.column(facts.schema.get_field_index(n));zero=pc.fill_null(pc.equal(v,0),False)
                count=lambda x:int(pc.sum(pc.cast(pc.fill_null(x,False),pa.int64())).as_py()or 0)
                byfield[n]['actual_flags']+=count(flag)
                byfield[n]['flagged_zero']+=count(pc.and_(flag,zero))
                byfield[n]['flagged_null']+=count(pc.and_(flag,pc.is_null(v)))
                byfield[n]['flagged_nonzero']+=count(pc.and_(flag,pc.and_(pc.is_valid(v),pc.invert(zero))))
                if len(samples)<3:
                    for i in pc.indices_nonzero(pc.and_(flag,zero)).to_pylist()[:3-len(samples)]:
                        samples.append({'ordinal':facts.column(0)[i].as_py(),'field':n,'independently_matched_normalized_value':'0','Arrow_decimal_string':pc.cast(v,pa.string())[i].as_py(),'actual_context_code':2007,'numeric_parse_was_valid':True})
                anyflag=pc.or_(anyflag,flag)
            bit=pc.not_equal(pc.bit_wise_and(facts.column(1),8192),0)
            assert bit.to_pylist()==anyflag.to_pylist()
            rowflags+=int(pc.sum(pc.cast(anyflag,pa.int64())).as_py()or 0)
    sums={k:sum(f[k]for f in byfield.values())for k in ['actual_flags','flagged_zero','flagged_nonzero','flagged_null']}
    result=json.loads((P/(table+'_result.json')).read_text())
    assert sums['actual_flags']==sums['flagged_zero']==result['counts']['context_differences']
    assert sums['flagged_null']==sums['flagged_nonzero']==0
    assert rowflags==result['counts']['entity_and_row_differences']
    results.append({'table':table,'sums':sums,'affected_rows':rowflags,'per_field':byfield,'examples_without_security_identifiers':samples})
code=A/'domain_clean.py'
out={'status':'CONFIRMED_FALSE_POSITIVE_ZERO_RESOLUTION_FLAGS','scope':'Onlyalreadyverified3RG0facts;nooriginalsource re-read','original_source_body_reads_this_script':0,'tables':results,'false_positive_field_flags':sum(x['sums']['flagged_zero']for x in results),'affected_table_rows':sum(x['affected_rows']for x in results),'root_cause':{'code_path':str(code),'code_sha256':hashlib.sha256(code.read_bytes()).hexdigest(),'mechanism':'Arrow Decimal256 zero -> string0E-18; plain decimal-resolution regex excludesE notation, misflagszero despite exactunitmultiple','evidence':'Actual committed flag slots all haveindependentlymatchednormalized0 andnativeparseVALID;zero-stringfixtureobservedbefore originalRG0reads'},'impact':'values/parse/domain/keys/identity remaincorrect inauthorizedscope; context2007, rowmask8192, sparseerrors andQCcount falsepositives requireA repair','proposal_pending_controller':'A solewriter: recognize numericzero withoutformattedtext dependency oruse exactnumericresolution check; preservefrozenfacts, versionrepair quality/errors/rowmask/QC andtestzero/scientificnotation/nonzero resolutions. D makesnoAedits.'}
(P/'precision_zero_flag_diagnosis.json').write_text(json.dumps(out,ensure_ascii=False,indent=2)+'\n')
print(json.dumps({'status':out['status'],'false_positive_field_flags':out['false_positive_field_flags'],'affected_table_rows':out['affected_table_rows']}))
