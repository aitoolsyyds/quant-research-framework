"""Read-only full CSV/chunk/schema/label reconciliation; no wealth or effect rerun."""
from pathlib import Path
from collections import Counter
from decimal import Decimal, InvalidOperation
import csv
import hashlib
import io
import json
import math
import sqlite3
import sys
sys.dont_write_bytecode=True
import numpy as np
import pandas as pd

OUT=Path(__file__).resolve().parent
STAT=OUT.parent
P=STAT.parents[2]
C=P/'研究推进_2026-12-01/C_程序规则/implementation_v2'
RUN=C/'runs/first_pair_native_2010_2025_v1'
FAILED=STAT/'runs/first_pair_statistics_v1'
OWNER=P/'中控/新中控接手_2026-12-01'
BASE=['period_id','security_id','horizon_id','signal_available_at','expected_entry_at','expected_exit_at','permaticker','entry_date','exit_date','entry_price','entry_zero_volume','exit_price','exit_zero_volume','cash_per_normalized_share','unknown_economic_event','rights_exception','dividend_value_invalid','valuation_status','missing_reason','entry_at','exit_at','entry_wealth','exit_wealth','currency','valuation_policy_id','source_evidence_ref','normalized_shares','split_quantity_multiplier','buyer_relationship_metadata_rows','unit_error']
ROUTE='verified_cash_right_held_to_fixed_horizon'
KEY=['period_id','security_id','horizon_id']
checks=[]

def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def check(name,ok,**evidence):checks.append(dict(check=name,passed=bool(ok),**evidence))
def require(ok,message):
    if not ok:raise ValueError(message)
def dump(p,x):Path(p).write_text(json.dumps(x,ensure_ascii=False,indent=2,allow_nan=False)+'\n')
def int_value(s):
    x=Decimal(s);require(x.is_finite() and x==x.to_integral_value(),'nonintegral integer field');return int(x)
def number(s):
    if s=='':return np.nan
    x=float(s);require(math.isfinite(x),'nonfinite literal in numeric field');return x

def main():
    accepted=json.loads((OWNER/'D_统计代码中控验收.json').read_text())
    fixed_before={name:sha(STAT/name) for name in accepted['hashes']}
    require(fixed_before==accepted['hashes'],'D fixed files differ before audit')
    failed_before={str(p.relative_to(FAILED)):sha(p) for p in FAILED.rglob('*') if p.is_file()}
    contract=json.loads((OWNER/'首批正式执行合同_v1.json').read_text());chunk_rows=contract['chunk_rows'];require(chunk_rows==2048,'frozen chunk size differs')
    state=json.loads((RUN/'state.json').read_text());require(state['status']=='COMPLETED_FROZEN_RESEARCH','C not complete')
    C_names=['pipeline.py','kernels.py','wealth_guard.py','legacy_kernels.py'];code={n:sha(C/n) for n in C_names}
    require(hashlib.sha256(json.dumps(code,sort_keys=True).encode()).hexdigest()==state['implementation_sha256'],'C source code no longer frozen code')
    connection=sqlite3.connect(f'file:{(RUN/"staging.sqlite").resolve()}?mode=ro',uri=True)
    file_rows=[];chunk_records=[];categorical={n:Counter() for n in ['valuation_status','missing_reason','currency','valuation_policy_id','source_evidence_ref']};total=0;valid_total=0;maxerr=0.;route_total=0
    all_header_orders=[]
    try:
      for period in contract['scope']['months']:
        status_path=RUN/period/'wealth_status.csv';label_path=RUN/period/'labels.csv'
        status_bytes=status_path.read_bytes();label_bytes=label_path.read_bytes()
        raw=csv.reader(io.StringIO(status_bytes.decode('utf-8'),newline=''));header=next(raw);rows=list(raw)
        require(header==BASE or header==BASE+['route'],'unknown month header/order')
        widths=Counter(map(len,rows));require(set(widths)<={30,31},'unexplained field count')
        label_reader=csv.DictReader(io.StringIO(label_bytes.decode('utf-8'),newline=''));labels=list(label_reader)
        require(len(labels)==len(rows),'status/label count mismatch')
        cursor=connection.execute('SELECT period_id,security_id,horizon_id,signal_available_at,expected_entry_at,expected_exit_at FROM plans WHERE period_id=? ORDER BY security_id,horizon_id',(period,))
        plans=[list(map(str,r)) for r in cursor.fetchall()]
        require(len(plans)==len(rows),'staged plans/status row count mismatch')
        normalized=[]
        month_valid=0;month_routes=0;month_err=0.;wrong_width=0
        for idx in range(0,len(rows),chunk_rows):
          block=rows[idx:idx+chunk_rows];lengths={len(x) for x in block}
          require(len(lengths)==1,'schema width changes inside frozen work unit')
          width=next(iter(lengths));columns=BASE if width==30 else BASE+['route']
          route_counts=Counter(row[30] for row in block) if width==31 else Counter()
          require(not set(route_counts)-{'',ROUTE},'extra field not unique route literal')
          require(width==30 or route_counts[ROUTE]>0,'31-column chunk has no source branch witness')
          keys=[row[:3] for row in block];plan_keys=[row[:3] for row in plans[idx:idx+chunk_rows]]
          require(keys==plan_keys,'chunk boundaries differ from original ordered plans work unit')
          wrong_width+=sum(len(row)!=len(header) for row in block)
          chunk_records.append(dict(period_id=period,chunk_index=idx//chunk_rows+1,first_data_row=idx+1,last_data_row=idx+len(block),first_csv_line=idx+2,last_csv_line=idx+len(block)+1,
            rows=len(block),row_width=width,header_width=len(header),columns=columns,
            column_evidence='unique source-derived schema, corroborated by frozen work-unit keys, row width, all prefix field checks and nonempty route witness; original dataframe.columns was not separately logged',
            row_width_uniform=True,keys_match_original_ordered_staging_plans=True,
            route_nonempty=route_counts[ROUTE],route_empty=route_counts[''] if width==31 else None,
            source_row_sha256=hashlib.sha256(json.dumps(block,ensure_ascii=False,separators=(',',':')).encode()).hexdigest()))
          for row in block:
            record=dict(zip(columns,row));normalized.append(record)
        require(len(normalized)==len(rows),'audit lost source row')
        require(len({tuple(row[:3]) for row in rows})==len(rows),'duplicate status key')
        frame=pd.DataFrame(normalized)
        label=pd.DataFrame(labels)
        require(frame[KEY].equals(label[KEY]),'status and label order/keys mismatch')
        require(frame.period_id.eq(period).all(),'wrong monthly period key')
        require(frame.security_id.str.fullmatch(r'SHARADAR:[1-9][0-9]*').all(),'invalid native key')
        require(frame.horizon_id.isin(['1m','3m','6m']).all(),'invalid horizon')
        native=frame.permaticker.map(int_value)
        require(('SHARADAR:'+native.astype(str)).eq(frame.security_id).all(),'native permaticker shifted/mismatched')
        expected_status={'accepted_economic_wealth','action_unresolved','delisted_unresolved','missing_quote','suspended','matured_missing'}
        require(frame.valuation_status.isin(expected_status).all(),'valuation status shifted or unknown')
        for field in ['unknown_economic_event','rights_exception','dividend_value_invalid','unit_error']:
            require(frame[field].isin(['True','False']).all(),'required bool field shifted: '+field)
        for field in ['entry_zero_volume','exit_zero_volume']:
            # SQL stages bool quote fields as 0/1; missing joins can promote them to 0.0/1.0.
            require(frame[field].isin(['True','False','0','1','0.0','1.0','']).all(),'optional zero-volume flag shifted: '+field)
        for field in ['entry_price','exit_price','cash_per_normalized_share','entry_wealth','exit_wealth','normalized_shares','split_quantity_multiplier']:
            frame[field+'_numeric']=frame[field].map(number)
        require(frame.cash_per_normalized_share_numeric.ge(0).all(),'cash field shifted')
        require(frame.normalized_shares_numeric.eq(1).all() and frame.split_quantity_multiplier_numeric.eq(1).all(),'normalized quantity columns shifted')
        require(frame.buyer_relationship_metadata_rows.map(int_value).ge(0).all(),'buyer count shifted')
        require(frame.currency.eq('USD').all(),'currency field shifted')
        require(frame.valuation_policy_id.eq('sharadar_simple_same_snapshot_dividend_v1_candidate').all(),'valuation policy field shifted')
        require(frame.source_evidence_ref.eq(contract['snapshot_id']).all(),'source evidence field shifted')
        require(frame.signal_available_at.map(pd.Timestamp).eq(pd.Timestamp(next(x['signal_available_at'] for x in contract['schedule'] if x['period_id']==period))).all(),'signal clock mismatch')
        for field in ['signal_available_at','expected_entry_at','expected_exit_at','entry_at','exit_at']:
            st=pd.to_datetime(frame[field],utc=True);lt=pd.to_datetime(label[field],utc=True)
            require(st.eq(lt).all(),'status/label timestamp semantic mismatch: '+field)
            if field in ['expected_entry_at','expected_exit_at','signal_available_at']:
                index=['period_id','security_id','horizon_id','signal_available_at','expected_entry_at','expected_exit_at'].index(field)
                pt=pd.to_datetime(pd.Series([r[index] for r in plans]),utc=True)
                require(st.eq(pt).all(),'status/staged plan timestamp mismatch: '+field)
        require(pd.to_datetime(frame.expected_entry_at,utc=True).dt.strftime('%Y-%m-%d').eq(frame.entry_date).all(),'entry_date shifted')
        require(pd.to_datetime(frame.expected_exit_at,utc=True).dt.strftime('%Y-%m-%d').eq(frame.exit_date).all(),'exit_date shifted')
        due=pd.to_datetime(label.expected_exit_at,utc=True).le(pd.to_datetime(label.label_as_of,utc=True))
        accepted_wealth=frame.valuation_status.eq('accepted_economic_wealth')
        expected_label=frame.valuation_status.replace({'accepted_economic_wealth':'valid'})
        expected_label.loc[~due]='not_matured'
        require(expected_label.eq(label.label_status).all(),'label status differs from source-valuations rule')
        valid=label.label_status.eq('valid');nvalid=int(valid.sum())
        require(frame.loc[accepted_wealth,'entry_wealth_numeric'].gt(0).all() and frame.loc[accepted_wealth,'exit_wealth_numeric'].ge(0).all(),'accepted wealth semantic mismatch')
        require(frame.loc[~accepted_wealth,['entry_wealth_numeric','exit_wealth_numeric']].isna().all().all(),'rejected wealth unexpectedly supplied')
        values=label.forward_return.map(number)
        require(values.loc[~valid].isna().all(),'missing label supplied return')
        recomputed=frame.loc[valid,'exit_wealth_numeric']/frame.loc[valid,'entry_wealth_numeric']-1
        errors=(recomputed-values.loc[valid]).abs()
        maximum=float(errors.max()) if len(errors) else 0.
        require(np.allclose(recomputed,values.loc[valid],rtol=2e-12,atol=2e-12),'status values do not reconcile existing labels')
        month_valid=nvalid;month_err=maximum;month_routes=sum(row.get('route','')==ROUTE for row in normalized)
        for field,counter in categorical.items():counter.update(frame[field])
        check(period+':field_order_and_chunk_semantics',True,rows=len(rows),valid_label_reconciliations=nvalid,maximum_label_return_error=maximum)
        all_header_orders.append(header)
        file_rows.append(dict(period_id=period,status_path=str(status_path.resolve()),status_sha256=hashlib.sha256(status_bytes).hexdigest(),label_path=str(label_path.resolve()),label_sha256=hashlib.sha256(label_bytes).hexdigest(),header=header,header_width=len(header),data_rows=len(rows),chunks=(len(rows)+chunk_rows-1)//chunk_rows,row_width_counts=dict(widths),rows_different_from_header=wrong_width,field_order_verified=True,label_keys_and_times_reconciled=True,valid_labels_reconciled=nvalid,maximum_return_error=maximum,route_nonempty=month_routes))
        total+=len(rows);valid_total+=month_valid;maxerr=max(maxerr,month_err);route_total+=month_routes
    finally:connection.close()
    require(len(file_rows)==192 and total==1469646,'full audit denominator')
    fixed_after={name:sha(STAT/name) for name in accepted['hashes']};failed_after={str(p.relative_to(FAILED)):sha(p) for p in FAILED.rglob('*') if p.is_file()}
    require(fixed_before==fixed_after==accepted['hashes'],'fixed D files mutated')
    require(failed_before==failed_after,'failed run files changed during audit')
    mismatched=[x for x in file_rows if x['rows_different_from_header']]
    route_chunks=[x for x in chunk_records if x['row_width']==31]
    receipt=dict(status='PASS_READ_ONLY_ROOT_CAUSE_AND_UNIQUE_SCHEMA_EVIDENCE_RETURN_C_WRITER',audited_months=192,status_rows=total,valid_labels_reconciled=valid_total,maximum_return_error=maxerr,
      columns_in_every_month_header=all(h==BASE for h in all_header_orders),header_schema_counts=dict(Counter(len(x) for x in all_header_orders)),data_width_counts=dict(Counter({w:sum(int(x['row_width_counts'].get(w,0)) for x in file_rows) for w in [30,31]})),
      mismatched_months=len(mismatched),mismatched_periods=[x['period_id'] for x in mismatched],route_materialized_chunks=len(route_chunks),route_nonempty_rows=route_total,
      original_C_dataframe_column_logs_available=False,
      schema_evidence_boundary='No original per-chunk dataframe.columns receipt exists. The only source-permitted schemas are recovered uniquely from pinned writer code, exact 2048-row staging work-unit keys, invariant 30-field prefix, route literal branch witnesses and full label/field semantic reconciliation; not a generic pad/truncate repair.',
      source_code_sha256=code,source_chain=[{'path':str((C/'legacy_kernels.py').resolve()),'lines':[114,136],'cause':'conditional status.loc[idx,route] materializes the optional column only inside a successful verified cash-right branch'},
      {'path':str((C/'wealth_guard.py').resolve()),'lines':[129,133],'cause':'assignment of updated.columns propagates optional route into the whole work-unit status frame'},
      {'path':str((C/'pipeline.py').resolve()),'lines':[245,259],'cause':'fetchmany(chunk_rows), first header only, then append status CSV without a fixed columns projection'}],
      used_field_semantics={'keys':'all 1469646 status keys exactly match both original labels and ordered staged plans, including work-unit boundaries','zero_volume':'entry_zero_volume/exit_zero_volume retain original True/False or SQL 0/1 and float-promoted 0.0/1.0 or unknown blank; unknown never becomes zero','missing_reason':'column index18 is invariant in every source-derived prefix; values counted, no mutation','valuation':'status, wealth, currency, policy, quantities and source fields all type/value checked; all valid labels reconcile wealth ratio','times':'all five shared timestamps match original labels; planned clocks additionally match staged plans','route':'sole optional field 31, source literal or missing/empty; no numeric field is displaced'},
      categories={k:dict(v) for k,v in categorical.items()},D_three_files_unchanged=True,failed_directory_unchanged=True,C_files_written=False,wealth_rerun=False,labels_written=False,report_replayed=False,
      recovery_owner='C single writer; D only audits',recommended_union_columns=BASE+['route'])
    dump(OUT/'audit_summary.json',receipt);dump(OUT/'monthly_audit.json',file_rows);dump(OUT/'chunk_schema_evidence.json',chunk_records);dump(OUT/'checks.json',checks)
    pd.DataFrame([{k:v for k,v in x.items() if k not in ['columns','source_row_sha256','column_evidence']} for x in chunk_records]).to_csv(OUT/'chunk_locations.csv',index=False)
    dump(OUT/'source_manifest.json',dict(status=receipt['status'],command=f'.venv-qlib/bin/python -B "{OUT}/audit_status_csv.py"',code_sha256=sha(Path(__file__)),C_code_sha256=code,D_code_acceptance_sha256=sha(OWNER/'D_统计代码中控验收.json'),fixed_D_before=fixed_before,fixed_D_after=fixed_after,failed_directory_file_hashes=failed_before,outputs={f.name:dict(bytes=f.stat().st_size,sha256=sha(f)) for f in OUT.iterdir() if f.is_file() and f.name!='source_manifest.json'}))
    print(json.dumps({k:receipt[k] for k in ['status','audited_months','status_rows','valid_labels_reconciled','maximum_return_error','header_schema_counts','data_width_counts','mismatched_months','route_materialized_chunks','route_nonempty_rows','D_three_files_unchanged','failed_directory_unchanged']},ensure_ascii=False))

if __name__=='__main__':main()
