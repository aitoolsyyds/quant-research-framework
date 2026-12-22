"""Fixed ordered status serialization. Never computes wealth, returns or valuation status."""
from pathlib import Path
from decimal import Decimal
import csv,hashlib,json,math
import pandas as pd
CORE_COLUMNS=['period_id','security_id','horizon_id','signal_available_at','expected_entry_at','expected_exit_at','permaticker','entry_date','exit_date','entry_price','entry_zero_volume','exit_price','exit_zero_volume','cash_per_normalized_share','unknown_economic_event','rights_exception','dividend_value_invalid','valuation_status','missing_reason','entry_at','exit_at','entry_wealth','exit_wealth','currency','valuation_policy_id','source_evidence_ref','normalized_shares','split_quantity_multiplier','buyer_relationship_metadata_rows','unit_error']
STATUS_COLUMNS=CORE_COLUMNS+['route']
BOOL_COLUMNS=['entry_zero_volume','exit_zero_volume','unknown_economic_event','rights_exception','dividend_value_invalid','unit_error']
NULLABLE_BOOL={'entry_zero_volume','exit_zero_volume'}
INT_COLUMNS=['permaticker','normalized_shares','split_quantity_multiplier','buyer_relationship_metadata_rows']
FLOAT_COLUMNS=['entry_price','exit_price','cash_per_normalized_share','entry_wealth','exit_wealth']
NULLABLE_NUMBER={'entry_price','exit_price','entry_wealth','exit_wealth'}

def missing(value):
 return value is None or value is pd.NA or isinstance(value,float) and math.isnan(value) or isinstance(value,str) and value==''

def boolean(value,nullable=False):
 if missing(value):
  if nullable:return None
  raise ValueError('required Boolean is missing')
 if isinstance(value,str):
  if value in ['True','1','1.0']:return True
  if value in ['False','0','0.0']:return False
 elif value in [True,False,0,1]:return bool(value)
 raise ValueError('not a Boolean token')

def integer(value):
 if missing(value) or isinstance(value,bool):raise ValueError('integer missing or Boolean')
 n=Decimal(str(value))
 if not n.is_finite() or n!=n.to_integral_value():raise ValueError('nonintegral integer')
 return int(n)

def number(value,nullable=False):
 if missing(value):
  if nullable:return None
  raise ValueError('required numeric value missing')
 if isinstance(value,bool):raise ValueError('Boolean in numeric column')
 n=float(value)
 if not math.isfinite(n):raise ValueError('nonfinite numeric literal')
 return n

def typed_frame(records):
 """Explicit nullable types for consumers; blank metadata never becomes numeric zero."""
 frame=pd.DataFrame(records,columns=STATUS_COLUMNS)
 for col in BOOL_COLUMNS:frame[col]=pd.array([boolean(v,col in NULLABLE_BOOL) for v in frame[col]],dtype='boolean')
 for col in INT_COLUMNS:frame[col]=pd.array([integer(v) for v in frame[col]],dtype='Int64')
 for col in FLOAT_COLUMNS:frame[col]=pd.array([number(v,col in NULLABLE_NUMBER) for v in frame[col]],dtype='Float64')
 for col in set(STATUS_COLUMNS)-set(BOOL_COLUMNS+INT_COLUMNS+FLOAT_COLUMNS):frame[col]=pd.array([None if missing(v) else str(v) for v in frame[col]],dtype='string')
 return frame

def encode(column,value):
 if column in BOOL_COLUMNS:
  v=boolean(value,column in NULLABLE_BOOL);return '' if v is None else str(v)
 if column in INT_COLUMNS:return str(integer(value))
 if column in FLOAT_COLUMNS:
  v=number(value,column in NULLABLE_NUMBER);return '' if v is None else repr(v)
 if missing(value):return ''
 if isinstance(value,pd.Timestamp):return value.isoformat()
 if not isinstance(value,str):raise ValueError('text value must be text: '+column)
 return value

class FixedStatusWriter:
 """One new output file, one fixed header, every work chunk projected by field name."""
 def __init__(self,path,*,allowed_root):
  self.path=Path(path).resolve();root=Path(allowed_root).resolve()
  if self.path==root or not self.path.is_relative_to(root):raise ValueError('explicit permitted new output root required')
  self.path.parent.mkdir(parents=True,exist_ok=True)
  self.stream=self.path.open('x',newline='',encoding='utf-8');self.writer=csv.writer(self.stream,lineterminator='\n');self.writer.writerow(STATUS_COLUMNS);self.chunks=[];self.rows=0
 def append(self,frame):
  if frame.columns.duplicated().any() or set(frame)-set(STATUS_COLUMNS) or set(CORE_COLUMNS)-set(frame):raise ValueError('fixed status schema requires every core field, no unknown columns')
  route_present='route' in frame
  projected=frame.reindex(columns=STATUS_COLUMNS)
  tokens=[[encode(col,value) for col,value in zip(STATUS_COLUMNS,row)] for row in projected.itertuples(index=False,name=None)]
  self.writer.writerows(tokens);self.stream.flush()
  self.chunks.append({'chunk_index':len(self.chunks)+1,'first_data_row':self.rows+1,'rows':len(tokens),'columns':STATUS_COLUMNS,'input_columns':frame.columns.tolist(),'input_route_materialized':route_present,'token_sha256':hashlib.sha256(json.dumps(tokens,ensure_ascii=False,separators=(',',':')).encode()).hexdigest()});self.rows+=len(tokens)
 def close(self):
  if self.stream.closed:return
  self.stream.close()
  self.path.with_suffix('.schema.json').write_text(json.dumps({'schema_version':'fixed_status_union31_v1','columns':STATUS_COLUMNS,'rows':self.rows,'chunks':self.chunks,'optional_route':'nullable metadata only, no economic imputation','finance_computation':False},ensure_ascii=False,indent=2)+'\n')
 def __enter__(self):return self
 def __exit__(self,*args):self.close()
