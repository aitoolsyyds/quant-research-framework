"""Censor-aware standalone-age preparation; no issuer age and no predictor release."""
from pathlib import Path
import json,hashlib
H=Path(__file__).resolve().parent
VERSION='PROJECT_NATIVE_FULL_VENDOR_OBSERVED_MONTH_AGE_CENSOR_AWARE_v2'
def prepare(month_row,*,source_id,version,receipt_sha256,purpose):
 c=json.loads((H/'contract.json').read_text())
 if source_id!='OSAP:2026.10:FirmAge'or version!=VERSION:raise ValueError('AGE_SOURCE_OR_VERSION_REJECT')
 if purpose!='prepare_standalone_age_input_only':raise ValueError('AGE_PREDICTOR_NOT_RELEASED')
 if receipt_sha256!=c['authority']['sha256']:raise ValueError('AGE_RECEIPT_PIN_REJECT')
 receipt=Path(c['authority']['path'])
 if hashlib.sha256(receipt.read_bytes()).hexdigest()!=receipt_sha256:raise ValueError('AGE_RECEIPT_BYTES_CHANGED')
 if c['native_project_versions']['FirmAge']!=version:raise ValueError('AGE_DEFINITION_CHANGED')
 if month_row['month']!='2020-12':raise ValueError('AGE_TARGET_MONTH_REJECT')
 n=month_row['vendor_observed_month_count'];censored=month_row['vendor_left_censored']
 if not isinstance(n,int)or isinstance(n,bool)or n<1:raise ValueError('INVALID_OBSERVED_COUNT')
 return {'source_id':source_id,'project_version':version,'native_security_id':month_row['permaticker'],'month':month_row['month'],'vendor_history_origin':month_row['vendor_history_origin'],'vendor_left_censored':censored,'prepared_count':None if censored else n,'reason':'BOUNDARY_ORIGIN_EXCLUSION'if censored else'FULL_VENDOR_OBSERVED_MONTH_COUNT','predictor_released':False,'input_independent_acceptance_pending':True,'economic_or_issuer_age':False,'original_CRSP_equivalent':False}
