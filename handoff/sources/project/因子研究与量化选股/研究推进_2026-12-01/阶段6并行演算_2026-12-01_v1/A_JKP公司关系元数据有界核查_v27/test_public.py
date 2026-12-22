from pathlib import Path
import json
from audit_csv import inspect_cik,cik
checks=[('leading_zero_CIK_preserved',inspect_cik('0000123456','https://www.sec.gov/x?CIK=123456')[0]=='COHERENT_CURRENT_CIK_CANDIDATE'),('missing_not_zero',inspect_cik('','')[0]=='MISSING_CURRENT_CIK_CANDIDATE'),('NA_not_null',inspect_cik('NA','')[0]=='INVALID_CIK_CANDIDATE_TOKEN'),('allzero_unresolved',not cik('0000000000')),('twoCIK_ambiguous',inspect_cik('0000123456','?CIK=123456&CIK=987654')[0]=='AMBIGUOUS_MULTIPLE_URL_CIKS'),('url_mismatch',inspect_cik('0000123456','?CIK=987654')[0]=='CIK_URL_CANDIDATE_MISMATCH'),('NoneURL_hold',inspect_cik('0000123456',None)[0]=='UNRESOLVED_URL_TOKEN')]
assert all(x[1]for x in checks);h=Path(__file__).resolve().parent;(h/'public_tests.json').write_text(json.dumps(dict(checks=checks,payload_opens=0,factor_calculations=0),indent=2)+'\n');print('PASS7publicmetadatafixtures;0payload')
