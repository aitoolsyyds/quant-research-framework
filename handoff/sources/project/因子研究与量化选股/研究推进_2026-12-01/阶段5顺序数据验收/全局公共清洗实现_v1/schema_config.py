"""Versioned domain configuration; only G1 tables authorized to build."""
from pathlib import Path
import json,hashlib
ROOT=Path(__file__).resolve().parent
STAGE=ROOT.parent
DATA=STAGE.parents[1]/'研究数据/Sharadar全历史_2026-12-01'
B=STAGE/'B_全局清洗底座'
VERSION='shared-arrow-cleaning-G1-1.0'
SNAPSHOT='sharadar-full-history-2026-12-01-fixed-snapshot'
G1=('descriptions','tickers','metrics','sp500')
def digest(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def configuration():
    rows=json.loads((B/'table_coverage_14.json').read_text())
    fields=json.loads((B/'field_coverage_303.json').read_text())
    a={x['field_id']:x for x in json.loads((STAGE/'A_全局元数据合同/field_contracts.json').read_text())}
    specs={}
    for row in rows:
        t=row['table'];fs=[]
        for f in [v for v in fields if v['table']==t]:
            n=f['source_field'];kind='text'
            if t in G1:
                if t=='metrics' and n not in ('ticker','date','lastupdated'):kind='decimal'
                elif n in ('isfilter','isprimarykey','isdelisted'):kind='bool'
                elif (t=='metrics' and n in ('date','lastupdated')) or (t=='sp500' and n=='date') or (t=='tickers' and n in ('lastupdated','firstadded','firstpricedate','lastpricedate','firstquarter','lastquarter')):kind='date'
                elif t=='tickers' and n in ('cusips','figi'):kind='id_list'
            fs.append({'name':n,'kind':kind if t in G1 else 'NOT_CONFIGURED_NOT_BUILT','proposed_type_contract':f['proposed_type'],'domain_contract_ref':str(STAGE/('C_全局行动事件内部人合同' if t in ('actions','events','insiders') else 'D_全局财报持仓合同' if t in ('fundamentals','holdings','holdings_ticker','holdings_investor') else 'A_全局元数据合同' if t in ('descriptions','tickers','sp500') else 'B_全局清洗底座')),'decimal_precision':76,'decimal_scale':18,'source_unit':f['official_unit'],'normalized_unit':f['official_unit'],'scale_power10':0,'conversion_confirmed':True,'currency_basis':('USD/source_dictionary' if f['official_unit']=='USD/share' else 'not_assumed_USD'),'unit_role':f['official_description'],'not_applicable':t=='sp500' and n in ('contraticker','contraname'),'allowed_codes':['current','added','removed','historical'] if t=='sp500' and n=='action' else None,'metadata_contract':a.get(t+'.'+n),'normalization_status':'AUTHORIZED_G1' if t in G1 else 'SCHEMA_ONLY_NOT_BUILT'})
        audit=row['archive_audit'];parquet=Path(row['source_parquet']);audit_path=DATA/'clean'/f'{t}.audit.json';qa=json.loads(audit_path.read_text())
        specs[t]={'table':t,'source_path':str(parquet),'source_file_id':qa['parquet_sha256'],'source_rows':row['rows'],'source_row_groups':row['row_groups'],'source_bytes':row['parquet_bytes'],'source_mtime_ns':row['mtime_ns'],'fields':fs,'candidate_keys':audit['primary_keys'],'source_snapshot_id':SNAPSHOT,'version':VERSION,'authorized':t in G1,'entity_kind':'documentation' if t=='descriptions' else 'security' if t in ('metrics','sp500') else 'table_scoped_reference','published_at':None,'available_at':None,'assumed_available_at':None,'availability_model_id':None,'csv_logical_ordinal':None,'unit_version':'source-dictionary-20261201-identity-G1','purpose':'typed reference/native provided metrics only;not new factors/returns or historical-vintage release'}
    return specs
