"""Adopt signed117-field modules as disabled configs, not production builds."""
from pathlib import Path
import copy,json
import pyarrow as pa
from decimal import Decimal
from legacy import HERE,atomic_json,read_json,digest,convert
from bounded_kernel import validate_rules,domain_mask
STAGE=HERE.parent;M=HERE.parents[2]/'中控/新中控接手_2026-12-01'
MODULES=[('B_全局清洗底座/G4_config_v1','table_config.json','G4_20字段配置独立中控验收_v1.json'),('C_全局行动事件内部人合同/G3_config_v1','table_specs.json','G3_33字段配置独立中控验收_v1.json'),('D_全局财报持仓合同/G6_config_v1','table_specs.json','G6_64字段配置独立中控验收_v1.json')]
def main():
    adopted={};bindings=[];cases=[];counts=0
    for folder,name,receipt in MODULES:
        path=STAGE/folder/name;rec=M/receipt;data=read_json(path);bindings += [{'path':str(p),'sha256':digest(p)} for p in [path,rec]]
        for t,orig in data.items():
            if not isinstance(orig,dict) or 'fields' not in orig:continue
            spec=copy.deepcopy(orig);assert spec.get('authorized') is False;spec['production_build_authorized']=False;spec['public_state']='NOT_BUILT';spec['domain_execution_status']='FIELD_CONVERT_AND_DECLARED_RULES_FIXTURED;table_entity/eventadapter/notbuilt';spec['source_module']=str(path);spec['receipt']=str(rec)
            for f in spec['fields']:
                rules=[]
                if f.get('semantic_count_int64_target'):rules=[{'check':'integral'},{'check':'nonnegative'},{'check':'range','min':'0','max':'9223372036854775807'}]
                if t=='insiders' and f['name']=='rownum':rules=[{'check':'integral'},{'check':'nonnegative'}]
                if f.get('allowed_codes'):rules.append({'check':'allowed_codes','values':f['allowed_codes']})
                f['domain_checks']=rules;f['economic_unit_use_supported']=bool(f.get('conversion_confirmed',False));f['domain_rules_status']='ACTUAL_FIXTURE_EXECUTED_NOT_PRODUCTION'
                if rules and f['kind']=='decimal':
                    values,status,qc=convert(pa.array(['0','-1','1.5','9223372036854775808']),f);mask,_=domain_mask(values,rules);assert mask[1].as_py()!=0;assert status[2].as_py()!=0 or mask[2].as_py()!=0
                    if f.get('semantic_count_int64_target'):assert mask[3].as_py()!=0
                    cases.append({'table':t,'field':f['name'],'tokens':['0','-1','1.5','9223372036854775808'],'typed_values':values.to_pylist(),'parse_codes':status.to_pylist(),'domain_masks':mask.to_pylist(),'values_not_changed_by_domain_flag':True})
                if f['kind']=='decimal':
                    values,_,_=convert(pa.array(['1.000000000000000000000']),f);assert values[0].as_py() is not None
                counts+=1
            validate_rules(spec);adopted[t]=spec
    assert counts==117 and len(adopted)==8;assert adopted['daily']['fields'][0]['name']=='ticker'
    daily={f['name']:f for f in adopted['daily']['fields']};assert daily['marketcap']['scale_power10']==daily['ev']['scale_power10']==6
    for t in ['funds']:
        assert all(f['scale_power10']==0 for f in adopted[t]['fields'])
    for t,f in [('actions','value'),('insiders','transactionvalue')]:
        f=next(x for x in adopted[t]['fields'] if x['name']==f);assert f['scale_power10']==0 and not f['conversion_confirmed']
    atomic_json(HERE/'adopted_configs_117.json',{'version':'bounded117fieldconfig-adoption-v1','tables':adopted,'source_body_scans':0,'other_table_builds':0,'unsupported_domain_uses':'table-specificcontext/events/investor/instrument mapping not implemented byfundamentals executor;NOT_BUILT defaultblocks','actual_publication':'NULL','no_uniform_million_or_double_scale':True})
    atomic_json(HERE/'config_adoption_checks.json',{'fields':117,'tables':8,'actual_count_and_rownum_domain_fixtures':cases,'count_fields':sum(f.get('semantic_count_int64_target',False) for v in adopted.values() for f in v['fields']),'source_bindings':bindings,'production_scans':0})
    c=read_json(HERE/'production/catalog.json')
    for t,s in adopted.items():c['tables'][t].update(status='NOT_BUILT',config_status='ADOPTED_EXECUTABLE_FIELDS_ONLY_NO_TABLE_BUILD_AUTHORIZATION',config_path=str(HERE/'adopted_configs_117.json'),unit_version='permoduleconfirmedscale-onepass;dailyUSDmillion-toUSDnotlegacymillion',runtime_rules='declaredintegral/nonnegative/range/allowedcodes implementedandfixtureexecuted;no sourcebodyrun')
    atomic_json(HERE/'production/catalog.json',c);print('adopted117 disabled fieldconfigs; counts/rownum masks executed onfixtures;zero body scans')
if __name__=='__main__':main()
