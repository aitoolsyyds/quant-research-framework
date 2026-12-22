"""Balance definitions against executable expressions from the official pinned JKP source."""
import ast
from copy import deepcopy
from fractions import Fraction
from hashlib import sha256
import json
from math import isclose
from pathlib import Path
import sys
from zipfile import ZipFile

from check_monthly_definitions import HERE,FACTORS,STAGE,AUTHORITY,AUX,REPO,COMMIT,cards
from check_fiscal_definitions import fiscal_fixture

MODULES={'D_JKP共享余额算子_v5','D_JKP组合余额算子_v6','helper6_run_v1'}
ASSET_GROWTH={'at_gr1','at_gr3'}
BALANCE={
    'at':'assets','act':'assetsc','lct':'liabilitiesc','lt':'liabilities','rect':'receivables','invt':'inventory',
    'che':'cashneq','ap':'payables','ivst':'investmentsc','ivao':'investmentsnc','intan':'intangibles','ppent':'ppnenet',
}
NOTION_NAMES={
    'at':'总资产','ca':'流动资产','cl':'流动负债','lt':'总负债','inv':'存货','rec':'应收账款','ap':'应付账款',
    'cash':'现金及短期投资','intan':'无形资产','lti':'非流动投资','sti':'短期投资','coa':'流动经营资产',
    'ncoa':'非流动经营资产','nca':'非流动资产','ncl':'非流动负债','nwc':'净营运资本','oa':'经营资产',
    'fna':'金融资产',
}
RATIO_PURPOSE={
    'inv_act':'衡量流动资产中的存货占比。',
    'rec_act':'衡量流动资产中的应收款占比。',
    'lt_ppen':'衡量总负债相对于净物业、厂房和设备的负担。',
    'cash_lt':'衡量现金及短期投资相对于总负债的覆盖程度。',
    'cl_lt':'衡量总负债中短期到期部分的比重。',
    'ca_cl':'衡量流动资产对流动负债的覆盖程度。',
    'cash_cl':'衡量现金及短期投资对流动负债的覆盖程度。',
    'cash_at':'衡量总资产中现金及短期投资占比。',
    'nwc_at':'衡量净营运资本占总资产的比例。',
    'caliq_cl':'衡量扣除存货后的流动资产对流动负债的覆盖程度。',
    'aliq_at':'衡量分级加权的资产流动性相对于一年前总资产的强度。',
}
HELPER_LAYERS=[
    {'ca_x','cl_x','at_x','fna_x'},
    {'ncl_x','coa_x','nwc_x','caliq_x'},
    {'nca_x','ncoa_x','aliq_x'},
    {'oa_x'},
]
HELPER_COLUMN={'at':'at_x','ca':'ca_x','cl':'cl_x','lt':'lt','inv':'invt','ap':'ap','cash':'che',
    'rec':'rect','intan':'intan','lti':'ivao','sti':'ivst','coa':'coa_x','ncoa':'ncoa_x','fna':'fna_x',
    'nwc':'nwc_x','nca':'nca_x','ncl':'ncl_x','oa':'oa_x'}


class AuthorBalance:
    def __init__(self):
        # Reuse the already installed project runtime. Only tiny synthetic frames are passed in.
        runtime=STAGE.parent/'阶段5顺序数据验收/B_全局清洗底座/engine_comparison_v1/runtime'
        sys.path.insert(0,str(runtime))
        try:
            import polars as pl
        finally:
            sys.path.remove(str(runtime))
        self.pl=pl
        with ZipFile(AUTHORITY/'jkp_official_pinned.zip') as z:
            self.raw=z.read(f'jkp-data-{COMMIT}/{AUX}')
        self.path=str(AUTHORITY/'jkp_official_pinned.zip')+'!'+AUX
        tree=ast.parse(self.raw)
        self.functions={n.name:n for n in tree.body if isinstance(n,ast.FunctionDef)}
        self.env=dict(pl=pl,col=pl.col,fl_none=lambda:pl.lit(None,dtype=pl.Float64))
        for name in ('safe_div','var_growth','chg_to_assets'):
            code=compile(ast.Module(body=[self.functions[name]],type_ignores=[]),self.path,'exec')
            exec(code,self.env)
        self.helper={}
        for node in ast.walk(tree):
            if isinstance(node,ast.Assign) and any(isinstance(v,ast.Name) and v.id=='helpers' for v in node.targets):
                for kw in ast.walk(node.value):
                    if isinstance(kw,ast.keyword) and any(kw.arg in g for g in HELPER_LAYERS):
                        assert kw.arg not in self.helper
                        self.helper[kw.arg]=kw
        assert set(self.helper)==set.union(*HELPER_LAYERS)
        self.ratios={}
        for fn in ('add_liq_and_efficiency_ratios','financial_soundness_and_misc_ratios_exps','create_acc_chars'):
            for n in ast.walk(self.functions[fn]):
                if isinstance(n,ast.Call) and isinstance(n.func,ast.Name) and n.func.id=='safe_div' and len(n.args)>2:
                    name=ast.literal_eval(n.args[2])
                    if name in RATIO_PURPOSE:
                        assert name not in self.ratios
                        self.ratios[name]=n
        assert set(self.ratios)==set(RATIO_PURPOSE)

    def eval(self,node):
        return eval(compile(ast.Expression(node),self.path,'eval'),self.env)

    def build_frame(self, values, *, broad, override=None):
        # 49 observation slots count calendar months. Only the last row and its exact annual
        # lags are used by these operators. Roll-forward between yearly reports is explicit.
        columns={'gvkey':['X']*49,'curcd':['USD']*49,'count':list(range(1,50))}
        for author_field,project_field in BALANCE.items():
            vals=[float(values['ARY',f'{2019-lag//12}-12-31',project_field]) for lag in reversed(range(49))]
            if author_field=='che' and broad:
                st=[float(values['ARY',f'{2019-lag//12}-12-31','investmentsc']) for lag in reversed(range(49))]
                vals=[c+s for c,s in zip(vals,st)]
            columns[author_field]=vals
        for f in ('aco','dlc','txp','lco','seq_x','dltt','lo','txditc'):
            columns[f]=[None]*49
        if override:
            for field,index,value in override:
                columns[field][index]=value
        frame=self.pl.DataFrame(columns)
        for layer in HELPER_LAYERS:
            frame=frame.with_columns([self.eval(self.helper[name].value).alias(name) for name in sorted(layer)])
        return frame

    def output(self,name,frame):
        if name in self.ratios:
            node=self.ratios[name];mode=ast.literal_eval(node.args[3]) if len(node.args)>3 else 1
            result=frame.select(self.eval(node)).to_series()[-1]
            logs={1:'分母必须非零。',3:'分母必须为正。',4:'用 12 个月前的分母，分母必须为正，至少 13 个月历槽。'}
            return result,node,logs[mode]
        base,suffix=name.split('_gr')
        horizon=int(suffix[0])*12
        scaled=suffix.endswith('a')
        method='chg_to_assets' if scaled else 'var_growth'
        expr=self.env[method](HELPER_COLUMN[base],horizon)
        result=frame.select(expr).to_series()[-1]
        note=f'滞后 {horizon} 个日历月，月历槽数必须大于 {horizon}。'
        return result,self.functions[method],note+('当前总资产必须为正。' if scaled else '滞后期基数必须为正。')


def main():
    sys.path.insert(0,str(STAGE/'B_REAL财报162共享接入_v36'))
    import bridge
    sys.path.insert(0,str(FACTORS/'因子定义修正'))
    from current import calculate_corrected
    from che_corrections_v1 import JKP_CASH_AFFECTED, VERSION

    sid,make_context,meta,values,selected=fiscal_fixture(bridge)
    # Keep fixtures internally plausible and keep the lagged computed denominators positive.
    increments={'assets':2400,'assetsc':600,'liabilities':1500,'liabilitiesc':200}
    for row in selected:
        if row['field'] in increments:
            key=(row['dimension'],row['reportperiod'],row['field'])
            values[key]+=increments[row['field']]
            row['value']=str(values[key])

    def context(rows=selected):
        x=make_context(rows)
        x.catalog=[r for r in x.catalog if r['dimension']=='ARY']
        return x

    baseline=context()
    author=AuthorBalance()
    reference={broad:author.build_frame(values,broad=broad) for broad in (False,True)}
    audits=json.loads((AUTHORITY/'逐项证据与未决口径.json').read_text())
    catalog=json.loads((STAGE/'D_REAL统一计算入口_v46/catalog.json').read_text())['records']
    jkp=cards();out={}
    for source_id,entry in catalog.items():
        if not source_id.startswith('JKP') or entry['batch_id']!='FISCAL162':
            continue
        name=source_id.split(':')[1]
        audit=audits[source_id];pin=audit.get('native_operator')
        if not pin or not (Path(pin['path']).parent.name in MODULES or name in ASSET_GROWTH):
            continue
        assert sha256(Path(pin['path']).read_bytes()).hexdigest()==pin['sha256']
        assert audit['catalog_contract_hash']==entry['contract_hash']
        cfg=bridge.SPECS[source_id]
        assert cfg['project_version']==entry['effective_project_version']
        fields=bridge.effective_fields(cfg)
        request=bridge.request(source_id,sid,'ARTIFICIAL')
        old=bridge.calculate(request,baseline,meta)
        value=Fraction(old['raw_exact']) if old['raw_exact'] is not None else None
        assert old['state']=='FINITE',(source_id,old['state'],old['reason'])
        original_expected,_,_=author.output(name,reference[False])
        assert isclose(float(value),original_expected,abs_tol=1e-12,rel_tol=1e-12),(source_id,value,original_expected)
        broad=source_id in JKP_CASH_AFFECTED
        wanted,node,guard=author.output(name,reference[broad])
        version=entry['effective_project_version']
        actual_fields=list(fields)
        boundary={}
        if broad:
            # Exercise the production-selected operator and its real quality-aware report context,
            # keeping the explicit corrected field overlay separate from the frozen replay.
            mod,operator=bridge.BASE.components(cfg)
            actual_fields=sorted(set(fields)|{'cashneq','investmentsc'})
            target=bridge.BASE.month('2019-12-31')

            def run_corrected(supply):
                reports={bridge.BASE.month(r['reportperiod']):supply.cells(
                    supply.selected['ARY',r['reportperiod']],'ARY',r['reportperiod'],actual_fields)
                    for r in supply.catalog}
                ctx=mod.PurposeContext(reports,target)
                result=calculate_corrected(source_id,ctx,count=target-min(reports)+1,original_calculate=operator.calculate)
                assert result['project_version']==VERSION
                return result,{u['field'] for u in ctx.used}

            result,used=run_corrected(baseline)
            if name=='caliq_cl':
                assert 'cashneq' not in used and 'investmentsc' not in used
                fallback_rows=deepcopy(selected)
                for fact in fallback_rows:
                    if fact['field']=='inventory' and fact['reportperiod']=='2019-12-31' and fact['dimension']=='ARY':
                        fact.update(value=None,status='missing_source',source_quality_state='SOURCE_NULL')
                fallback,used=run_corrected(context(fallback_rows))
                authored=author.build_frame(values,broad=True,override=[('invt',-1,None)])
                check_value,_,_=author.output(name,authored)
                assert isclose(float(fallback['raw']),check_value,abs_tol=1e-12,rel_tol=1e-12)
                boundary.update(known_inventory_null_uses_broad_cash_fallback=str(fallback['raw']))
            assert used>={'cashneq','investmentsc'}
            value=result['raw'];version=VERSION
        assert isclose(float(value),wanted,abs_tol=1e-12,rel_tol=1e-12),(source_id,value,wanted)
        altered=deepcopy(selected)
        essential='inventory' if name=='caliq_cl' else 'cashneq' if broad else fields[0]
        for row in altered:
            if row['field']==essential:
                row.update(value=None,status='HELD_UNKNOWN',source_quality_state='HELD')
        held=bridge.calculate(request,context(altered),meta)
        assert held['state']=='HELD' and held['raw_exact'] is None,(source_id,held['state'],held['reason'])
        if name in RATIO_PURPOSE:
            purpose=RATIO_PURPOSE[name]
        else:
            base,suffix=name.split('_gr')
            purpose=f'衡量{NOTION_NAMES[base]}在 {suffix[0]} 年内的'+('相对总资产变化。' if suffix.endswith('a') else '增长率。')
        model='项目从年报或季报的有效载体中选用，按报告后第 4 至 18 个日历月规则和可用时点判断。'
        if broad:
            model+='项目对作者 CHE 使用同口径现金等价物加短期投资，两字段都需要确认。'
        if name=='caliq_cl':
            model+='已知存货空值时按作者改用现金加应收。'
        if name in {'ca_cl','cl_lt','cash_cl','caliq_cl','aliq_at','nwc_at'} or name.startswith(('at_gr','ca_gr','cl_gr','nca_','ncl_','nwc_','oa_','coa_','ncoa_')):
            model+='综合余额采用确认的本地直接字段，无法重建作者备选字段时保留暂缓。'
        link=f'{REPO}/{AUX}#L{node.lineno}-L{node.end_lineno}'
        card=jkp[source_id]
        note=guard+model
        out[source_id]=dict(purpose=purpose,original_purpose=card['economic_explanation_zh'],
            formula=card['formula']['catalog_version_expression'],verified_formula=note,author=link,
            author_references=[link,f'{REPO}/{AUX}#L4792-L4885',f'{REPO}/{AUX}#L6128-L6220'],
            author_source_sha256=sha256(author.raw).hexdigest(),route_version=version,legacy_route_version=entry['effective_project_version'],
            native_operator=pin,actual_fields=actual_fields,field_roles=audit.get('native_role_bindings'),
            source_to_local_output=[{'project':x,'scalar_type':entry['raw_kind_contract']} for x in entry['components']],
            status='VERIFIED_WITH_PROJECT_CONVENTION',checks=[dict(actual=[str(value)],expected=wanted,
                tested_report_date='2019-12-31',original_value=old['raw_exact'],cash_mapping_applied=broad)],
            boundary=dict(boundary,unknown_field=essential,state=held['state'],reason=held['reason']),
            cloud_note=f'V1.2 定义验收。{purpose} {note} 版本 <code>{version}</code>。[作者源码]({link})。')
        print(source_id,flush=True)
    assert len(out)==47
    (HERE/'财报余额与增长47_当前权威定义.json').write_text(
        json.dumps(dict(definitions=out,full_history_run_started=False),ensure_ascii=False,indent=2)+'\n')


if __name__=='__main__':
    main()
