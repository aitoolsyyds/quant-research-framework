"""Audit JKP income ratios and changes against frozen executable author expressions."""
import ast
from copy import deepcopy
from fractions import Fraction
from hashlib import sha256
import json
from math import isclose
from pathlib import Path
import sys

from check_balance_definitions import AuthorBalance, fiscal_fixture
from check_monthly_definitions import HERE, FACTORS, STAGE, AUTHORITY, AUX, REPO, cards

GROUPS={'D_JKP流量增长算子_v12','D_JKP流量比率算子_v10','D_经营七项角色修正实现_v20','D_tax_pi真实有限分支_v17'}
FLOW={
    'sale':('sale_x','revenue','营业收入'),'cogs':('cogs','cor','营业成本'),
    'sga':('xsga','sgna','销售及管理费用'),'dp':('dp','depamor','折旧与摊销'),
    'tax':('txt','taxexp','所得税额'),'ebit':('ebit_x','ebit','息税前利润'),
    'ebitda':('ebitda_x','ebitda','息税折旧摊销前利润'),'gp':('gp_x','gp','毛利'),
}
RATIOS={
    'gp_at':('gp_x','at_x',1,'总资产毛利率'),'gp_atl1':('gp_x','at_x',4,'相对一年前总资产的毛利率'),
    'gp_ppen':('gp_x','ppent',1,'相对净物业厂房设备的毛利率'),'gp_sale':('gp_x','sale_x',1,'营业收入毛利率'),
    'ebit_at':('ebit_x','at_x',1,'总资产息税前利润率'),'ebit_sale':('ebit_x','sale_x',1,'营业收入息税前利润率'),
    'ebit_int':('ebit_x','xint',1,'息税前利润的利息覆盖率'),'ebitda_at':('ebitda_x','at_x',1,'总资产 EBITDA 比率'),
    'ebitda_ppen':('ebitda_x','ppent',1,'净物业厂房设备 EBITDA 比率'),'ebitda_sale':('ebitda_x','sale_x',1,'营业收入 EBITDA 比率'),
    'pi_sale':('pi_x','sale_x',1,'营业收入税前利润率'),'tax_pi':('txt','pi_x',3,'税前利润的有效所得税率'),
    'rd_at':('xrd','at_x',1,'总资产研发费用强度'),'rd_sale':('xrd','sale_x',1,'营业收入研发费用强度'),
    'op_at':('op_x','at_x',3,'研发加回后的总资产经营利润率'),
    'op_atl1':('op_x','at_x',4,'研发加回后相对一年前总资产的经营利润率'),
    'opex_at':('opex_x','at_x',1,'总资产经营成本强度'),
}
GROWTH={
    'opex':('opex_x','经营成本'),
    'ope':('ope_x','扣除利息后的经营盈余'),
}
NATIVE={
    'at_x':'assets','ppent':'ppnenet','xint':'intexp','pi_x':'ebt','xrd':'rnd',
    **{a:b for a,b,_ in FLOW.values()},
}


class IncomeOracle:
    def __init__(self, author):
        self.author=author
        def matches(n):
            return isinstance(n,ast.Call) and isinstance(n.func,ast.Name) and n.func.id=='safe_div'
        direct={}
        for func in author.functions.values():
            for node in ast.walk(func):
                if matches(node) and len(node.args)>=3 and isinstance(node.args[2],ast.Constant):
                    name=node.args[2].value
                    if name in RATIOS:
                        assert name not in direct
                        direct[name]=node
        self.direct=direct
        self.generated={}
        for func in author.functions.values():
            for n in ast.walk(func):
                if not isinstance(n,ast.Assign) or not isinstance(n.value,ast.ListComp) or not matches(n.value.elt):
                    continue
                targets={t.id for t in n.targets if isinstance(t,ast.Name)}
                if targets&{'c_ret_at','c_ret_ppent'}:
                    self.generated.update({k:n.value for k in targets&{'c_ret_at','c_ret_ppent'}})
        assert set(self.generated)=={'c_ret_at','c_ret_ppent'}
        self.helpers={}
        for func in author.functions.values():
            for n in ast.walk(func):
                if isinstance(n,ast.Assign) and any(isinstance(x,ast.Name) and x.id=='helpers' for x in n.targets):
                    for kw in ast.walk(n.value):
                        if isinstance(kw,ast.keyword) and kw.arg in ('op_x','ope_x','opex_x'):
                            self.helpers[kw.arg]=kw.value
        assert set(self.helpers)=={'op_x','ope_x','opex_x'}

    def frame(self,values,dimension,*,gross_fallback=False):
        last=2019*12+11 if dimension=='ARY' else 2020*12+5
        cols={'count':list(range(1,50)), 'gvkey':['Q']*49,'curcd':['USD']*49}
        def period(index):
            year,month=divmod(index,12)
            if dimension=='ARY':
                return f'{year}-12-31'
            return f'{year}-{month+1:02}-{30 if month in (5,8) else 31:02}'
        def read(field,m,aggregate):
            if dimension=='ARY':
                year,month=divmod(m,12)
                if month<11:
                    m=(year-1)*12+11
                return values[dimension,period(m),field]
            m-=(m+1)%3
            return sum(values[dimension,period(m-k),field] for k in (0,3,6,9)) if aggregate else values[dimension,period(m),field]
        months=range(last-48,last+1)
        for author_field,project in NATIVE.items():
            f=project
            for m in months:
                try:
                    if f=='gp' and (gross_fallback or dimension=='ARQ'):
                        val=read('revenue',m,True)-read('cor',m,True)
                    else:
                        val=read(f,m,f not in {'assets','ppnenet'})
                    cols.setdefault(author_field,[]).append(float(val))
                except KeyError:
                    cols.setdefault(author_field,[]).append(None)
        cols['xopr']=[None]*49
        xsga=[]
        for m in months:
            try:
                xsga.append(float(read('opex',m,True)))
            except KeyError:
                xsga.append(None)
        cols['nonproduction_opex_field']=xsga
        frame=self.author.pl.DataFrame(cols)
        # OPEX uses separately mapped supplier operating expense in this project.
        cost=self.author.eval(self.helpers['opex_x']).alias('opex_x')
        cost_frame=frame.rename({'xsga':'original_xsga','nonproduction_opex_field':'xsga'}).with_columns(cost)
        frame=cost_frame.rename({'xsga':'nonproduction_opex_field','original_xsga':'xsga'})
        return frame.with_columns([self.author.eval(self.helpers[n]).alias(n) for n in ('op_x','ope_x')])

    def output(self,name,frame):
        if name not in RATIOS:
            base,suffix=name.split('_gr')
            symbol,word=GROWTH[base] if base in GROWTH else (FLOW[base][0],FLOW[base][2])
            horizon=int(suffix[0])*12
            change=suffix.endswith('a')
            method='chg_to_assets' if change else 'var_growth'
            expression=self.author.env[method](symbol,horizon);node=self.author.functions[method]
            guard=f'滞后 {horizon} 个日历月，要求多于 {horizon} 个月历槽。'+('当前总资产必须为正。' if change else '滞后期基数必须为正。')
            description=f'衡量{word}在 {horizon//12} 年内的'+('变化占当期总资产的比例。' if change else '增长率。')
        else:
            num,den,mode,description=RATIOS[name]
            if name in self.direct:
                node=self.direct[name]
                assert [ast.literal_eval(x) for x in node.args]==([num,den,name,mode] if mode!=1 else [num,den,name])
                expression=self.author.eval(node)
            else:
                assert mode==1
                node=self.generated['c_ret_ppent' if den=='ppent' else 'c_ret_at']
                expression=next(x for x in self.author.eval(node) if x.meta.output_name()==name)
            guard={1:'分母须非零。',3:'分母须为正。',4:'分母为 12 个月前总资产且必须为正，窗口至少 13 个月历槽。'}[mode]
            description='衡量'+description+'。'
        return frame.select(expression).to_series()[-1],node,guard,description


def main():
    sys.path.insert(0,str(STAGE/'B_REAL财报162共享接入_v36'))
    import bridge
    sid,make_context,meta,values,selected=fiscal_fixture(bridge)
    def context(dim, selected_rows=selected):
        c=make_context(selected_rows)
        c.catalog=[r for r in c.catalog if r['dimension']==dim]
        return c
    author=AuthorBalance();oracle=IncomeOracle(author)
    registry=json.loads((STAGE/'D_REAL统一计算入口_v46/catalog.json').read_text())['records']
    all_audits=json.loads((AUTHORITY/'逐项证据与未决口径.json').read_text())
    outputs={};jkp=cards()
    frames={dim:oracle.frame(values,dim) for dim in ('ARY','ARQ')}
    fixtures={dim:context(dim) for dim in frames}
    for source_id,cfg in bridge.SPECS.items():
        if not source_id.startswith('JKP') or Path(cfg['operator']['path']).parent.name not in GROUPS:
            continue
        audit=all_audits[source_id];entry=registry[source_id];name=source_id.split(':')[1]
        assert cfg['project_version']==entry['effective_project_version'] and entry['contract_hash']==audit['catalog_contract_hash']
        assert sha256(Path(cfg['operator']['path']).read_bytes()).hexdigest()==cfg['operator']['sha256']
        request=bridge.request(source_id,sid,'ARTIFICIAL')
        fields=bridge.effective_fields(cfg);checks=[];current_seen={}
        for dim,frame in frames.items():
            want,node,guard,purpose=oracle.output(name,frame)
            obs=bridge.calculate(request,fixtures[dim],meta)
            assert obs['state']=='FINITE' and isclose(float(Fraction(obs['raw_exact'])),want,abs_tol=1e-12,rel_tol=1e-12),(
                source_id,dim,obs['state'],obs['reason'],obs['raw_exact'],want)
            assert obs['details']['branches'][dim]['reportperiod']==('2019-12-31' if dim=='ARY' else '2020-06-30')
            checks.append(dict(expected=want,actual=[obs['raw_exact']],dimension=dim))
            if dim=='ARY':
                current_seen={x['field'] for x in obs['used'] if x.get('requested_field')!='ROW_MEMBERSHIP_ONLY'}
        field='gp' if name.startswith('gp_') else sorted(current_seen)[0]
        bad=deepcopy(selected)
        for fact in bad:
            if fact['field']==field and fact['dimension']=='ARY':
                fact.update(value=None,status='HELD_UNKNOWN',source_quality_state='HELD')
        held=bridge.calculate(request,context('ARY',bad),meta)
        assert held['state']=='HELD' and held['raw_exact'] is None,(source_id,held['state'],held['reason'])
        proof=dict(unknown_field=field,reason=held['reason'])
        if name in ('gp_at','gp_gr1a'):
            bad=deepcopy(selected)
            for fact in bad:
                if fact['field']=='gp' and fact['dimension']=='ARY':
                    fact.update(value=None,status='missing_source',source_quality_state='SOURCE_NULL')
            fallback=bridge.calculate(request,context('ARY',bad),meta)
            alt=oracle.frame(values,'ARY',gross_fallback=True)
            alt_want,*_=oracle.output(name,alt)
            assert fallback['state']=='FINITE' and isclose(float(Fraction(fallback['raw_exact'])),alt_want,abs_tol=1e-12)
            proof.update(known_annual_GP_null_uses_revenue_less_cost=fallback['raw_exact'])
        if name in ('ebit_int','tax_pi'):
            d='intexp' if name=='ebit_int' else 'ebt'
            bad=deepcopy(selected)
            for fact in bad:
                if fact['field']==d and fact['dimension']=='ARY' and fact['reportperiod']=='2019-12-31':
                    fact['value']='-5'
            row=bridge.calculate(request,context('ARY',bad),meta)
            x=author.pl
            den=RATIOS[name][1]
            changed=frames['ARY'].with_columns(x.when(x.col('count')==49).then(-5.).otherwise(x.col(den)).alias(den))
            want,*_=oracle.output(name,changed)
            if name=='ebit_int':
                assert row['state']=='FINITE' and float(Fraction(row['raw_exact']))==want<0
            else:
                assert row['state']=='SOURCE_NULL' and row['raw_exact'] is None and want is None
            proof.update(negative_denominator_state=row['state'])
        note=guard+' 年度用年报流量。季度路径按严格连续四个离散季汇总流量，资产用期末余额。项目按财报模型和输入可用时点选择版本。'
        if name.startswith('gp_'):
            note+=' 年报缺毛利时以营业收入减营业成本，季度用四季收入减四季成本。'
        if name.startswith('opex_'):
            note+=' 项目用 Sharadar 营业成本加已核为不含营业成本的费用字段重建作者费用口径。'
        if name.startswith('op_'):
            note+=' 经营利润用 EBITDA 加研发，作者明确的已知研发空值允许加零。'
        if name.startswith('ope_'):
            note+=' 经营盈余用 EBITDA 减利息支出，保留符号。'
        link=f'{REPO}/{AUX}#L{node.lineno}-L{node.end_lineno}'
        card=jkp[source_id];version=cfg['project_version']
        outputs[source_id]=dict(purpose=purpose,original_purpose=card['economic_explanation_zh'],
            formula=card['formula']['catalog_version_expression'],verified_formula=note,author=link,
            author_references=[link,f'{REPO}/{AUX}#L4792-L4884',f'{REPO}/{AUX}#L5910-L5969'],
            author_source_sha256=sha256(author.raw).hexdigest(),route_version=version,native_operator=cfg['operator'],
            actual_fields=fields,field_roles=cfg['role_bindings'],
            source_to_local_output=[{'project':x,'scalar_type':entry['raw_kind_contract']} for x in entry['components']],
            status='VERIFIED_WITH_PROJECT_CONVENTION',checks=checks,boundary=proof,
            cloud_note=f'V1.2 定义验收。{purpose} {note} 版本 <code>{version}</code>。[作者源码]({link})。')
        print(source_id,flush=True)
    assert len(outputs)==37
    (HERE/'收益费用与流量37_当前权威定义.json').write_text(
        json.dumps(dict(definitions=outputs,full_history_run_started=False),ensure_ascii=False,indent=2)+'\n')


if __name__=='__main__':
    main()
