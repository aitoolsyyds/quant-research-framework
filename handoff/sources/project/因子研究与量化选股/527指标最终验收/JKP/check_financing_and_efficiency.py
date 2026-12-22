"""Compare JKP financing, efficiency, and remaining accounting definitions."""
import ast
from copy import deepcopy
from datetime import date
from fractions import Fraction
from hashlib import sha256
import json
from math import isclose
from pathlib import Path
import sys

from check_balance_definitions import AuthorBalance, fiscal_fixture
from check_monthly_definitions import HERE, FACTORS, STAGE, AUTHORITY, AUX, REPO, cards

GROUPS={'D_JKP效率周转算子_v11','D_CCC真实有限分支_v13','D_JKP预期现金流算子_v14','D_JKP净融资派现算子_v15',
        'D_dsale_dinv真实有限分支_v16','D_JKP长变化单季统计算子_v18'}
SINGLE_QUARTER={'saleq_gr1','ocfq_saleq_std','saleq_su'}
FLOW={'sale_x':'revenue','cogs':'cor','xsga':'sgna','gp_x':'gp','xrd':'rnd',
      'ebitda_x':'ebitda','oancf':'ncfo','fincf':'ncff','source_eq':'ncfcommon',
      'source_db':'ncfdebt','source_div':'ncfdiv'}
BALANCE={'at_x':'assets','ca_x':'assetsc','cl_x':'liabilitiesc','invt':'inventory','ap':'payables','rect':'receivables'}
RATIO_DIRECT={'sale_nwc','profit_cl','ocf_at','ocf_cl','ocf_sale'}
ISSUANCE={'eqnetis':'净股权发行','dbnetis':'净债务发行','netis':'债务与股权净融资','eqnpo':'股权净派现',
          'fincf':'筹资活动净现金流','ocf':'经营活动净现金流'}
EFFICIENCY={
    'at_turnover':('衡量营业收入相对于平均总资产的周转速度。','当期营业收入除以本期和一年前总资产的均值。'),
    'ap_turnover':('衡量应付账款的周转速度。','用营业成本加存货同比变化，除以本期和一年前应付账款的均值。'),
    'inv_turnover':('衡量存货周转速度。','营业成本除以本期和一年前存货的均值。'),
    'rec_turnover':('衡量应收账款回收速度。','营业收入除以本期和一年前应收账款的均值。'),
    'ap_days':('衡量应付账款的平均付款天数。','本期和一年前应付账款的均值乘 365，再除以营业成本。'),
    'inv_days':('衡量存货占用天数。','本期和一年前存货的均值乘 365，再除以营业成本。'),
    'rec_days':('衡量应收账款的回收天数。','本期和一年前应收账款的均值乘 365，再除以营业收入。'),
    'cash_conversion':('衡量经营现金从存货投入到回收的周期。','存货天数加应收天数减应付天数，负值为空。'),
}
DIFFERENCES={
    'dsale_dinv':('sale_x','invt','营业收入与存货的超预期变动差'),
    'dsale_drec':('sale_x','rect','营业收入与应收账款的超预期变动差'),
    'dgp_dsale':('gp_x','sale_x','毛利与营业收入的超预期变动差'),
    'dsale_dsga':('sale_x','xsga','营业收入与销售及管理费用的超预期变动差'),
}
LONG_CHANGES={'gmar_ch5':('gp_x','sale_x','毛利率'),'gpoa_ch5':('gp_x','at_x','总资产毛利率'),
              'cfoa_ch5':('ocf_x','at_x','总资产经营现金流比率')}
RATIO_TEXT={
    'sale_nwc':('营业收入相对净营运资本的周转强度','营业收入除以流动资产减流动负债，分母必须为正。'),
    'profit_cl':('经营获利相对流动负债的覆盖程度','EBITDA 除以流动负债，分母必须非零。'),
    'ocf_at':('经营现金流占总资产的比例','经营现金流除以总资产，分母必须为正。'),
    'ocf_cl':('经营现金流相对流动负债的覆盖程度','经营现金流除以流动负债，分母必须非零。'),
    'ocf_sale':('营业收入转化为经营现金流的比率','经营现金流除以营业收入，分母必须非零。'),
}


class AccountingOracle:
    def __init__(self, author):
        self.author=author
        self.functions=author.functions
        self.env=author.env
        helpers={'sum_sas','sub_sas','mean_year','temp_liq_rat','temp_rat_other','temp_rat_other_spc',
                 'chg_to_exp','chg_var1_to_var2','standardized_unexpected','volq'}
        for name in helpers:
            exec(compile(ast.Module(body=[self.functions[name]],type_ignores=[]),author.path,'exec'),self.env)
        aliases={*DIFFERENCES,*EFFICIENCY,*RATIO_DIRECT,'saleq_gr1','ocf_at_chg1','rd5_at'}
        self.exprs={}
        for func in self.functions.values():
            for node in ast.walk(func):
                if isinstance(node,ast.keyword) and node.arg in aliases:
                    self.exprs[node.arg]=node.value
                    continue
                if not isinstance(node,ast.Call):
                    continue
                if (isinstance(node.func,ast.Attribute) and node.func.attr=='alias' and len(node.args)==1
                    and isinstance(node.args[0],ast.Constant)):
                    name=node.args[0].value
                elif (isinstance(node.func,ast.Name) and node.func.id in {'safe_div','temp_liq_rat','temp_rat_other'} and
                      len(node.args)>=3 and isinstance(node.args[2],ast.Constant)):
                    name=node.args[2].value
                else:
                    continue
                if name in aliases:
                    assert name not in self.exprs or self.exprs[name] is node
                    self.exprs[name]=node
        assert aliases==set(self.exprs),aliases-set(self.exprs)
        self.helper={}
        wanted={'eqis_x','eqbb_x','div_x','eqnetis_x','eqnpo_x','dstnetis_x','dltnetis_x','dbnetis_x','netis_x','ocf_x','fincf_x','nwc_x'}
        for node in ast.walk(self.functions['add_helper_vars']):
            if isinstance(node,ast.keyword) and node.arg in wanted:
                assert node.arg not in self.helper
                self.helper[node.arg]=node.value
            if isinstance(node,ast.Assign) and len(node.targets)==1 and isinstance(node.targets[0],ast.Name) and node.targets[0].id in ('c1','c2'):
                self.env[node.targets[0].id]=author.eval(node.value)
        assert set(self.helper)==wanted
        self.generated=None
        for func in self.functions.values():
            for n in ast.walk(func):
                if isinstance(n,ast.Assign) and any(isinstance(t,ast.Name) and t.id=='c_iss_eqp' for t in n.targets):
                    self.generated=n.value
        assert self.generated is not None
        self.env['aux_iss_eqp']=['fincf','netis','eqnetis','dbnetis','eqnpo']

    def frame(self,values,dim):
        t=2019*12+11 if dim=='ARY' else 2020*12+5
        months=range(t-72,t+1)
        cols={'gvkey':['X']*73,'curcd':['USD']*73,'count':list(range(1,74)),'datadate':list(months)}

        def field(m,native,flow=False):
            if dim=='ARY':
                year,month=divmod(m,12)
                return values[dim,f'{year-(month<11)}-12-31',native]
            current=m-(m+1)%3
            def quarter(k):
                y,mo=divmod(k,12)
                return values[dim,f'{y}-{mo+1:02}-{31 if mo in (2,11) else 30:02}',native]
            return sum(quarter(current-lag) for lag in (0,3,6,9)) if flow else quarter(current)

        mapping={**BALANCE,**FLOW}
        for label,native in mapping.items():
            vals=[]
            for m in months:
                try:
                    if label=='gp_x' and dim=='ARQ':
                        val=field(m,'revenue',True)-field(m,'cor',True)
                    else:
                        val=field(m,native,label in FLOW)
                    vals.append(float(val))
                except KeyError:
                    vals.append(None)
            cols[label]=vals
        for label,native in [('sale_qtr','revenue'),('ocf_qtr','ncfo')]:
            vals=[]
            for m in months:
                try:
                    vals.append(float(field(m,native)) if dim=='ARQ' else None)
                except KeyError:
                    vals.append(None)
            cols[label]=vals
        p=self.author.pl
        frame=p.DataFrame(cols,schema_overrides={'sale_qtr':p.Float64,'ocf_qtr':p.Float64})
        c=p.col;lit=p.lit
        # Construct independent CRSP/Compustat-side issuance/payout inputs from matched synthetic
        # net cash flows. Positive author dividends represent cash paid.
        frame=frame.with_columns(sstk=c('source_eq')+100,prstkc=lit(100.),purtshr=lit(0.),
            dltis=c('source_db')/2+30,dltr=lit(30.),dlcch=c('source_db')/2,ltdch=lit(None,dtype=p.Float64),
            dltt=lit(None,dtype=p.Float64),dlc=lit(None,dtype=p.Float64),dvt=-c('source_div'),dv=-c('source_div'),
            ni_x=lit(None,dtype=p.Float64),oacc_x=lit(None,dtype=p.Float64),dp=lit(None,dtype=p.Float64),
            wcapt=lit(None,dtype=p.Float64),fiao=lit(None,dtype=p.Float64),txbcof=lit(None,dtype=p.Float64))
        for layer in (
            ('eqis_x','eqbb_x','div_x','dstnetis_x','dltnetis_x','ocf_x','nwc_x'),
            ('eqnetis_x','dbnetis_x'),('netis_x','eqnpo_x'),('fincf_x',),
        ):
            frame=frame.with_columns([self.author.eval(self.helper[n]).alias(n) for n in layer])
        return frame

    def result(self, name, frame):
        a=self.author
        if name in EFFICIENCY:
            for needed in ('inv_days','rec_days','ap_days'):
                frame=frame.with_columns(a.eval(self.exprs[needed]))
            node=self.functions['temp_rat_other_spc'] if name=='ap_turnover' else self.exprs[name]
            expr=self.env['temp_rat_other_spc']() if name=='ap_turnover' else a.eval(node)
            purpose,formula=EFFICIENCY[name]
            formula+=' 须多于 12 个月历槽。期均余额可用已知的两个端点之一，分母不得为零。'
        elif name in DIFFERENCES:
            n,d,word=DIFFERENCES[name];node=self.exprs[name]
            frame=frame.with_columns(self.env['chg_to_exp'](n),self.env['chg_to_exp'](d))
            expr=a.eval(node);purpose='衡量'+word+'。'
            formula='分别用当期数除以 12 与 24 月前值的平均数再减一，两项相减。窗口多于 24 个日历月，两基数均为正。'
        elif name in LONG_CHANGES:
            n,d,word=LONG_CHANGES[name];node=self.functions['chg_var1_to_var2']
            frame=self.env['chg_var1_to_var2'](frame,name,n,d,60);expr=self.author.pl.col(name)
            purpose='衡量'+word+'的五年变化。'
            formula='当前与 60 月前的比率相减，当前及过去分母须正，至少 61 个月历槽。'
        elif name in RATIO_DIRECT:
            node=self.exprs[name];expr=a.eval(node);p,f=RATIO_TEXT[name];purpose='衡量'+p+'。';formula=f
        elif name=='saleq_su':
            node=self.functions['standardized_unexpected']
            frame=self.env['standardized_unexpected'](frame,'sale_qtr',8,6)
            expr=a.pl.col('sale_qtr_su')
            purpose='衡量本季度销售同比变化相对历史正常变化的意外程度。'
            formula='单季同比变化减此前八个季度同比变化的均值，再除其样本标准差。至少七个历史同比差值和 37 个月历槽。零波动为空。'
        elif name=='ocfq_saleq_std':
            node=self.functions['volq']
            frame=frame.with_columns(self.env['safe_div']('ocf_qtr','sale_qtr','__ocfq_saleq',3))
            frame=self.env['volq'](frame,name,'__ocfq_saleq',16,8);expr=a.pl.col(name)
            purpose='衡量单季经营现金流占销售的比例在历史上的波动。'
            formula='取最近 16 个季度、至少 8 个有效季度的比例做样本标准差，至少 46 个月历槽，季度营业收入为正。'
        elif name=='saleq_gr1':
            node=self.exprs[name];expr=a.eval(node)
            purpose='衡量单季营业收入的同比增长率。'
            formula='用当季除以上年同季营业收入再减一，至少 13 个月历槽，上年分母须正。'
        elif name=='rd5_at':
            node=self.exprs[name];expr=a.eval(node)
            purpose='衡量过去五年研发投入形成的研发资本相对于当前总资产的规模。'
            formula='研发费用按当前和 12、24、36、48 月前以 1、0.8、0.6、0.4、0.2 加权求和再除总资产。需 49 个月历槽、五个有效研发值及正总资产。'
        elif name=='ocf_at_chg1':
            node=self.exprs[name]
            frame=frame.with_columns(a.eval(self.exprs['ocf_at']))
            expr=a.eval(node)
            purpose='衡量总资产经营现金流比率的同比变化。'
            formula='本期经营现金流除以总资产，减 12 月前同一比率。两期总资产均为正且须多于 12 个月历槽。'
        elif name.endswith('_at'):
            node=self.generated;expr=next(x for x in a.eval(node) if x.meta.output_name()==name)
            purpose='衡量'+ISSUANCE[name[:-3]]+'相对总资产的占比。'
            formula='对应净金额除以当期总资产，分母不得为零。'
        else:
            base,suffix=name.split('_gr')
            h=int(suffix[0])*12
            node=self.functions['chg_to_assets'];expr=self.env['chg_to_assets'](base+'_x',h)
            purpose='衡量'+ISSUANCE[base]+f'过去 {h//12} 年的变化相对总资产的幅度。'
            formula=f'当前净金额减 {h} 月前同一金额，再除以本期总资产。须多于 {h} 个月历槽且当期总资产为正。'
        return frame.select(expr).to_series()[-1],node,purpose,formula


def main():
    sys.path.insert(0,str(STAGE/'B_REAL财报162共享接入_v36'))
    import bridge
    sid,make_context,meta,values,selected=fiscal_fixture(bridge,first_year=2013)
    shifts={'assets':3000,'assetsc':900,'liabilitiesc':350,'payables':-450,'ncfdiv':-2000}
    for row in selected:
        f=row['field'];key=(row['dimension'],row['reportperiod'],f)
        rp=date.fromisoformat(row['reportperiod'])
        value=values[key]+shifts.get(f,0)
        if f in ('revenue','ncfo'):
            value+=(rp.year-2013)**3+(rp.month//3)**2*4
        values[key]=value;row['value']=str(value)

    def context(dim,rows=selected):
        c=make_context(rows)
        c.catalog=[r for r in c.catalog if r['dimension']==dim]
        return c

    author=AuthorBalance();oracle=AccountingOracle(author)
    frames={dim:oracle.frame(values,dim) for dim in ('ARY','ARQ')}
    ctx={dim:context(dim) for dim in frames}
    registry=json.loads((STAGE/'D_REAL统一计算入口_v46/catalog.json').read_text())['records']
    all_audits=json.loads((AUTHORITY/'逐项证据与未决口径.json').read_text())
    outputs={};jkp=cards()
    for source_id,cfg in bridge.SPECS.items():
        if not source_id.startswith('JKP') or Path(cfg['operator']['path']).parent.name not in GROUPS:
            continue
        audit=all_audits[source_id];entry=registry[source_id]; name=source_id.split(':')[1]
        assert cfg['project_version']==entry['effective_project_version'] and entry['contract_hash']==audit['catalog_contract_hash']
        assert sha256(Path(cfg['operator']['path']).read_bytes()).hexdigest()==cfg['operator']['sha256']
        request=bridge.request(source_id,sid,'ARTIFICIAL')
        fields=bridge.effective_fields(cfg);checks=[];used={}
        for dim,frame in frames.items():
            ref,node,purpose,definition=oracle.result(name,frame)
            result=bridge.calculate(request,ctx[dim],meta)
            if name in SINGLE_QUARTER and dim=='ARY':
                assert result['state']=='SOURCE_NULL' and result['raw_exact'] is None and ref is None
            else:
                assert ref is not None and result['state']=='FINITE' and isclose(float(Fraction(result['raw_exact'])),ref,abs_tol=1e-11,rel_tol=1e-11),(
                    source_id,dim,ref,result['raw_exact'],result['state'],result['reason'],str(result['details'])[:300])
                used[dim]={r['field'] for r in result['used'] if r.get('requested_field')!='ROW_MEMBERSHIP_ONLY'}
            checks.append(dict(expected=ref,actual=[result['raw_exact']],dimension=dim,state=result['state']))
        dim='ARQ' if name in SINGLE_QUARTER else 'ARY'
        field=sorted(used[dim])[0]
        bad=deepcopy(selected)
        for row in bad:
            if row['field']==field and row['dimension']==dim:
                row.update(value=None,status='HELD_UNKNOWN',source_quality_state='HELD')
        got=bridge.calculate(request,context(dim,bad),meta)
        assert got['state']=='HELD' and got['raw_exact'] is None,(source_id,got['state'],got['reason'])
        boundary=dict(unknown_field=field,dimension=dim,reason=got['reason'])
        if name in ('cash_conversion','eqnpo_at','saleq_su','ocfq_saleq_std'):
            extra=deepcopy(selected)
            if name in ('cash_conversion','eqnpo_at'):
                edge_field,value=('payables','100000') if name=='cash_conversion' else ('ncfdiv','5')
                for fact in extra:
                    if fact['field']==edge_field and fact['dimension']=='ARY':
                        fact['value']=value
                checked=bridge.calculate(request,context('ARY',extra),meta)
                state='SOURCE_NULL' if name=='cash_conversion' else 'HELD'
                assert checked['state']==state and checked['raw_exact'] is None
                boundary.update({f'{edge_field}_edge':checked['state']})
            else:
                edge_field='revenue'
                # Keep fewer than the required quarterly pairs using known missing observations,
                # while leaving the present quarter and its one-year comparison undisturbed.
                past=[(y,m) for y in range(2016,2021) for m in (3,6,9,12) if (y,m)<(2020,6)]
                blocked=set(past[-12:])-{(2019,6)}
                for fact in extra:
                    d=date.fromisoformat(fact['reportperiod'])
                    if fact['dimension']=='ARQ' and fact['field']==edge_field and (d.year,d.month) in blocked:
                        fact.update(value=None,status='missing_source',source_quality_state='SOURCE_NULL')
                checked=bridge.calculate(request,context('ARQ',extra),meta)
                assert checked['state']=='SOURCE_NULL' and checked['raw_exact'] is None
                boundary.update(insufficient_quarterly_pairs=checked['state'])
        note=definition+' 项目依财报可用时点和模型月份选择载体。'
        if name in SINGLE_QUARTER:
            note+=' 使用实际可确认的单季字段。年报不作为单季流量替代。'
        else:
            note+=' 年度采用年报流量，季报采用四个连续单季的合计。余额取期末。'
        if name.startswith(('eqnetis_','dbnetis_','eqnpo_','netis_')):
            note+=' 作者从发行、回购、债务和股利明细构造，中间条件不能从本供应商全部重建。项目采用可核的净股权与净债务现金流。'
            if name.startswith('eqnpo_'):
                note+=' 以已核实的负号股利付现转正，再减净股权发行。符号不清时暂缓。'
        if name.startswith(('ocf_','cfoa_','fincf_','ocfq_')):
            note+=' 采用供应商可确认的经营或筹资活动净现金流，缺乏可核的作者回退细项时暂缓。'
        link=f'{REPO}/{AUX}#L{node.lineno}-L{node.end_lineno}'
        card=jkp[source_id];version=cfg['project_version']
        outputs[source_id]=dict(purpose=purpose,original_purpose=card['economic_explanation_zh'],
            formula=card['formula']['catalog_version_expression'],verified_formula=note,author=link,
            author_references=[link]+[x['url'] for x in audit['author_references']],
            author_source_sha256=sha256(author.raw).hexdigest(),route_version=version,native_operator=cfg['operator'],
            actual_fields=fields,field_roles=cfg['role_bindings'],
            source_to_local_output=[{'project':x,'scalar_type':entry['raw_kind_contract']} for x in entry['components']],
            status='VERIFIED_WITH_PROJECT_CONVENTION',checks=checks,boundary=boundary,
            cloud_note=f'V1.2 定义验收。{purpose} {note} 版本 <code>{version}</code>。[作者源码]({link})。')
        print(source_id,flush=True)
    assert len(outputs)==42
    (HERE/'融资周转与现金流42_当前权威定义.json').write_text(
        json.dumps(dict(definitions=outputs,full_history_run_started=False),ensure_ascii=False,indent=2)+'\n')


if __name__=='__main__':
    main()
