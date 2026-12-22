"""Q17/Q19 only. Check whether transaction date is applicable before interpreting blanks."""
from pathlib import Path
from center import M,O,V,guard,check,read,sha,external_output_lock
from governance import RULE,WORK,QDIR,PLAN,FIELDS,QUEUE,SNAP,bind
from evidence import acquisition,save_new,commit
from normalize import connect,quote
import csv

RULES={
'目标':'区分没有交易、日期漏填和字段矛盾，保留原始行',
'范围':'insiders 全部年份，3/4/5 及修订，transactiondate 字段',
'业务边界':'无交易持仓不要求交易日期。交易日期适用性和持仓余额完整性分开，空余额不能证明未变。',
'输入':'冻结 ZIP、标准分区、官方 descriptions 代码及原条件命中索引',
'输出':'按原始主键重取字段规则与例外，按年、表单、证券取得或处置代码分类',
'判断规则':'仅 D/N 明示无交易且日期、代码、价格、金额均空、数量为零、前后余额均空或相同时，交易日期按供应商口径不适用；余额均空单报。其余按日期、代码和申报时序排查。',
'核验依据':'Sharadar insiders 字段原文和 SEC Form 3、4、5 的结构。独立 CSV 阅读器可证解析，不能证明申报事实。',
'容差':'原字符串精确核对，日期必须是有效的 YYYY-MM-DD。不得以零代空。',
'异常分类':'无交易条件符合时仅日期字段记 C，矛盾记 E，需有交易日却缺少、迟于申报及其他情况保留待核。未核身份和原件均不放行。',
'修复方法':'按 CIK、申报号、申报日期、修订、持有人和证券类别核对申报 XML 的 holding 或 transaction 节点',
'修复边界':'禁止填入申报日或更改申报原文，不自动改动可疑代码、余额或价格',
'关联影响':'Q17/Q19、内部人交易统计及持仓变化，禁止据此运行因子',
'独立验收':'ZIP 独立解析对账分组和异常键，复现旧条件全部命中，正常、边界与反例单测',
'失败恢复':'各输入绑定校验，比较失败不登记通过，保留历史索引并回查上游变化',
'完成条件':'本步骤仅验证字段适用性。申报逐项核实、独立覆盖和异常关闭前父任务仅部分完成',
'持续维护':'新版本、定义、证券类型、表单或判断条件改变时重验相关年份并保留原规则'}
CASE="""case
when securityadcode in ('N','D') then
    case when transactiondate='' and transactioncode='' and transactionshares='0'
              and transactionpricepershare='' and transactionvalue=''
              and sharesownedbeforetransaction=sharesownedfollowingtransaction
         then if(sharesownedbeforetransaction='','no_trade_balance_unknown','no_trade')
         else 'conflict' end
when securityadcode not in ('NA','ND','DA','DD') or securityadcode is null then 'unknown_code'
when transactiondate='' or try_cast(transactiondate as date) is null then 'missing'
when cast(transactiondate as date)>cast(date as date) then 'after_filing'
else 'dated' end"""
def test(db):
    fixtures=[
     ('N','','','0','1','1','no_trade'),
     ('D','','','0','','','no_trade_balance_unknown'),
     ('D','2019-12-31','','0','0','0','conflict'),
     ('N','','P','2','1','3','conflict'),
     ('DA','','A','1','0','1','missing'),
     ('NA','2020-02-30','A','1','0','1','missing'),
     ('ND','2020-02-02','S','1','2','1','after_filing'),
     ('DD','2020-02-01','S','1','2','1','dated'),
     ('NA','2020-01-31','A','0','0','0','dated'),
     ('U','','','0','','','unknown_code')]
    for *x,expected in fixtures:
        observed=db.execute(f"""select {CASE} from (select ? securityadcode,? transactiondate,? transactioncode,
        ? transactionshares,? sharesownedbeforetransaction,? sharesownedfollowingtransaction,
        '' transactionpricepershare,'' transactionvalue,'2020-02-01' as date)""",x).fetchall()[0][0]
        check(observed==expected,'regression '+expected)
    return len(fixtures)
def run():
    guard(WORK,8<<30)
    proof=acquisition()['tables']['insiders']
    plan=read(PLAN)
    check(plan['binding']==bind() and len(RULES)==16,'plan drift')
    for f in (FIELDS,QUEUE):check(sha(f)==plan['artifacts'][f.name],f.name)
    fields={f['field']:f['source'] for f in read(FIELDS) if f['table']=='insiders'}
    for marker in ('[D] Derivative; No Transaction','[N] Non-Derivative; No Transaction'):
        check(marker in fields['securityadcode']['description'],'code definition changed')
    check('If there has been a transaction' in fields['transactiondate']['description'],'date applicability')
    old_file=QDIR/'逐条检查/insiders.json'
    old=read(old_file)
    check(old['binding']['manifest']==proof['manifest'] and sha(Path(old['file']))==old['sha256'],'prior review drift')
    manifest=O/'02_标准化数据/insiders'/V/'manifest.json'
    check(sha(manifest)==proof['manifest'],'manifest')
    meta=read(manifest)
    with QUEUE.open(encoding='utf-8-sig') as f:
        jobs={r['id']:r for r in csv.DictReader(f) if r['dataset']=='insiders' and r['parent'] in ('Q17','Q19')}
    files=meta['files']
    check(len(jobs)==2*len(files) and all(files[j['input']]==j['expected_sha256'] for j in jobs.values()),'job set')
    check(all(sha(Path(p))==h for p,h in files.items()),'partition drift')
    script=Path(__file__)
    independent=script.with_name('replay_insider_dates.py')
    root=WORK/'内部人日期'
    raw=root/('原始包独立核验-'+sha(independent)[:16]+'.json')
    second=read(raw)
    check(second['program']==sha(independent) and second['archive']==proof['sha256'] and second['plan']==sha(PLAN),'raw check')
    out=root/sha(script)[:16]
    out.mkdir(exist_ok=True)
    cfg=dict(plan=sha(PLAN),version=RULE,snapshot=V,program=sha(script),archive=proof['sha256'],rule=RULES,sql=CASE,
             prior=sha(old_file),independent=sha(raw),expected=proof['rows'],partitions=files,
             fields={k:fields[k] for k in ('formtype','transactiondate','securityadcode')},
             sources=['https://sharadar.com/docs/insiders']+['https://www.sec.gov/files/form'+str(n)+'.pdf' for n in (3,4,5)])
    binding=save_new(out/'规则与范围.json',cfg)
    item=read(SNAP)['insiders']
    keys=','.join(map(quote,item['pk']))
    check(second['fields']==item['fields'] and item['pk']==old['binding']['pk'],'schema')
    with connect() as db:
        tests=test(db)
        db.read_parquet(list(files),hive_partitioning=False).create_view('source_rows')
        db.read_parquet(old['file'],hive_partitioning=False).create_view('alerts')
        db.execute(f"""create temp table classified as select {keys},substr(date,1,4) yr,securityadcode,transactiondate,transactioncode,
              {CASE} as reason,try_cast(transactionpricepershare as decimal(38,12))<0 as negative
              from source_rows""")
        groups=[list(x) for x in db.execute('select yr,formtype,securityadcode,reason,count(*) from classified group by all order by 1,2,3,4').fetchall()]
        check(groups==second['groups'] and sum(x[-1] for x in groups)==second['rows']==proof['rows'],'CSV mismatch')
        cases=[list(x) for x in db.execute(f"""select {keys},reason from classified where
            reason in ('conflict','missing','unknown_code','after_filing') or (formtype like '%3' and transactiondate<>'')
            or negative or (transactiondate<>'' and transactioncode='')""").fetchall()]
        check(sorted(cases)==second['exceptions'],'exception mismatch')
        date_bit=old['bits']['Q17_DATE']
        match=db.execute(f"""select count(*),countif(a.mask & {date_bit} <>0),
            countif((try_cast(c.transactiondate as date) is null or c.transactiondate>c.date)
            is distinct from coalesce(a.mask & {date_bit} <>0,false))
            from classified c left join alerts a using({keys})""").fetchall()[0]
        check(match==(proof['rows'],old['counts']['Q17_DATE'],0),'prior rule coverage')
        byyear=db.execute("""select yr,count(*),countif(reason='no_trade'),countif(reason='no_trade_balance_unknown'),
            countif(reason='conflict'),countif(reason='missing'),countif(reason='after_filing'),countif(negative),
            countif(formtype like '%3' and transactiondate<>''),countif(transactioncode='' and transactiondate<>''),
            countif(reason='unknown_code') from classified group by yr order by yr""").fetchall()
    checks=['rows','no_trade','no_trade_balance_unknown','conflict','missing','after_filing','negative_price','form3_dated','dated_without_code','unknown_code']
    byyear={yr:dict(zip(checks,counts,strict=True)) for yr,*counts in byyear}
    totals={k:sum(row[k] for row in byyear.values()) for k in checks}
    check(set(byyear)=={Path(p).parent.name[5:] for p in files},'year scope')
    check(sha(script)==cfg['program'] and sha(raw)==cfg['independent'] and all(sha(Path(p))==h for p,h in files.items()),'inputs changed')
    receipt=out/'日期适用性复核.json'
    report=dict(plan=sha(PLAN),version=RULE,snapshot=V,rule=binding,states={k:'PARTIAL' for k in jobs},
                tests=tests,prior_hits=match[1],prior_key_difference=match[2],byyear=byyear,totals=totals,
                detail=str(raw),detailed_sha256=sha(raw),exception_key_layout=item['pk']+['reason'],distinct_cases=len(cases),
                assessment='两条独立程序同源对账。仅按供应商口径解释交易日适用性，未按 SEC 申报原件核实所有交易，例外可重叠。仅受影响字段受此规则约束，未获得任何使用资格。')
    save_new(receipt,report)
    commit({k:('PARTIAL',receipt) for k in jobs})
    print(receipt,tests,totals,len(cases))
if __name__=='__main__':
    guard()
    with external_output_lock(M/'内部人日期复核.lock'):run()
