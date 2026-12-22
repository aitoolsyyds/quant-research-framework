"""Recheck 44 historical candidates. Keep rendered, tagged and restated evidence separate."""
import csv
import html
import json
import re
import zipfile
from collections import Counter
from decimal import Decimal
from pathlib import Path

from center import M, O, V, ROOT, guard, check, sha, read, external_output_lock
from evidence import acquisition, commit, save_new
from governance import PLAN, WORK, RULE, QUEUE, QDIR
from normalize import connect

INPUTS = {
    '候选更正复查.json':'4178c3b40fce92bfcf205844cb1c140df841bb911dc4d73ef6932c26d343ddc7',
    'Q13_vintages.json':'b83649c9a930dd6155c7c1aad95da0c7a4f1bfc0d8290ecf4c63ef1a4fd8cf20',
    'Q21_balance_overlay.json':'51734476b22ba994545f00caa2d943b8ce73adb16d0338488e00a066579718e2',
}
RULES = {
    '目标':'复查 44 条候选、132 个字段，区分单位、主体、报表展示与结构化冲突',
    '范围':'D005 原始候选键、12 份申报和 ASBP 修订，按字段与版本分开',
    '业务边界':'仅判断对应原件能支持什么。上市前主体不能自动传至合并后，MR 不复制 AR。',
    '输入':'冻结快照、原候选、历史更正层、SEC 申报正文、Companyfacts 和历史 FSDS 抽取',
    '输出':'逐键字段、原金额、候选、原件身份、单位、标签、独立检查、限制和待核项',
    '判断规则':'按 CIK、申报号、期末、币种、表单、标签定位，核实原列与备考列、非控股权益和当期版本',
    '核验依据':'SEC 原文与对应申报结构化证据，按同一来源链计数。只核对当前快照中的候选字段。',
    '容差':'十进制精确核对，不将千美元差额直接判为舍入。金额尺度来自表头和计量单位。',
    '异常分类':'冲突 E，重述范围待核 P，单来源或缺总额标签保留 D/P，任何类别均不直接发布',
    '修复方法':'原件明确列示和可比版本完整后另作隔离更正，重验单位、主体与下游',
    '修复边界':'不按差额倒推负债，不合并流动负债和总负债，不混用股东与含少数股东权益',
    '关联影响':'Q10、Q11、Q13、Q21、资产分母和相关衍生项。已有历史使用证据继续绑定原记录',
    '独立验收':'标准化键与原建议逐字段对账，重读 SEC 原件和原始事实包，检查错误列、单位和标签反例',
    '失败恢复':'任一证据改变即停止登记，保留原报告和旧更正层',
    '完成条件':'44 键 132 字段全部解释证据层级，未结项均不可发布。整表正式验收另行处理。',
    '持续维护':'新申报、新重述、主体关系、新历史到达证据均触发受影响键的重新判断',
}
LABELS = {
    'EVRL':[
        'March 31, 2024 Actual As Adjusted (Audited) Balance Sheet Data:',
        'Total assets (2) $ 56,435 $ 151,255,865 Total liabilities (3) $ 50,570 $ 6,167,400',
        'Shareholders’ equity (deficit) (5) $ 5,865 $ (4,911,535 )',
        'Melar Acquisition Corp. I BALANCE SHEET March 31, 2024 Assets: Deferred offering costs $ 56,435 Total Assets $ 56,435',
        'Accrued expenses $ 13,070 Promissory note – related party 37,500 Total Current Liabilities 50,570',
        'Total Shareholder’s Equity 5,865 Total Liabilities and Shareholder’s Equity $ 56,435',
    ],
    'SOFI':[
        'SOCIAL CAPITAL HEDOSOPHIA HOLDINGS CORP. V CONDENSED BALANCE SHEET SEPTEMBER 30, 2020',
        'Accrued offering costs $ 41,179 Advance from related party 5,000 Promissory note – related party 400,000 Total Current Liabilities 446,179',
        'Total Shareholders’ Equity 20,000 TOTAL LIABILITIES AND SHAREHOLDERS’ EQUITY $ 466,179',
    ],
    'VLDR':[
        'GRAF INDUSTRIAL CORP. CONDENSED BALANCE SHEET SEPTEMBER 30, 2018',
        'Accounts payable $ 3,044 Accrued expenses 103,500 Note payable and advance - related parties 130,100 Total current liabilities 236,644',
        "Total stockholder's equity 12,968 Total Liabilities and Stockholder's Equity $ 249,612",
    ],
    'CNTM':[
        'CONDENSED CONSOLIDATED BALANCE SHEETS AS OF SEPTEMBER 30, 2024 (UNAUDITED) AND DECEMBER 31, 2023 (AUDITED) (in thousands, except share and per share amounts)',
        'Total Assets $ 13,747 $ 13,157','Total liabilities 40,775 22,638',
        'Stockholders’ deficit (28,340) ( 21,438 ) Noncontrolling interests 1,311 ( 26 ) Total stockholders’ deficit (27,029)',
        'Balances, as of September 30, 2024 — $ — — $ — — $ — — $ — — $ — 21,124,057 $ 2 $ 11,425 $ ( 39,910 ) $ 144 $ ( 28,339 )',
    ],
}


def inspect_document(acc, info):
    p = ROOT/'因子历史库/公共输入/独立核验/20261212-r1/originals'/(acc+'.html')
    if not p.exists():
        p = ROOT/'因子历史库/公共输入/财报/差异更正-v1'/(acc+'.html')
    check(sha(p)==info['source_sha256'],'filing drift')
    path = '/'.join([str(int(info['cik'])),acc.replace('-',''),info['filing']['primaryDocument']])
    check(info['url']=='https://www.sec.gov/Archives/edgar/data/'+path,'filing identity')
    text = p.read_text(errors='replace')
    visible = ' '.join(html.unescape(re.sub(r'<[^>]+>',' ',text)).replace(chr(8203),'').split())
    labels = LABELS.get(info['ticker'],[])
    check(all(x in visible for x in labels),'missing or changed labels '+info['ticker'])
    result = dict(path=str(p),sha256=sha(p),labels=labels,positions=[visible.index(x) for x in labels])
    if info['ticker']=='CNTM':
        fact = re.search(r'<ix:nonFraction ([^>]*name="us-gaap:StockholdersEquity"[^>]*)>28339000</ix:nonFraction>',text)
        check(fact is not None,'CNTM inline tag')
        attrs = dict(re.findall(r'(\w+)="([^"]+)"',fact[1]))
        check(attrs['sign']=='-' and attrs.get('scale','0')=='0' and attrs['decimals']=='-3','scale or sign')
        check('id="'+attrs['unitRef']+'"><xbrli:measure>iso4217:USD</xbrli:measure>' in text, 'XBRL unit')
        check('id="'+attrs['contextRef']+'"><xbrli:entity><xbrli:identifier scheme="http://www.sec.gov/CIK">0001895249</xbrli:identifier></xbrli:entity><xbrli:period><xbrli:instant>2024-09-30</xbrli:instant>' in text, 'XBRL context')
        span = re.search(r'-sec-ix-hidden:'+re.escape(attrs['id'])+r'[^>]*><span[^>]*>\s*\(28,340\)',text)
        check(span is not None,'display to hidden reference')
        result.update(tag=attrs,display_usd=-28340000,tag_usd=-28339000,delta_usd=-1000,
                      disposition='同份申报的可见列与隐藏标签冲突，不用合并权益或少数股东权益配平')
    return result


def run():
    proof = acquisition()['tables']['fundamentals']
    check(all(sha(QDIR/name)==digest for name,digest in INPUTS.items()),'prior review')
    first, vintage, overlay = [read(QDIR/p) for p in INPUTS]
    check(first['summary']['input_sha256']==proof['sha256'] and len(first['rows'])==44,'archive or denominator')
    check(sha(QUEUE)==read(PLAN)['artifacts'][QUEUE.name], 'tasks')
    keys = {tuple(r['key']):r for r in first['rows']}
    check(len(keys)==44 and len(vintage['documents'])==12,'scope')
    manifest = O/'02_标准化数据/fundamentals'/V/'manifest.json'
    check(sha(manifest)==proof['manifest'],'manifest')
    files = read(manifest)['files']
    verify = {**files,**vintage['inputs'],**overlay['files']}
    out = WORK/'申报逐项核对'/'资产负债表'/sha(Path(__file__))[:16]
    guard(out,2**30)
    out.mkdir(exist_ok=True,parents=True)
    cfg = dict(plan=sha(PLAN),snapshot=V,version=RULE,rule=RULES,program=sha(Path(__file__)),
               evidence=INPUTS,files=verify,denominator=dict(rows=44,fields=132,documents=12),
               field_keys=[list(k) for k in sorted(keys)])
    binding = save_new(out/'规则与范围.json',cfg)
    check(all(sha(Path(p))==h for p,h in verify.items()), 'replay sources changed')
    cf = next(Path(p) for p in vintage['inputs'] if Path(p).name=='companyfacts.zip')
    docs, amounts = {}, {}
    with zipfile.ZipFile(cf) as z:
        for acc, info in vintage['documents'].items():
            docs[acc] = inspect_document(acc,info)
            record = json.loads(z.read('CIK'+info['cik']+'.json'),parse_float=Decimal)
            check(int(record['cik'])==int(info['cik']), 'CIK mismatch')
            for tag in ('Assets','Liabilities','LiabilitiesCurrent','StockholdersEquity'):
                facts = record['facts'].get('us-gaap',{}).get(tag,{}).get('units',{}).get('USD',[])
                selected = {Decimal(x['val']) for x in facts if x['accn']==acc and x['end']==info['period']
                            and x.get('start') is None and x['form']==info['filing']['form']}
                fsds = {Decimal(v) for v in (info['fsds'] or {}).get('values',{}).get(tag,[])}
                amounts[acc,tag] = (selected,fsds)
    with connect() as db:
        db.read_parquet(list(files),hive_partitioning=False).create_view('src')
        db.execute('create temp table expected(ticker varchar,dimension varchar,date varchar,reportperiod varchar)')
        db.executemany('insert into expected values (?,?,?,?)',list(keys))
        selected = db.sql('select ticker,dimension,date,reportperiod,assets,liabilities,equity from src join expected using(ticker,dimension,date,reportperiod)').fetchall()
        check(len(selected)==44 and {r[:4] for r in selected}==set(keys),'source keys')
        source = {(r[:4],f):v for r in selected for f,v in zip(['assets','liabilities','equity'],r[4:],strict=True)}
        changed = db.sql(f"""select ticker,dimension,date,reportperiod,field,original,replacement,accession,vintage
                            from read_parquet('{QDIR}/balance_changed.parquet') order by all""").fetchall()
    findings = []
    for r in vintage['rows']:
        key, field, acc = tuple(r['key']),r['field'],r['accession']
        ticker,dim,day,period = key
        info = vintage['documents'][acc]
        proposed = r['candidate']
        check((ticker,period)==(info['ticker'],info['period']) and keys[key]['accession']==acc, 'join')
        check(source[key,field]==r['old']==keys[key]['fields'][field]['latest']
              and proposed==keys[key]['fields'][field]['candidate'], 'field mismatch')
        a,b = amounts[acc,r['tag']]
        if dim.startswith('MR'):
            check(day==period,'MR date')
            status = 'RESTATEMENT_PENDING'
        elif a==b=={proposed}:
            status = 'ORIGINAL_TAG_MATCH'
        elif ticker=='CNTM' and field=='equity':
            check(a==b=={-28339000} and proposed==-28340000,'conflict drift')
            status = 'DISPLAY_TAG_CONFLICT'
        elif ticker=='EVRL':
            check(not a and not b and proposed==dict(assets=56435,liabilities=50570,equity=5865)[field],'actual column')
            status = 'ACTUAL_COLUMN_ONLY'
        elif ticker in ('SOFI','VLDR') and field=='liabilities':
            components = [41179,5000,400000] if ticker=='SOFI' else [3044,103500,130100]
            check(not a and not b and amounts[acc,'LiabilitiesCurrent']==({proposed},{proposed}) and
                  sum(components)==proposed,'current liability evidence')
            status = 'CURRENT_ONLY'
        else:
            raise ValueError('unclassified '+str(key))
        if dim.startswith('AR'):
            check(day==info['filing']['filingDate'],'AR date')
        findings.append(dict(**r,recheck=status,tag_values=[sorted(map(str,x)) for x in (a,b)],
                             accepted=info['filing']['acceptanceDateTime'],known_from=None,
                             different_later_tag=bool(r['other_later_values']),published=False))
    counts = dict(Counter(r['recheck'] for r in findings))
    check(len({(*r['key'],r['field']) for r in findings})==len(findings)==132,'coverage')
    check(counts==dict(ORIGINAL_TAG_MATCH=66,DISPLAY_TAG_CONFLICT=2,ACTUAL_COLUMN_ONLY=6,
                       CURRENT_ONLY=4,RESTATEMENT_PENDING=54),'scope change')
    original = {tuple(r['key'])+(r['field'],r['old'],r['candidate'],r['accession'])
                for r in findings if r['recheck']=='ORIGINAL_TAG_MATCH'}
    check(len(changed)==72 and original=={r[:8] for r in changed if r[-1]=='ORIGINAL'},'trial drift')
    amended = [list(r) for r in changed if r[-1]=='AMENDED']
    check(len(amended)==6 and all(r[0]=='ASBP' and r[7]=='0001641172-25-023566' and r[1] in ('MRQ','MRT')
          and r[3]=='2025-03-31' and r[6]==dict(assets=1965514,liabilities=9918256,equity=-7952742)[r[4]]
          for r in amended),'amendment separation')
    amendment = O/'01_原始数据源/SEC/原始申报文件/1847345/000164117225023566/form10-qa.htm'
    check(sha(amendment)==overlay['amendment']['sha256'],'amendment hash')
    check(all(sha(Path(p))==h for p,h in files.items()) and sha(Path(__file__))==cfg['program'], 'changed')
    with QUEUE.open(encoding='utf-8-sig') as f:
        years = {k[2][:4] for k in keys}
        states = {j['id']:'PARTIAL' for j in csv.DictReader(f) if j['dataset']=='fundamentals'
                  and j['parent'] in ('Q10','Q11','Q21') and Path(j['input']).parent.name[5:] in years}
    check(len(states)==3*len(years),'partitions')
    receipt = out/'候选逐字段核验.json'
    save_new(receipt,dict(plan=cfg['plan'],version=RULE,snapshot=V,states=states,rule=binding,files=docs,
                          counts=counts,fields=findings,amended_separate=amended,formal_changes=0,
                          limits='两个结构化处理路径属于同一 SEC 申报。备考列不可用。缺少供应商到达时间、完整主体与重述证据。ASBP 修订六项不计入原 132 字段。'))
    commit({k:(s,receipt) for k,s in states.items()})
    print(receipt,sha(receipt),counts,len(states))


if __name__=='__main__':
    guard()
    with external_output_lock(M/'候选更正复核.lock'):
        run()
