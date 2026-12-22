"""Independent annual USD context review. Normalize XML whitespace only, never change end dates."""
from fy_legacy_v321 import OUT as PRIOR,DOC,RAW,schedule,FS,PKG,task_check,check,sha,guard,read,write,record,csvfile,rows,bind,external_output_lock,M,Path,ET,D,Counter,TemporaryDirectory
from datetime import date
from collections import defaultdict
CODE=Path(__file__).resolve()
BASE=PRIOR/'结果-20262d1d47cb'
OUT=BASE/('上下文重核-'+sha(CODE)[:12])
REPORT=OUT/'原件复验.json'
def clean(v):return ' '.join(v.split())
def inspect(p,r):
    root=ET.parse(p).getroot()
    units={x.get('id') for x in root.findall('{*}unit') if len(x)==1 and x[0].tag.endswith('}measure') and clean(x[0].text or '').split(':')[-1]=='USD'}
    contexts={}
    for node in root.findall('{*}context'):
        fields={v.tag.split('}')[-1]:clean(v.text or '') for v in node.iter()}
        if 'scenario' in fields or 'segment' in fields or int(fields['identifier'])!=int(r['CIK']):continue
        if fields.get('endDate',fields.get('instant'))==r['期末']:
            contexts[node.get('id')]=fields.get('startDate','')
    values=defaultdict(set)
    for fact in root:
        i=fact.get('contextRef')
        if i not in contexts or not fact.text:continue
        tag=fact.tag.split('}')[-1]
        if '/dei/' in fact.tag:
            values[tag].add(clean(fact.text))
        if '/us-gaap/' in fact.tag and fact.get('unitRef') in units and tag in ('Assets','GrossProfit'):
            if contexts[i]==('' if tag=='Assets' else r['起日']):values[tag].add(D(fact.text.strip()))
    check(values['DocumentType']=={'10-K'} and values['DocumentPeriodEndDate']=={r['期末']} and values['DocumentFiscalPeriodFocus']=={'FY'},'header')
    check(350<=(date.fromisoformat(r['期末'])-date.fromisoformat(r['起日'])).days+1<=380,'period')
    for k,f in [('Assets','资产USD'),('GrossProfit','毛利USD')]:
        check(values[k]=={D(r[f].lstrip("'"))},r['代码']+' '+k)
    year,=values['DocumentFiscalYearFocus']
    return year
def run():
    task_check()
    pins={}
    p=BASE/'重核.json'
    bind(p,'34b4d11673aeff942a0044c9f096c2a355a54a2c9c16f862f0afed6b3d0f6745',pins)
    for k,h in read(p)['pins'].items():check(sha(Path(k))==h,k)
    bind(BASE/'旧报重核.csv',read(p)['files']['旧报重核.csv'],pins)
    people={x['申报编号']:x for x in schedule()}
    data=['申报编号 代码 状态 原件 实际收件 原报财年 结构摘要财年 供应商年度 复验前'.split()]
    for item in rows(BASE/'旧报重核.csv'):
        acc=item['申报编号']
        r=people[acc]
        rel=item['原件'].split('/data/')[1]
        xml=RAW/rel
        check(rel.split('/')[:2]==[str(int(r['CIK'])),acc.replace('-','')],'accession')
        bind(xml,read(p)['pins'][str(xml)],pins)
        y=inspect(xml,r)
        result='金额和年度标签相符' if y==r['SEC年度'] else '同报金额相符，原件和摘要财年不同'
        data.append([acc,r['代码'],result,item['原件'],item['实际收件'],y,r['SEC年度'],r['年度'],item['状态']])
    check(len(data)==26,'no omissions')
    with TemporaryDirectory(dir=BASE) as tmp:
        td=Path(tmp)
        csvfile(td/'旧报重核.csv',data)
        report=dict(code=sha(CODE),pins=pins,files={'旧报重核.csv':sha(td/'旧报重核.csv')},summary=dict(Counter(r[2] for r in data[1:])),
           formal=False,returns_read=False,scope='同份原件年度焦点与结构摘要财年并列。相同申报主体、年度起止和美元金额；不修改供应商年度、SEC 记录或原值。GIII 上一版未去除 XML 日期换行，已独立复核。')
        write(td/REPORT.name,report)
        if not OUT.exists():td.rename(OUT)
        check(read(REPORT)==report and sha(OUT/'旧报重核.csv')==report['files']['旧报重核.csv'],'readback')
        record('05',REPORT)
        print(REPORT,sha(REPORT),report['summary'])
if __name__=='__main__':
    guard(OUT,1<<30)
    with external_output_lock(M/'V3.2.lock'):run()
