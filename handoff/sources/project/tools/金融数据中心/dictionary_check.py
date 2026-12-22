"""Independent B01 checks against provider files and the live queue. No field is authorized here."""
import csv,io,json,re,sqlite3,zipfile
from collections import Counter,defaultdict
from pathlib import Path
from center import M,V,check,sha,guard,read,external_output_lock
from governance import SNAP,DB,QUEUE,FIELDS,PLAN,WORK,RULE
from evidence import acquisition,save_new
from dictionary_index import SCRIPT as MAKER,SCOPE,BOOK,GAPS,PROFILE,LABELS,OLD,UNIT
from field_names import label
SCRIPT=Path(__file__)
OUT=WORK/'字典原包反查'/sha(SCRIPT)[:16]
PROOF=OUT/'独立复核.json'
def validate(data,gaps,refs,expected,traversal):
    fields=data['fields'];codes=data['codes'];extra=refs['extras']
    check(data['eligible'] is False and gaps['eligible'] is False and
          set(fields)==set(expected)==set(gaps['unverified']),'缺失或多余')
    check(len(codes)==len(extra) and {(v['table'],v['indicator']):v for v in codes}==extra,'字典附录')
    check(data['partitions']==traversal and Counter(x['table'] for x in fields.values())==data['counts'],'任务缺漏')
    for name,x in fields.items():
        t,c=name.split('.');v=expected[name];r=v['source'];p=refs['precision'][name]
        check(x['snapshot']==V and x['version']==RULE and x['table']==t and x['field']==c and
              x['ordinal']==v['ordinal'] and x['type']==v['dtype'] and x['primary']==v['pk'] and x['key_position']==v['pos']
              and not x['declared_foreign_keys'],'键或结构')
        check(x['official']==r and x['unit']==r['unittype'] and x['source']==v['raw'] and x['endpoint']==v['endpoint']
             and x['title_zh']==label(t,c) and x['title_zh'].strip() and x['definition']==('description_and_title' if r['description'] else 'title_only'),'列来源')
        check(x['eligible'] is False and x['definition_verified'] is False and x['auto_convert'] is False
             and x['tolerance'] is None and x['timezone'] is None and bool(x['date_role'])==r['unittype'].startswith('date')
             and x['possible_default_zero']==('value of 0' in r['description']),'授权或时间')
        check(p['source_text']==r and p['profile']==x['profile'] and x['profile']['counts']['positions']==v['rows']
             and p['declared_multiplier']==x['scale_declared'] and p['declared_places']==x['places_declared']
             and x['currency']==v['currency'] and x['unit_conflict']==p['unit_conflict_candidate']
             and x['precision_evidence']==p['lineage'] and x['caution']==p['unresolved'],'单位或精度')
        check(x['concerns']==gaps['unverified'][name] and x['concerns'] and set(x['possible_links'])<=fields.keys() and
             all(x[k] for k in ('blanks','role','reference_policy','timezone_policy','time_basis','usage','link_policy'))
             and sorted(x['rules'])==sorted(traversal[t]),'语义缺口')
    check({k for k,v in fields.items() if not v['official']['description']}==set(gaps['title_only'])==set(read(OLD)['source_title_only'])
          and {k for k,v in fields.items() if v['unit_conflict']}=={'insiders.transactionvalue'}
          and all(text in fields[k]['concerns'] for k,text in gaps['cautions'].items()),'缺口登记')
def run():
    guard(OUT,2<<30);scope=read(SCOPE);book=read(BOOK);gaps=read(GAPS)
    check(sha(SCOPE)=='f4e85f08763aaa9ace350185f64f1f59654f2e32332e78a09bef27ae4a4943bb'
         and sha(BOOK)==gaps['dictionary'] and scope['program']==sha(MAKER) and book['binding']==gaps['binding']==sha(SCOPE)
         and all(sha(Path(p))==h for p,h in scope['files'].items()),'绑定')
    inventory=read(SNAP);raw=acquisition()['tables']
    with zipfile.ZipFile(inventory['descriptions']['path']) as z,z.open(z.namelist()[0]) as f:
        rows=list(csv.DictReader(io.TextIOWrapper(f,encoding='utf-8-sig',newline='')))
    by={(r['table'],r['indicator']):r for r in rows};expected={}
    precision={r['table']+'.'+r['field']:r for r in read(PROFILE)}
    extra={k:r for k,r in by.items() if k[0] not in inventory}
    check(len(by)==len(rows)==385 and len(extra)==82 and read(UNIT)['fields']==sha(PROFILE),'定义')
    for t,meta in inventory.items():
        path=Path(meta['path']);digest=sha(path)
        check(digest==raw[t]['sha256'] and path.stat().st_size==raw[t]['bytes'],'原包')
        with zipfile.ZipFile(path) as z:
            member,=z.namelist()
            with z.open(member) as f:header=next(csv.reader(io.TextIOWrapper(f,encoding='utf-8-sig',newline='')))
        ddl=meta['schema'];start=ddl.index('CREATE TABLE');end=ddl.index(';',start)
        check(re.fullmatch('[a-z][a-z0-9_]*',t) and ddl[start:end].startswith('CREATE TABLE IF NOT EXISTS "'+t+'"'),'表名')
        with sqlite3.connect(':memory:') as sql:
            sql.execute(ddl[start:end])
            info=sql.execute('select name,type,"notnull",pk from pragma_table_info(?) order by cid',(t,)).fetchall()
            check(not sql.execute('select * from pragma_foreign_key_list(?)',(t,)).fetchall(),'外键变化')
        pk=[c for c,_,_,k in sorted(info,key=lambda v:v[-1]) if k]
        check((not pk or pk==meta['pk']) and set(meta['pk'])=={c for c in header if by[t,c]['isprimarykey']=='Y'}
             and header==[i[0] for i in info]==meta['fields'],'列和主键')
        for i,(c,kind,required,_) in enumerate(info):
            unit=by[t,c]['unittype'].partition('/')[0].partition(' ')[0]
            cur={'USD':'USD','currency':'须取得对应期间报告币种'}.get(unit)
            expected[t+'.'+c]=dict(pk=meta['pk'],pos=meta['pk'].index(c) if c in meta['pk'] else None,ordinal=i,source=by[t,c],
               dtype=kind+(' NOT NULL' if required else ''),rows=raw[t]['rows'],raw=digest,endpoint=meta['endpoint'],currency=cur)
    with sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True) as db:
        jobs={i:json.loads(raw) for i,raw in db.execute("select id,spec from work_units where version=? and id like 'Q%'",(RULE,))}
    traversal=defaultdict(lambda:defaultdict(list))
    with QUEUE.open(encoding='utf-8-sig') as f:
        for r in csv.DictReader(f):
            check(jobs.pop(r['id'])==r,'原任务')
            traversal[r['dataset']][r['parent']].append(r['id'])
    check(not jobs and len(expected)==len(precision)==303 and len(traversal)==14 and
       sum(len(ids) for t in traversal.values() for ids in t.values())==2752,'覆盖')
    refs=dict(extras=extra,precision=precision)
    validate(book,gaps,refs,expected,traversal)
    field=book['fields'];counterexamples=[
        ('fundamentals.gp','table','daily'),('stocks.ticker','primary',['date','ticker']),
        ('stocks.date','timezone','UTC'),('funds.volume','ordinal',0),
        ('holdings.value','scale_declared',1),('insiders.transactionvalue','unit_conflict',False),
        ('daily.date','eligible',True),('events.eventcodes','possible_links',['fake.id']),
        ('fundamentals.revenue','possible_default_zero',False),('descriptions.title','definition','description_and_title'),
        ('metrics.volume','auto_convert',True),('sp500.date','tolerance',0),('actions.action','concerns',[])]
    tests=0
    for name,key,bad in counterexamples+[(None,None,None)]:
        trial=dict(book,fields=field.copy())
        if name:trial['fields'][name]=dict(field[name],**{key:bad})
        else:trial['fields'].pop('stocks.close')
        try:validate(trial,gaps,refs,expected,traversal)
        except ValueError:tests+=1
        else:raise AssertionError((name,key))
    totals=Counter()
    for x in field.values():
        n=x['profile']['counts']
        totals.update(positions=n['positions'],blank=n['blank'],default_warning=int(x['possible_default_zero']),dated=int(bool(x['date_role'])))
    check(totals==Counter(positions=2199403963,blank=100786718,default_warning=41,dated=28),'实际统计')
    doc=dict(program=sha(SCRIPT),scope=sha(SCOPE),plan=sha(PLAN),version=RULE,snapshot=V,dictionary=sha(BOOK),gaps=sha(GAPS),
       totals=dict(totals),fields=len(expected),tables=len(inventory),codes=len(extra),jobs=2752,tests=tests,eligible=False)
    OUT.mkdir(exist_ok=True,parents=True);print(save_new(PROOF,doc),tests,totals);check(read(PROOF)==doc,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
