"""A09 recheck of the frozen acquisition, review indexes and reversible proposals, without API calls."""
import hashlib,json,sqlite3,sys
from collections import defaultdict
from pathlib import Path
from center import M,O,V,read,sha,check,guard
from governance import PLAN,WORK,RULE,DB,SNAP,QUEUE
from evidence import save_new,acquisition
from normalize import connect,quote
from offline_rebuild import assert_offline,launch,HIDDEN
import offline_search_check as idx,offline_quality_check as qual,offline_identity_check as ident
import offline_delta_check as delta,offline_delta_cross_check as cross,filing_delta_replay as filing

SCRIPT=Path(__file__)
OUT=WORK/'断网重建验收'/sha(SCRIPT)[:16]
REPORT=OUT/'综合复验.json'
BASE=idx.BASE/('核对-'+sha(SCRIPT.with_name('verify_offline.py'))[:16])/'离线数据比对.json'
Q01=WORK/'覆盖边界/Q01下载完整性.json'
PINS={
 BASE:'4d61c478689746f88d1d4f324623d0dbab8ecba5e7c5fd35ac407e998ac7dadb',
 Q01:'7c0294e0f0f582646e21e0586d3d23074cdc16bd64d787ab6c1365edfcaf1fba',
 idx.OUT/'断网反查.json':'6c08f3fb825258acff69a1d0620c18e22f48bf5051ddea6bc6c47c28bbb110f6',
 qual.PROOF:'b902340b1ce3210605a1e55cae0c9489288e2ffdfd98fb501b16f2dca3fd2ca5',
 ident.PROOF:'5fc132aff25f0b88e816b69c7ae68bafb9e20fb35e2a1129556ac20f209d648b',
 delta.PROOF:'08c2c601735a2d69a850e49c736c9b74b58ca897583341795ff822a750619450',
 cross.PROOF:'e1ae4422232d29d502188eea88db0a59cf27ec086ba608473f9e77aec8213cae',
 filing.REPLAY:'2ea27616ef7c08e566e085b5b92ced87c7c966a09816d4ddde763c9b59b1438a'}
POLICY=dict(idx.POLICY,目标='核实冻结快照的断网重建，覆盖原表、目录、历史身份、质量和更正层。',
 范围='全体标准分区、Q01、冻结 B07、12 张身份关系、13f 到 13h 候选。正式更正为零。',
 输入='离线清单、原包、双向差集、两个只读候选库、原始与恢复索引、更正原件和逐键摘要。',
 输出='只读重查凭证。A09 登记另行比较旧指针，保留旧证据。',
 业务边界='同盘禁网恢复能力。未知仍未知，候选不转为修复，正式切换、许可、异地及用途另验。',
 判断规则='每项证据版本和文件均一致才复用。逐键比对两库的扩展候选，事务回退后逐字段一致。',
 独立验收='既有隔离重建与双向多重集复核之外，再用两套目录直接取值并执行 SQL 更新和回退。',
 完成条件='分区、行、字段状态、身份与索引双向差异全为零，候选完整可逆且未生效。')
def digest(row):
    return hashlib.sha256(json.dumps(row,sort_keys=True,ensure_ascii=False,separators=(',',':')).encode()).hexdigest()

def exercise(db,src,replay,inv):
    groups=defaultdict(list)
    for x in src['fields']:
        check(not x['eligible'] and not x['applied'] and x['vendor_arrival'] is None,'候选权限')
        groups[(x['table'],*x['key'])].append(x)
    refs={tuple(e['key']):e for e in replay['effects']}
    check(len(refs)==len(replay['effects'])==len(groups)==40 and groups.keys()==refs.keys(),'回退键')
    cells=0
    for key,changes in sorted(groups.items()):
        table=key[0];r=refs[key];pk=inv[table]['pk'];fields=inv[table]['fields']
        clause=' and '.join(quote(k)+'=?' for k in pk)
        cols=','.join(map(quote,fields))
        def row(view):
            a,=db.execute(f'select {cols} from {view} where {clause}',key[1:]).fetchall()
            return dict(zip(fields,a))
        pair=[row(side+'.candidate.'+quote(table)) for side in ('normal','recovered')]
        check(pair[0]==pair[1] and digest(pair[0])==r['before']==r['rollback'] and not r['eligible'],'前像')
        edits={x['field']:x['new'] for x in changes}
        check(len(edits)==len(changes) and sorted(edits)==r['fields'] and not set(pk)&edits.keys() and
              all(pair[0][x['field']]==x['old']!=x['new'] for x in changes),'字段与旧值')
        db.execute(f'create or replace temp table trial as select {cols} from normal.candidate.{quote(table)} where {clause}',key[1:])
        db.execute('begin')
        try:
            db.execute('update trial set '+','.join(quote(k)+'=?' for k in edits),list(edits.values()))
            trial=row('trial')
            check(trial==pair[1]|edits and digest(trial)==r['trial'],'试用版本')
        finally:
            db.execute('rollback')
        check(row('trial')==pair[0],'回退')
        cells+=len(changes)
    check(cells==105==replay['fields'] and len(replay['days'])==4==len(src['days']),'候选范围')
    for a in replay['days']:
        b=src['days'][a['key']]
        check(a['trial']==b['after'] and not a['eligible'] and a['date']==b['date'] and b['known_at'] is None,'单日记录')
        for f in (Path(read(ident.PROOF)['tables']['periods']['reference']),ident.DEST/'periods.parquet'):
            check(db.execute("""select symbol_hint,eligible from read_parquet(?) where security_id=?
                 and valid_from<=? and (valid_to is null or valid_to>?)""",[str(f),b['security'],b['date'],b['date']]).fetchall()
                 ==[(a['before'],'NO')],'单日原区间')
    return dict(keys=len(groups),fields=cells,days=len(replay['days']),applied=0)

def run():
    guard(OUT,4<<30);assert_offline()
    sources={}
    def pin(f,h):
        f=Path(f)
        check(f.resolve().is_relative_to(O.resolve()) and sha(f)==h,'摘要 '+str(f))
        sources[str(f)]=h
        return read(f)
    base,q01,ix,q,i,d,c,r=[pin(f,h) for f,h in PINS.items()]
    for doc,script in zip([base,q01,ix,q,i,d,c,r],['verify_offline.py','download_review.py',idx.SCRIPT,qual.SCRIPT,ident.SCRIPT,delta.SCRIPT,cross.SCRIPT,filing.SCRIPT]):
        check(doc['version']==RULE and doc['snapshot']==V and doc['plan']==sha(PLAN) and doc['program']==sha(SCRIPT.parent/script)
           and not doc.get('eligible') and not doc.get('applied'),'核对版本 '+str(script))
    check(all(z['network']=='DENIED' for z in (base,ix,i,d,c)) and r['isolation']=='DENY_NETWORK_AND_LIVE_DATA_AND_PRIOR_REVIEWS','隔离')
    check(base['source_only']==base['recovered_only']==0 and q['original']==sha(BASE)==q01['inputs'][str(BASE)]==ix['receipt']['sha256'],'分区凭证')
    check(all(v['left']==v['right']==0 for v in ix['checks'].values()) and len(ix['checks'])==5,'索引')
    original=pin(idx.INPUT/'复原.json',ix['source'])
    cfg=pin(idx.INPUT/'范围.json',original['binding'])
    check(cfg['build']==base['build']==sha(idx.BASE/'重建清单.json') and cfg['hidden']==HIDDEN and
          cfg['queue']==sha(QUEUE) and cfg['inventory']==sha(SNAP),'断网来源')
    restore=pin(qual.RESTORED,q['restored']);pack=pin(qual.ARCHIVE,q['archive'])
    qc=pin(qual.RESTORE_INDEX,restore['binding'])
    check(qc['network']=='DENIED' and qc['unreadable']==HIDDEN and restore['defaults']=='P'
       and q['source']==c['receipt']==qual.EXPECTED and sha(qual.BIND)==pack['binding'],'质量回放')
    idata=pin(ident.RESULT,i['restored'])
    check(len(i['tables'])==len(idata['files'])==12 and not i['controls']['released'],'身份')
    for t,a in i['tables'].items():
        check(a['lost']==a['added']==0 and sha(Path(a['reference']))==a['prior'] and
          sha(ident.DEST/(t+'.parquet'))==a['restored']==idata['files'][t+'.parquet'],'身份差异 '+t)
    replay=pin(delta.RESULT,d['source']);pin(cross.SOURCE,c['input'])
    src=pin(filing.SOURCE,r['source'])
    check(replay['fields']==src['fields'][:94] and sha(filing.COPY)==r['source'] and
       delta.collect()==read(delta.MANIFEST) and sha(delta.MANIFEST)==replay['source'] and
       all(sha(delta.PACK/n)==x['digest'] for n,x in read(delta.MANIFEST)['payload'].items()) and
       all(sha(Path(k))==h for k,h in src['inputs'].items()),'更正依据')
    check(c['counts']['BOTH']+c['counts']['CONFLICT_ONLY']==q['fields']['EP']==94 and len(c['details'])==122,'冲突')
    print('身份、标记、更正来源核对完成',flush=True)
    inv=read(SNAP);acq=acquisition()
    check(len(inv)==len(cfg['inputs'])==14 and set(inv)==set(ix['tables'])==set(cfg['inputs']),'表范围')
    check(len(q['parts'])==len(pack['parts'])==len(restore['parts'])==len(base['files'])==len(q01['cases'])==255,'分区范围')
    rows=fields=sparse=0;used=set()
    with connect() as db:
        for side,(f,h) in ix['targets'].items():
            check(sha(Path(f))==h,'查询库')
            db.execute(f"attach '{f}' as {side} (read_only)")
        views={(a,b):sql for a,b,sql in db.execute("""select database_name,view_name,sql from duckdb_views()
              where database_name in ('normal','recovered') and schema_name='candidate'""").fetchall()}
        changes=exercise(db,src,r,inv)
        print('扩展更正事务已回退',changes,flush=True)
        for t,a in sorted(cfg['inputs'].items()):
            guard(OUT,4<<30)
            tab=acq['tables'][t];name=O/'02_标准化数据'/t/V/'manifest.json'
            m=pin(name,ix['manifests'][t])
            check(sha(name)==tab['manifest'] and m['fields']==a['fields']==inv[t]['fields'] and
                  sha(Path(inv[t]['path']))==a['archive']==tab['sha256'],'输入 '+t)
            paths={('ALL' if len(m['files'])==1 else Path(p).parent.name):Path(p) for p in m['files']}
            check(paths.keys()==a['parts'].keys() and len(paths)==len(m['files']),'分区 '+t)
            for side,fs in [('normal',list(m['files'])),('recovered',[x['path'] for x in a['parts'].values()])]:
                check(idx.exact(views[side,t],t,fs),'视图 '+t)
            count=0
            for seg,f in paths.items():
                key=t+'/'+seg;fn=t+'-'+seg+'.json';part=a['parts'][seg]
                z=pin(BASE.parent/fn,base['files'][fn]);link=z['binding'];met=z['metrics'];u=q['parts'][key]
                check(link['unit'] not in used and q01['cases'][link['unit']]==dict(met,file=fn,digest=u['source']) and
                    u['source']==base['files'][fn] and met['reference_only']==met['recovered_only']==u['missing']==u['extra']==0,'差集 '+key)
                used.add(link['unit'])
                recover=Path(part['path'])
                check(f.resolve().is_relative_to(name.parent.resolve()) and recover.resolve().is_relative_to((idx.BASE/t).resolve())
                   and sha(f)==link['original']==m['files'][str(f)] and sha(recover)==link['recovered']==part['digest']
                   and u['rows']==met['rows']==part['rows'],'文件 '+key)
                mask=pin(qual.INDEX/key/'分区.json',u['mask'])
                check(mask['digest']==qual.checked_file(qual.INDEX/key) and
                  qual.validate(qual.PACK/key,key,pack['binding'])==pack['parts'][key]==u['archive'] and
                  qual.validate(qual.REC/key,key,restore['binding'])==restore['parts'][key]==u['restored'],'标记 '+key)
                count+=met['rows'];sparse+=u['sparse']
            check(count==q01['tables'][t]==tab['rows']==ix['tables'][t]['rows'],'行数 '+t)
            rows+=count;fields+=count*len(a['fields'])
            print(t,count,flush=True)
    check(rows==q['totals']['rows']==base['rows']==sum(q['rows'].values())==acq['total_rows']==205208582
         and fields==q['totals']['fields']==sum(q['fields'].values()) and sparse==q['totals']['sparse'],'覆盖')
    assert_offline();OUT.mkdir(exist_ok=True,parents=True)
    stats=dict(partitions=len(used),tables=len(inv),rows=rows,fields=fields,sparse=sparse,identity_tables=len(i['tables']),
        history_intervals=i['tables']['periods']['n'],quality_labels=q['fields'],differences=0,proposals=changes)
    result=dict(policy=POLICY,program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,sources=sources,
        network='DENIED',eligible=False,applied=0,stats=stats)
    print(REPORT,save_new(REPORT,result),stats,flush=True)
    check(read(REPORT)==result,'回读')
if __name__=='__main__':
    if len(sys.argv)==1:run()
    else:raise ValueError('无附加参数')
