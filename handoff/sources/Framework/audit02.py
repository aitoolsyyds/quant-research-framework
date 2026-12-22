"""Independent C-scope coverage verification. No ranking, labels, prices or identifiers exported."""
from collections import Counter
from datetime import date, datetime, timezone
import hashlib, json, math
from pathlib import Path
import pyarrow.parquet as pq
import receipt as r, clocks, journal

PIN='9f1c3c4a2b66f4f5f5ea10f0eda9be0387316bc144b58dc010e671df64a1b977'
def check(condition,label):
    if not condition:raise ValueError(label)

def source_files(root,m):
    files={}
    for ref,expected in m['sources'].items():
        base,relative=ref.split('/',1)
        parent={'project':root.parents[2]/'project','results':root.parent}[base]
        path=parent/relative
        check(path.resolve()==path and path.is_relative_to(parent),'path')
        with path.open('rb') as handle:
            check(hashlib.file_digest(handle,'sha256').hexdigest()==expected,'source changed '+path.name)
        if path.suffix=='.parquet':files[path.name]=path
    return files

def verify_line(line,meta,data,files):
    long=line=='long'
    day=meta['observation']
    check(day==('2020-10-30' if long else '2020-11-25'),'date')
    cal=clocks.schedule()
    w=clocks.window(line,day,cal)
    days=list({d[:7]:d for d in cal}.values()) if long else list(cal)
    sessions=days[days.index(w['first']):days.index(w['last'])+1]
    check(sessions==meta['input_sessions'] and len(sessions)==(12 if long else 11),'sessions')
    check([meta[x] for x in ('cutoff','action','expires')]==[w[x] for x in ('signal','action','end')],'clock')
    check(meta['status']=='blocked' and meta['method_status']=='unvalidated' and
          meta['signal_available_at'] is None and meta['current_picks']==meta['historical_picks']==0,'authority')
    check(data['line']==line and data['observation']==day,'payload')
    fixed=pq.read_table(files['开发段固定名单.parquet'],columns=['sid','outlier','scored'],
           filters=[('lane','=',line),('d','=',date.fromisoformat(day))]).to_pylist()
    prefix='mom' if long else 'roc'
    columns=['sid','identity_hint','venue_issue','class_block','class_alert','cutoff','x','y',
             prefix+'_gap',prefix+'_version','gp_gap' if long else 'risk_status',
             'momentum_raw' if long else 'roc_raw','m_pos' if long else 'up_pos']
    rows=pq.read_table(files['月末诊断.parquet' if long else '每日诊断.parquet'],
                       columns=columns,filters=[('d','=',day)]).to_pylist()
    ref={i['sid']:i for i in rows}
    ids={i['sid'] for i in fixed}
    idx={i['id_sha256']:i for i in data['keys']}
    check(len(ids)==len(fixed)==len(idx)==len(data['keys']) and len(rows)==len(ref) and ref.keys()<=ids,'denominator')
    key_bytes=(json.dumps(sorted(ids),ensure_ascii=False,separators=(',',':'))+'\n').encode()
    check(r.sha(key_bytes)==meta['id_set_sha256'],'id set')
    counts=Counter();gaps=Counter(); risk=Counter()
    for entry in fixed:
        sid=entry['sid']
        key=r.sha(sid.encode())
        item=idx[key]
        check(item['eligible'] is False,'eligibility')
        if sid not in ref:
            check(entry['outlier'] and not entry['scored'] and item['scope']=='outside' and
                  item['reason']=='outside_original_pool','outside')
            counts['outside']+=1
            continue
        row=ref[sid]
        check(not entry['outlier'] and row['cutoff']==clocks.local(w['signal']) and
              row[prefix+'_version']==meta['definition'],'clock or definition')
        reason=row[prefix+'_gap']
        single=row['m_pos' if long else 'up_pos'] is not None
        common=entry['scored']
        raw=row['momentum_raw' if long else 'roc_raw']
        if raw is not None:
            x,y=row['x'],row['y']
            check(x>0 and y>0 and math.isclose(y/x-1,raw/(1 if long else 100),rel_tol=1e-10,abs_tol=1e-11),'unit')
        check(single==(reason is None) and (not single or raw is not None),'coverage')
        expected=dict(scope='observation',id_sha256=key,eligible=False,identity_basis=row['identity_hint'],
             venue_issue=row['venue_issue'],class_block=row['class_block'],class_review=row['class_alert'],
             input_screen=single,old_common_pool=common,reason=reason,fiscal_gap=row.get('gp_gap'),
             risk_status=row.get('risk_status','not_in_monthly_source'))
        check(item==expected,'ownership or classification mismatch')
        counts.update(dict(observed=1,common=int(common),single=int(single),single_only=int(single and not common),
             common_only=int(common and not single),classification_excluded=int(row['class_block']),
             raw_check=int(raw is not None),venue_issue=int(row['venue_issue'] is not None),
             venue_snapshot_only=int(row['identity_hint']=='LAST_VENUE_ONLY')))
        gaps[reason or 'numeric_diagnostic_only']+=1
        risk[item['risk_status']]+=1
    check(dict(counts)==meta['counts'] and dict(gaps)==meta['gaps'],'classification totals')
    return dict(rule=meta['rule'],definition=meta['definition'],clock=w,counts=dict(counts),
        gaps=dict(gaps),risk=dict(risk),signal_available_at=None,missing=meta['missing'],id_set_sha256=meta['id_set_sha256'])

def audit(root,info,m):
    check(info['sha256']==PIN and info['status']==m['status']=='diagnostic_only','unregistered')
    check(m['schema']=='mvp-data/1' and m['market']=='XNAS' and m['real_data'] is True and
          m['quality']=='C' and m['allowed_uses']==['historical_clock','coverage_diagnostics']
          and not any(m['permissions'].values()) and m['withdrawn_at'] is None,'use')
    files=source_files(root,m)
    payload={}
    for name,pin in m['files'].items():
        raw=r.raw_file(root,'Data/releases/'+info['batch_id']+'/'+name)
        check(r.sha(raw)==pin,'file')
        payload[name]=r.parse(raw)
    scope=payload['scope.json']
    check(scope['coverage_only'] and not any(scope['scopes'].values()) and scope['expiration']=='historical_only','scope')
    for v in scope['provenance'].values():
        check(not v['current_display'] and not v['historical_display'] and
              all(v[k] is None for k in ('first_public_at','first_received_at','available_at')),'first availability')
    lines={line:verify_line(line,m['lines'][line],payload[line+'.json'],files) for line in ('long','short')}
    return dict(state='diagnostic',lines=lines,sources=m['sources'],files=m['files'],permissions=m['permissions'],
                allowed_uses=m['allowed_uses'],published_at=m['published_at'],quality=m['quality'])
if __name__=='__main__':
    journal.check()
    with r.shared():
        res=r.inspect_release(r.ROOT,audit,datetime.now(timezone.utc))
        check(res['state']=='diagnostic','no receipt')
        res.update(checked=datetime.now(timezone.utc).isoformat(),auditor=r.sha(Path(__file__).read_bytes()))
        out=Path('accepted-'+res['batch_id']+'.json')
        if not out.exists():
            with out.open('x') as f:json.dump(res,f,ensure_ascii=False,sort_keys=True,indent=2)
        stored=r.parse(out.read_bytes())
        check(all(stored[k]==v for k,v in res.items() if k!='checked'),'readback')
        print(out,r.sha(out.read_bytes()),len(stored['sources']),[i['counts'] for i in stored['lines'].values()])
