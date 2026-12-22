"""Read-only, unpublished audit lookup. Exact full keys, no closest-date or earlier-version fallback."""
from pathlib import Path
import json,sqlite3,argparse
from center import guard,check,read,sha,V
from governance import DB,RULE,PLAN,SNAP
from field_state import OUT as INDEX
from field_state_check import OUT as REVIEW
from normalize import connect,quote

def load(path,digest):
    check(path.is_file() and sha(path)==digest,'unavailable or changed '+str(path))
    return read(path)

def registered():
    with sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True) as db:
        rows=db.execute("select state,evidence from work_units where id='B07' and version=?",(RULE,)).fetchall()
        check(len(rows)==1 and rows[0][0]=='PARTIAL','quality receipt unavailable')
        ref=json.loads(rows[0][1])
        check(db.execute("select count(*) from evidence_files where version=? and kind='B07' and path=? and digest=?",
            (RULE,ref['path'],ref['sha256'])).fetchone()==(1,),'unregistered quality receipt')
        check(Path(ref['path'])==REVIEW/'字段及用途边界.json','wrong quality version')
    return ref['sha256']

class Review:
    def __init__(self,expected=None):
        guard(INDEX)
        self.digest=registered() if expected is None else expected
        self.receipt=load(REVIEW/'字段及用途边界.json',self.digest)
        rule=load(REVIEW/'范围.json',self.receipt['binding'])
        self.doc=load(INDEX/'全表.json',rule['population'])
        self.cfg=load(INDEX/'范围.json',self.doc['binding'])
        check(self.cfg['snapshot']==self.receipt['snapshot']==V and self.cfg['version']==self.receipt['version']==RULE
           and self.cfg['plan']==self.receipt['plan']==sha(PLAN) and self.receipt['eligible'] is False
           and self.cfg['defaults']=='P' and self.cfg['order']=='FEGPDBCA','version drift')
        self.inv=load(SNAP,self.cfg['inputs']['snapshot']['digest'])
        root=self.cfg['inputs']['B06']
        lineage=load(Path(root['path']),root['digest'])
        self.links=load(Path(root['path']).parent/'逐项证据来源.json',lineage['index'])
        self.scope=self.doc['binding']

    def part(self,t,pk):
        check(t in self.inv and isinstance(pk,dict),'dataset or key')
        keys=self.inv[t]['pk']
        check(set(pk)==set(keys) and all(type(pk[c])==str for c in keys),'use the complete original text key')
        singleton=t+'/ALL'
        k=singleton if singleton in self.cfg['parts'] else t+'/year='+pk['date'][:4]
        check(k in self.cfg['parts'] and self.cfg['parts'][k]['table']==t,'outside frozen partition range')
        return k

    def resolve(self,t,pk,fields=None,*,snapshot=V):
        guard(INDEX)
        check(snapshot==V,'unavailable snapshot')
        k=self.part(t,pk)
        meta=self.cfg['parts'][k]
        inv=self.inv[t]
        if fields is None:fields=inv['fields']
        check(isinstance(fields,(list,tuple)) and 0<len(fields)==len(set(fields)) and set(fields)<=set(inv['fields']),'field scope')
        summary=load(REVIEW/(k.replace('/','-')+'.json'),self.receipt['parts'][k])
        check(summary['part']==k and summary['bound']==self.doc['parts'][k],'incorrect review')
        ref=load(INDEX/k/'分区.json',summary['bound'])
        src=Path(meta['path'])
        check(ref['binding']==self.scope and ref['key']==k and sha(src)==meta['sha256'],'partition drift')
        bits=INDEX/k/'标记.parquet'
        check((sha(bits) if bits.exists() else None)==ref['digest'],'missing or changed exception file')
        cols=','.join(quote(c) for c in fields)
        key=' and '.join(quote(c)+'=?' for c in inv['pk'])
        with connect() as d:
            values=d.execute('select file_row_number,'+cols+' from read_parquet(?,hive_partitioning=false,file_row_number=true) where '+key,
                [str(src),*[pk[c] for c in inv['pk']]]).fetchall()
            check(len(values)<=1,'ambiguous physical key')
            if not values:
                return dict(dataset=t,snapshot=V,key=dict(pk),status='UNOBSERVED',expected=None,
                   eligible=False,reason='完整键未命中，不据此认定应有缺失或自动用其他日期补齐。',proof=self.digest)
            i,*raw=values[0]
            marks=d.execute('select mask from read_parquet(?,hive_partitioning=false) where ordinal=?',
                [str(bits),i]).fetchall() if ref['digest'] else []
            check(len(marks)<=1,'duplicate row index')
        mask=marks[0][0] if marks else 0
        rules=self.cfg['rules'].get(t,{})
        check(mask>=0 and mask<=sum(v['bit'] for v in rules.values()),'unrecognized bits')
        evidence={}
        found={}
        reasons={}
        for id_,item in rules.items():
            if mask&item['bit']:
                label=item['proof']
                obj=self.cfg['inputs'][label]
                if label not in evidence:
                    check(sha(Path(obj['path']))==obj['digest'],'evidence drift')
                    evidence[label]=obj
                reasons[id_]=item
        all_labels=set()
        for field in inv['fields']:
            tags=[n for n,rule in reasons.items() if field in rule['fields']]
            state={reasons[n]['label'] for n in tags}
            if state!={'C'}:state.add('P')
            labels=''.join(s for s in self.cfg['order'] if s in state)
            check(summary['fields'][field].get(labels,0)>0,'unverified combination')
            all_labels.update(state)
            if field in fields:
                found[field]=dict(raw=raw[fields.index(field)],display=labels[0],labels=list(labels),
                     reasons=tags,eligible=False)
        codes=''.join(s for s in self.cfg['order'] if s in all_labels)
        check(summary['rows'].get(codes,0)>0,'unverified row')
        tasks={tid:self.links[tid]['proof'] for tid in meta['tasks']}
        check(all(self.links[i]['digest']==meta['sha256'] for i in tasks),'foreign partition')
        check(sha(src)==meta['sha256'] and (sha(bits) if bits.exists() else None)==ref['digest'],'concurrent change')
        return dict(dataset=t,key=dict(pk),snapshot=V,version=RULE,status='AUDIT_ONLY',eligible=False,
           row_display=codes[0],row_labels=list(codes),fields=found,receipt=self.digest,partition=k,ordinal=i,
           source=dict(path=str(src),sha256=meta['sha256'],vendor_zip_digest=self.links[meta['tasks'][0]]['vendor']),
           tasks=tasks,reasons=reasons,evidence=evidence)

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('dataset')
    parser.add_argument('full_key',type=json.loads)
    parser.add_argument('fields',nargs='*')
    args=parser.parse_args()
    print(json.dumps(Review().resolve(args.dataset,args.full_key,args.fields or None),ensure_ascii=False,indent=2))
