"""Keep aggregate totals unchanged while swapping the owner of a classification."""
import audit02 as a,receipt as r
from collections import Counter
with r.shared():
    root=r.ROOT
    info=r.parse(r.raw_file(root,'Data/current.json'))
    raw=r.raw_file(root,'Data/'+info['manifest'])
    assert r.sha(raw)==info['sha256']==a.PIN
    m=r.parse(raw)
    files=a.source_files(root,m)
    for line in ('long','short'):
        name=line+'.json'
        raw=r.raw_file(root,'Data/releases/'+info['batch_id']+'/'+name)
        assert r.sha(raw)==m['files'][name]
        data=r.parse(raw)
        rows=data['keys']
        def totals():
            return Counter((k.get('old_common_pool'),k.get('input_screen'),k.get('reason')) for k in rows)
        initial=totals()
        left=next(k for k in rows if k.get('old_common_pool'))
        right=next(k for k in rows if k.get('reason')=='IDENTITY_WINDOW')
        def swap():
            left['id_sha256'],right['id_sha256']=right['id_sha256'],left['id_sha256']
        swap()
        assert totals()==initial
        try:a.verify_line(line,m['lines'][line],data,files)
        except ValueError as e:assert str(e)=='ownership or classification mismatch'
        else:raise AssertionError('wrong attribution passed')
        swap()
        audit=a.verify_line(line,m['lines'][line],data,files)
        assert audit['counts']==m['lines'][line]['counts']
        print(line,len(rows),'same totals wrong ownership refused; original restored')
