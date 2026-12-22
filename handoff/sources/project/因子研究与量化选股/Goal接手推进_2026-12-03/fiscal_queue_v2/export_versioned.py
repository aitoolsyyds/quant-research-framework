"""Versioned collection using the unchanged shared lock and archive-aware transaction."""
import json
from pathlib import Path
import ledger_context as lc
import collect_readonly as collection
HERE=Path(__file__).resolve().parent

def export():
    v1=lc.archive.v1;L=v1.ledger;ctl=v1.evidence.CTL;work=v1.previous.WORK
    with L.writer(work):
        replay=L.recover(ctl,work)
        context,before=lc.load()
        found=collection.collect();report=found['report']
        assert not report['exceptions'],'unresolved evidence exception'
        verified={r['task_id']:r for r in report['verified']}
        assert all(k in verified and verified[k]['sqlite_result_identity']==r['sqlite_result_identity'] for k,r in before['index']['pairs'].items()),'prior official evidence drift'
        assert all(v1.evidence.file_id(p.stat())==signature for p,signature in found['archive_stats'].items()),'archive changed before publication'
        added=v1.guarded_write(ctl,work,context['base'],report['verified'])
        final=v1.read_ledger(ctl,context['base'])
        return dict(status='VERSIONED_EXPORT_TRANSACTION_RETURNED',added=added,replayed=replay or [],accepted_periods=len(final['official']),accepted_keys=sum(final['official'].values()),incomplete_pairs=report['incomplete_pairs'],effects=False)

if __name__=='__main__':
    result=export();(HERE/'EXPORT_RESULT.json').write_text(json.dumps(result,ensure_ascii=False,indent=2));print(json.dumps(result,ensure_ascii=False))
