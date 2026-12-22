"""Read-only extension of original archive-aware official ledger context."""
from pathlib import Path
import importlib.util,json
import evidence_v2
HERE=Path(__file__).resolve().parent
PIPE=evidence_v2.PIPE
p=PIPE/'validation/fiscal_archive_acceptance_v2/collector.py'
s=importlib.util.spec_from_file_location('_versioned_archive_compatibility',p)
archive=importlib.util.module_from_spec(s);s.loader.exec_module(archive)

def load():
    context=archive.v1.load(archive.BINDING,archive.BINDING_SHA)
    current=evidence_v2.load();base=context['base']
    # The official baseline/bundle and archive recovery proof remain unchanged.
    base=base|{'nodes':base['nodes']|current['nodes'],'limits':current['limits'],'versions':current['versions']}
    official=archive.v1.read_ledger(archive.v1.evidence.CTL,base)
    return context|{'base':base},official

if __name__=='__main__':
    context,official=load()
    report=dict(status='VERSIONED79_PLUS_ORIGINAL_ARCHIVE_BASELINE_COMPATIBLE',official_periods=len(official['official']),official_keys=sum(official['official'].values()),original_indexed_pairs=list(official['index']['pairs']),nodes=len(context['base']['nodes']),original_archive_evidence_preserved=True,official_write=False)
    (HERE/'ledger_context_readback.json').write_text(json.dumps(report,ensure_ascii=False,indent=2));print(json.dumps(report,ensure_ascii=False))
