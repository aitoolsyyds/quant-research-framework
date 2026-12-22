"""Reference-only launcher protocol. All new producer/log/control writes share OutputRoot."""
from output_handling import OutputRoot

def launch(calculator,*,output_root,total_limit,summary_path='launcher/summary.json'):
 """calculator(OutputRoot) returns rows, receipts, committed artifact refs.
 Returned row/receipt bodies are counted in memory then discarded, never serialized again.
 Calculator must use the supplied sink for every output write; opaque legacy writers are
 not advertised as pre-write-enforced by this protocol and need explicit integration.
 """
 sink=OutputRoot(output_root,total_limit);sink.ensure()
 sink.write_json('launcher/start.json',dict(status='STARTED_REFERENCE_ONLY_PROTOCOL'))
 rows,receipts,artifacts=calculator(sink)
 counts=dict(rows=len(rows),groups=len(receipts));del rows,receipts
 # Whole-root accounting includes component files, logs and launch metadata.
 sink.ensure()
 return sink.publish(summary_path,artifacts=artifacts,counts=counts)
