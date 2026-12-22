"""Replay the existing PRICE265 checks for the newly sealed 188803 scope."""

from collections import Counter

import pyarrow.parquet as pq

import replay_kbar as candle
import replay_rolling as rolling


def main():
    batch = candle.OUTPUT.parent
    run = batch / '2010_03_188803'
    output = batch / 'moderator_188803_supplement'
    native = '188803'
    source = run / f'runs/{native}/{native}'
    readback = candle.json_read(run / 'READBACK.json')
    ready = candle.json_read(source / 'READY.json')
    targets = candle.json_read(run / 'TARGETS.json')
    assert readback['record']['native'] == int(native) and readback['record']['samples'] == 0
    dates = set(targets['targets'][native])
    assert len(dates) == 252 and len(ready['blocks']) == 63
    keys, by_date, by_component, states = set(), Counter(), Counter(), Counter()
    tables_verified = 0
    for entry in ready['blocks']:
        commit = candle.json_read(candle.checked(entry))
        tables = {kind: candle.checked(reference) for kind, reference in commit['tables'].items()}
        tables_verified += len(tables)
        columns = ['period_id', 'source_id', 'component_id', 'security_id', 'status']
        for row in pq.ParquetFile(tables['facts']).read(columns=columns).to_pylist():
            day = row['period_id']
            component = row['source_id'], row['component_id']
            identity = day, *component
            assert row['security_id'] == f'SHARADAR:{native}' and identity not in keys
            keys.add(identity)
            by_date[day] += 1
            by_component[component] += 1
            states[row['status']] += 1
    assert dates == by_date.keys() and states == readback['states']
    assert len(by_component) == 316 and set(by_component.values()) == {252}
    assert len(keys) == ready['keys'] == readback['record']['keys'] == 79632
    assert set(by_date.values()) == {316}
    exits = [candle.json_read(path) for path in sorted((run / 'native').glob('*/*.exit.json'))]
    assert len(exits) == 7 and all(exit_record['native_exit'] == 0 for exit_record in exits)

    output.mkdir(exist_ok=False)
    for verifier in (candle, rolling):
        verifier.RUN = run
        verifier.NATIVE = native
        verifier.OUTPUT = output
        verifier.SOURCE = source
    candle.store('STRUCTURE_VERIFICATION.json', {
        'status': 'PASS', 'scope': f'SHARADAR:{native}', 'coordinates': len(keys),
        'blocks_verified': len(ready['blocks']), 'tables_verified': tables_verified,
        'statuses': dict(states), 'native_zero_exits': len(exits),
        'formal_input': candle.pin(run / 'READBACK.json'), 'formal_increment': 0,
    })
    candle.main()
    rolling.main()


if __name__ == '__main__':
    main()
