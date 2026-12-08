'''Set duration assessments (flag bits 0-1) on a freshly built store.

Judgments are computed over the whole store with phraser's audit (log-IQR
fences). Timing-uncertain and unjudged segments are set to unset; judged
segments get short, long or within_range. Only bits 0-1 of each segment's
flags byte change. Flags are written directly, without repair records: use
this on a new build before it is installed. For an installed store use
phraser.repair.plan_duration_assessments, which records a reviewed repair.

Run on the build host (the audit loads the whole store):
    python scripts/set_duration_flags.py STORE OUTPUT_DIR
Or from Python:
    from scripts.set_duration_flags import set_duration_flags
    result = set_duration_flags('/path/to/store', '/path/to/output')

Close any other Store on the path first. OUTPUT_DIR must not exist; it
receives result.json.
'''
from collections import Counter
import json
from pathlib import Path
import sys
import time

from phraser import Store, audit_store
from phraser.audit.store_snapshot import load_audit_data
from phraser.models.segment_flags import DURATION_OUTLIER_MASK
from phraser.models.segment_flags import DURATION_OUTLIER_STATES
from phraser.models.segment_flags import TIMING_UNCERTAIN_MASK
from phraser.storage import key_helper, struct_value

LEVELS = ('phone', 'syllable', 'word', 'phrase')
FLAGS_BYTE = 1
CHUNK = 200000
CHECK_EVERY = 1000


def set_duration_flags(path, output_dir, k=3, min_count=30):
    '''Assess, write and verify duration flags; return the result dict.
    path:        LMDB store directory of a new build
    output_dir:  new directory for result.json
    k:           multiplier for log-IQR fences
    min_count:   minimum population size to judge a group
    '''
    output = Path(output_dir)
    output.mkdir(parents=True, exist_ok=False)
    started = time.monotonic()
    store = Store(str(path), prepare_queries=False)
    try:
        transaction, proposal, counts = propose(store, k, min_count)
        if store.DB.env.info()['last_txnid'] != transaction:
            raise ValueError('Store changed during duration assessment')
        print(json.dumps(counts), flush=True)
        write(store, proposal)
        found = verify(store, counts)
        result = dict(store=str(path), settings=dict(k=k,
            min_count=min_count), before_transaction=transaction,
            after_transaction=store.DB.env.info()['last_txnid'],
            rows_changed=len(proposal), judged=counts, stored=found,
            seconds=round(time.monotonic() - started, 1), status='verified')
    finally:
        store.close()
    text = json.dumps(result, indent=2)
    (output / 'result.json').write_text(text + '\n')
    print('DURATION FLAGS COMPLETE ' + json.dumps(result), flush=True)
    return result


def propose(store, k, min_count):
    '''Return (transaction id, [(key, old flags, new flags)], counts).'''
    checks = [f'outliers_{level}' for level in LEVELS]
    data = load_audit_data(store, checks=checks, progress=True)
    report = audit_store(store, data=data, checks=checks, k=k,
        min_count=min_count, save=False, progress=True)
    proposal, counts = [], {}
    for result in report.results:
        level = result.name.removeprefix('outliers_')
        segments = getattr(data, f'{level}s')
        counts[level] = _propose_level(segments, result.judgments, proposal)
    return data.transaction_id, proposal, counts


def _propose_level(segments, judgments, proposal):
    '''Add flag changes for one level; return its judgment counts.'''
    count = Counter()
    for segment in segments:
        count['rows'] += 1
        state = judgments.get(segment.key)
        if segment.timing_uncertain:
            count['timing_uncertain'] += 1
            state = 'unset'
        elif state is None:
            count['unjudged'] += 1
            state = 'unset'
        else: count[state] += 1
        code = DURATION_OUTLIER_STATES.index(state)
        new = (segment.flags & ~DURATION_OUTLIER_MASK) | code
        if new != segment.flags:
            proposal.append((segment.key, segment.flags, new))
    return dict(count)


def write(store, proposal):
    '''Replace the flags byte of each proposed row, in chunked commits.'''
    env, db = store.DB.env, store.DB.db['main']
    for start in range(0, len(proposal), CHUNK):
        with env.begin(write=True) as txn:
            chunk = proposal[start:start + CHUNK]
            for index, (key, old, new) in enumerate(chunk):
                raw = txn.get(key, db=db)
                _check_flags_byte(key, raw, old, index)
                value = raw[:FLAGS_BYTE] + bytes([new]) + raw[FLAGS_BYTE + 1:]
                txn.put(key, value, db=db)
        print(f'written {start + len(chunk):,}', flush=True)


def _check_flags_byte(key, raw, old, index):
    '''Stop when the stored flags differ from the proposal.'''
    if raw[FLAGS_BYTE] != old:
        message = f'flags changed since assessment: {key.hex()}'
        raise ValueError(message)
    if index % CHECK_EVERY: return
    object_type = key_helper.key_to_object_type(key)
    if struct_value.unpack_instance(object_type, raw)['flags'] != old:
        message = f'flags byte is not at offset {FLAGS_BYTE}: {key.hex()}'
        raise ValueError(message)


def verify(store, counts):
    '''Count stored states per level and compare them with the judgments.'''
    found = {level: Counter() for level in LEVELS}
    with store.DB.env.begin() as txn:
        for key, raw in txn.cursor(store.DB.db['main']):
            if len(key) != key_helper.SEGMENT_KEY_LENGTH: continue
            level = key_helper.key_to_object_type(key).lower()
            if level not in found: continue
            flags = raw[FLAGS_BYTE]
            state = DURATION_OUTLIER_STATES[flags & DURATION_OUTLIER_MASK]
            found[level]['rows'] += 1
            found[level][state] += 1
            if flags & TIMING_UNCERTAIN_MASK:
                found[level]['timing_uncertain_flag'] += 1
    for level in LEVELS:
        _compare_level(level, counts[level], found[level])
    return {level: dict(count) for level, count in found.items()}


def _compare_level(level, expected, actual):
    unset = expected.get('timing_uncertain', 0) + expected.get('unjudged', 0)
    pairs = [('rows', expected['rows']), ('unset', unset)]
    for state in DURATION_OUTLIER_STATES[1:]:
        pairs.append((state, expected.get(state, 0)))
    for name, value in pairs:
        if actual[name] != value:
            message = f'{level} {name}: stored {actual[name]}, expected {value}'
            raise ValueError(message)


if __name__ == '__main__':
    set_duration_flags(sys.argv[1], sys.argv[2])
