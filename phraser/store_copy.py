'''Copy recording materials or whole stores, and reclaim unused pages.'''

from itertools import zip_longest
from pathlib import Path
import shutil
from stat import S_IMODE
import tempfile
from time import monotonic

import lmdb
from progressbar import progressbar

from .storage import key_helper, struct_value
from .storage.store import Store


WRITE_BATCH = 1_000_000


def copy_store(source_store, destination, compact=True):
    '''Copy all databases, verify their bytes, and return an open Store.
    source_store: open source Store, left open and unchanged
    destination:  new destination directory
    compact:      rewrite every database in key order, so pages are full;
                  False makes a plain LMDB copy (page layout kept)
    '''
    source_store._ensure_open()
    path = Path(destination)
    _check_destination(source_store, path)
    source_path = Path(source_store.path)
    file_mode = S_IMODE((source_path / 'data.mdb').stat().st_mode)
    directory_mode = S_IMODE(source_path.stat().st_mode)
    path.mkdir(mode=0o700)
    try:
        print(f'Copying whole store to {path}...', flush=True)
        _copy_verified(source_store, path, compact)
        (path / 'data.mdb').chmod(file_mode)
        path.chmod(directory_mode)
        return Store(path=path)
    except BaseException:
        shutil.rmtree(path)
        raise


def compact(source_store, keep_backup=False):
    '''Replace a store with a verified key-order copy and reopen it.
    source_store: open Store; caller must prevent other access during work
    keep_backup:  retain the original data.mdb after successful reopening

    Return before/after file and allocated sizes, seconds, and backup path.
    Other handles must be closed. No process may write during this operation.
    '''
    source_store._ensure_open()
    print('WARNING: No writes may happen to this store during compaction. '
        'Close all other store handles before continuing.', flush=True)
    started = monotonic()
    root = Path(source_store.path).resolve()
    before = _file_sizes(root / 'data.mdb')
    mode = S_IMODE((root / 'data.mdb').stat().st_mode)
    temporary = Path(tempfile.mkdtemp(prefix=f'.{root.name}-compact-',
        dir=root.parent))
    backup = None
    try:
        transaction_id = _copy_verified(source_store, temporary, True)
        (temporary / 'data.mdb').chmod(mode)
        backup = Path(tempfile.mkdtemp(prefix=f'.{root.name}-backup-',
            dir=root.parent))
        _check_transaction(source_store, transaction_id)
        _replace_store_data(source_store, root, temporary, backup)
        after = _file_sizes(root / 'data.mdb')
        if not keep_backup:
            shutil.rmtree(backup)
            backup = None
        return {'before': before, 'after': after,
            'elapsed_seconds': monotonic() - started,
            'backup_path': str(backup) if backup is not None else None}
    finally:
        shutil.rmtree(temporary)
        if backup is not None and backup.exists():
            if not any(backup.iterdir()): backup.rmdir()


def _check_destination(source, destination):
    '''Reject existing destinations and paths inside the source store.'''
    root = Path(source.path).resolve()
    path = destination.resolve()
    if path == root or path.is_relative_to(root):
        raise ValueError('destination must be outside the source store')
    if destination.exists():
        raise FileExistsError(f'destination already exists: {destination}')


def _copy_verified(source, destination, compact):
    '''Copy a stable source and compare every named database byte for byte.'''
    transaction_id = source.DB.env.info()['last_txnid']
    if compact: _write_in_key_order(source.DB.env, destination)
    else: source.DB.env.copy(str(destination))
    print('Verifying copied database keys and values...', flush=True)
    _verify_copy(source, destination)
    _check_transaction(source, transaction_id)
    return transaction_id


def _write_in_key_order(source, destination):
    '''Copy every named database in key order with append puts, so each
    page is filled before the next; flush once and close.'''
    with source.begin() as txn:
        names = [name for name, _ in txn.cursor()]
    path, n_names = str(destination), len(names)
    target = lmdb.open(path, map_size=1024**4, max_dbs=n_names, sync=False)
    try:
        for name in names:
            _append_database(source, target, name)
        target.sync(True)
    finally:
        target.close()


def _append_database(source, target, name):
    '''Append one named database in batches of WRITE_BATCH entries.'''
    source_db = source.open_db(name, create=False)
    target_db = target.open_db(name)
    with source.begin(db=source_db) as read:
        items = []
        for item in read.cursor():
            items.append(item)
            if len(items) == WRITE_BATCH:
                _append_items(target, target_db, items)
                items = []
        _append_items(target, target_db, items)


def _append_items(target, db, items):
    with target.begin(write=True, db=db) as txn:
        _, added = txn.cursor().putmulti(items, append=True)
    if added != len(items):
        raise RuntimeError(f'appended {added:,} of {len(items):,} entries')


def _check_transaction(source, transaction_id):
    if source.DB.env.info()['last_txnid'] != transaction_id:
        raise RuntimeError('source changed during copying; replacement aborted')


def _verify_copy(source, destination):
    '''Stream comparisons of all named databases, including indexes.'''
    with source.DB.env.begin() as original:
        names = list(original.cursor().iternext(values=False))
        copied = lmdb.open(str(destination), readonly=True, lock=False,
            max_dbs=len(names))
        try:
            with copied.begin() as duplicate:
                other_names = list(duplicate.cursor().iternext(values=False))
                if names != other_names:
                    raise ValueError('copied database names differ')
                for name in names:
                    _verify_database(source.DB.env, copied, original,
                        duplicate, name)
        finally:
            copied.close()


def _verify_database(source, copied, original, duplicate, name):
    '''Compare ordered key/value pairs without loading a whole database.'''
    source_db = source.open_db(name, txn=original, create=False)
    copied_db = copied.open_db(name, txn=duplicate, create=False)
    with original.cursor(source_db) as left:
        with duplicate.cursor(copied_db) as right:
            for before, after in zip_longest(left, right):
                if before != after:
                    raise ValueError(f'copied database differs: {name!r}')


def _replace_store_data(store, root, temporary, backup):
    '''Install verified data, restoring the original on reopening failure.'''
    print('Replacing data and reopening store...', flush=True)
    original = backup / 'data.mdb'
    try:
        store.close()
        (root / 'data.mdb').replace(original)
        (temporary / 'data.mdb').replace(root / 'data.mdb')
        store.open()
        store.refresh_query_roots()
    except BaseException:
        try:
            store.close()
            if original.exists(): original.replace(root / 'data.mdb')
            store.open()
            store.refresh_query_roots()
        except BaseException as error:
            message = f'compaction recovery failed; inspect {root} '
            message += f'and original backup {backup}'
            raise RuntimeError(message) from error
        raise


def _file_sizes(path):
    stat = path.stat()
    return {'file_bytes': stat.st_size, 'allocated_bytes': stat.st_blocks * 512}


def copy_audio_materials(audio_keys, goal_store_root, source_store):
    '''Copy recordings and their annotations; return an open goal Store.
    audio_keys:      source Audio keys; repeated keys are copied once
    goal_store_root: new or empty directory for the destination store
    source_store:    open source Store, left open and unchanged

    Preserve persisted keys, metadata, and audio filenames. Include linked
    speakers and all phrases, words, syllables, and phones; exclude markers.
    Copy existing speaker-audio links for the selected recordings only.
    Audio files are not copied. The caller closes the returned store.

    Rows are copied as stored bytes, without a disk flush per commit; the
    store is flushed once at the end. On an error the destination
    directory is removed; after a machine crash mid-copy, remove it by
    hand and rerun.
    '''
    source_store._ensure_open()
    root = Path(goal_store_root)
    if root.resolve() == Path(source_store.path).resolve():
        raise ValueError('goal store must differ from source store')
    if root.exists() and (not root.is_dir() or any(root.iterdir())):
        raise FileExistsError('goal store root must be new or empty')
    keys = sorted(set(audio_keys))
    started = monotonic()
    print(f'Checking {len(keys):,} source Audio keys...', flush=True)
    _check_audio_keys(keys, source_store)
    print(f'Creating destination store: {root}', flush=True)
    goal = Store(path=root, prepare_queries=False, sync=False)
    try:
        n_rows, n_speakers = _copy_rows(keys, source_store, goal)
        goal.close()
    except BaseException:
        goal.close()
        shutil.rmtree(root, ignore_errors=True)
        raise
    elapsed = monotonic() - started
    print(f'Copied {len(keys):,} recordings; {n_rows:,} objects including '
        f'{n_speakers:,} speakers in {elapsed:.1f}s.', flush=True)
    print('Reopening destination store...', flush=True)
    return Store(path=root)


def _check_audio_keys(keys, source):
    '''Check supplied identities before creating the destination.'''
    for key in keys:
        if not isinstance(key, bytes) or len(key) != key_helper.AUDIO_LEN:
            raise ValueError('audio_keys must contain Audio byte keys')
        if key_helper.key_to_object_type(key) != 'Audio':
            raise ValueError('audio_keys must contain Audio byte keys')
        if source.DB.load(key) is None:
            raise KeyError(f'Audio key not found: {key.hex()}')


def _copy_rows(audio_keys, source, goal):
    '''Copy recordings in key order, then speakers, then the label index.
    Speaker keys sort after all segment keys, and the label index is
    written sorted, so every insert lands at the end of its database and
    leaves full pages. Return the row and speaker counts.'''
    label_keys, speaker_keys = [], set()
    print('Copying recording rows...', flush=True)
    for key in progressbar(audio_keys):
        _copy_audio(key, source, goal, label_keys, speaker_keys)
    print('Copying speakers and writing the label index...', flush=True)
    _copy_speakers(sorted(speaker_keys), source, goal)
    _write_label_index(label_keys, goal)
    with goal.DB.env.begin() as txn:
        n_rows = txn.stat(goal.DB.db['main'])['entries']
    return n_rows, len(speaker_keys)


def _copy_audio(audio_key, source, goal, label_keys, speaker_keys):
    '''Write one recording's rows and speaker-audio links in one commit;
    collect its label-index keys and speaker keys.'''
    audio_id = key_helper.key_to_audio_identifier(audio_key)
    keys = [audio_key]
    for class_name in ('Phrase', 'Word', 'Syllable', 'Phone'):
        keys.extend(source.DB.audio_id_to_child_keys(audio_id, class_name))
    values = source.DB.load_many(keys)
    speaker_ids = _index_segments(keys, values, label_keys)
    links = _source_links(speaker_ids, audio_id, source)
    main, speaker_audio = goal.DB.db['main'], goal.DB.db['speaker_audio']
    with goal.DB.env.begin(write=True) as txn:
        for key, value in zip(keys, values):
            txn.put(key, value, db=main)
        for link in links:
            txn.put(link, b'', db=speaker_audio)
    for speaker_id in speaker_ids:
        speaker_keys.add(key_helper.speaker_id_to_key(speaker_id))


def _index_segments(keys, values, label_keys):
    '''Append label-index keys of the segment rows; return speaker ids.'''
    speaker_ids = set()
    for key, value in zip(keys, values, strict=True):
        if value is None: raise KeyError(f'linked key not found: {key.hex()}')
        if len(key) != key_helper.SEGMENT_LEN: continue
        object_type = key_helper.key_to_object_type(key)
        fields = struct_value.unpack_instance(object_type, value)
        label_keys.append(key_helper.label_to_label_index_key(
            fields['label'], object_type, key))
        speaker_ids.add(fields['speaker_id'])
    speaker_ids.discard(key_helper.EMPTY_ID)
    return sorted(speaker_ids)


def _source_links(speaker_ids, audio_id, source):
    '''Speaker-audio links of this recording that exist in the source.'''
    links = []
    for speaker_id in speaker_ids:
        links.append(key_helper.pack_speaker_audio_key(speaker_id, audio_id))
    values = source.DB.load_many(links, db_name='speaker_audio')
    return [link for link, value in zip(links, values) if value is not None]


def _copy_speakers(keys, source, goal):
    '''Write speaker rows in key order in one commit.'''
    values = source.DB.load_many(keys)
    main = goal.DB.db['main']
    with goal.DB.env.begin(write=True) as txn:
        for key, value in zip(keys, values, strict=True):
            if value is None:
                raise KeyError(f'linked key not found: {key.hex()}')
            txn.put(key, value, db=main)


def _write_label_index(label_keys, goal):
    '''Sort the label-index keys and append them in one commit.'''
    label_keys.sort()
    items = ((key, b'') for key in label_keys)
    with goal.DB.env.begin(write=True) as txn:
        cursor = txn.cursor(db=goal.DB.db['label_segment'])
        _, added = cursor.putmulti(items, append=True)
        if added != len(label_keys):
            message = f'label index wrote {added:,} of {len(label_keys):,} '
            message += 'keys'
            raise RuntimeError(message)
