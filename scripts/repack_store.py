'''Rewrite a store in key order so LMDB pages are filled, then verify.

usage: python -u repack_store.py SOURCE DESTINATION
Keys come out of a cursor sorted, so put(append=True) fills each page before
starting the next. A build that inserts keys in random order leaves pages
about half full; env.copy(compact=True) keeps those pages as they are.
'''
import sys
import time
from pathlib import Path

import lmdb

from phraser import Store
from phraser.store_copy import _verify_copy

BATCH = 1_000_000


def repack(source, destination):
    '''Copy every named database of source into destination in key order.'''
    with source.begin() as txn:
        names = [name for name, _ in txn.cursor()]
    path, n_names = str(destination), len(names)
    target = lmdb.open(path, map_size=1024**4, max_dbs=n_names, sync=False)
    for name in names:
        source_db = source.open_db(name, create=False)
        target_db = target.open_db(name)
        count = 0
        with source.begin(db=source_db) as read:
            items = []
            for item in read.cursor():
                items.append(item)
                if len(items) == BATCH:
                    count += _write(target, target_db, items)
                    items = []
            count += _write(target, target_db, items)
        print(f'{name.decode()}: {count:,} entries', flush=True)
    target.sync(True)
    target.close()


def _write(target, db, items):
    with target.begin(write=True, db=db) as txn:
        consumed, added = txn.cursor().putmulti(items, append=True)
    assert consumed == added == len(items)
    return added


def main():
    '''Repack, then compare every key and value with the source.'''
    source_path, destination = Path(sys.argv[1]), Path(sys.argv[2])
    destination.mkdir()
    started = time.time()
    store = Store(path=source_path, prepare_queries=False)
    repack(store.DB.env, destination)
    print(f'written in {time.time() - started:.0f} s', flush=True)
    _verify_copy(store, destination)
    store.close()
    size = (destination / 'data.mdb').stat().st_size / 1e9
    print(f'verified; {size:.2f} GB in {time.time() - started:.0f} s')


if __name__ == '__main__':
    main()
