# Bulk store builds: write speed and file size

A bulk build (a corpus import, then store-wide writes such as duration
flags) has two costs that ordinary use does not: waiting for the disk at
every commit, and LMDB pages left half full. This note gives the build
order that avoids both.

## Typical build

1. **Import with `sync=False`.** The CGN AWD importer opens its new store
   with `Store(path, prepare_queries=False, sync=False)`: commits skip the
   disk flush and `close()` flushes once. It clears the object cache after
   each recording (`Store.clear_cache()`) instead of closing the store,
   because every close flushes. A machine crash mid-build can corrupt the
   store: rebuild it, do not resume. A Python crash loses nothing.
2. **Store-wide writes** (duration flags, repairs), before the audit.
3. **Audit** the store.
4. **Repack** into a new directory, as the last step that writes:

   ```
   python -u scripts/repack_store.py SOURCE DESTINATION
   ```

   It copies every database in key order with `put(append=True)` and then
   compares every key and value with the source (`_verify_copy`).
5. **Install** the repacked store.

## Why repack

Importers insert keys in an order unrelated to key order, so LMDB splits
pages and leaves them about half full. `env.copy(compact=True)`
(`copy_store`, `compact`) only drops free pages; it copies the half-full
pages as they are. Iterating a cursor yields keys in sorted order, and
appending them fills each page before the next. Any later write that lands
between existing keys splits pages again, so repack last.

CGN AWD store, 2026-12-07 (51.68M main entries, 51.66M label-index
entries):

| Store | Size |
| --- | ---: |
| After import, duration flags and audit | 12.90 GB |
| `env.copy(compact=True)` | 12.79 GB |
| Repacked | 6.73 GB |

The repack took 114 s to write and 194 s including verification, on
fancypants `/scratch`.

## Why `sync=False`

With `sync=True` (the default) LMDB waits for the disk at every commit, and
each commit rewrites the tree pages on its path to the root at scattered
places. On a busy disk the process spends most of its time waiting, and
the wait per commit grows with the store. The full CGN AWD import with
`sync=True` took 15 h on fancypants `/scratch`; the duration-flag pass over
51.6M rows took 89 min.

1,000 CGN AWD recordings on cheerilee `/scratch` (same recordings):

| Build | s per recording |
| --- | ---: |
| In RAM (`/dev/shm`), then a compacted copy to disk | 2.25 |
| `sync=False`, cache cleared per recording | 2.20 |
| `sync=False`, store closed and reopened per recording | 3.89 |

With `sync=False` the disk is no longer the limit on this sample; Python
work is (TextGrid parsing, building phrase trees, syllabification).
