# Bulk store builds: write speed and file size

A bulk build (a corpus import, then store-wide writes such as duration
flags) has two costs that ordinary use does not: waiting for the disk at
every commit, and LMDB pages left half full. This note gives the build
order that avoids both.

## Typical build

1. **Import.**
   - CGN AWD opens its new store with
     `Store(path, prepare_queries=False, sync=False)`: commits skip the
     disk flush and `close()` flushes once. It clears the object cache
     after each recording (`Store.clear_cache()`) instead of closing the
     store, because every close flushes. Committed work survives a Python
     crash, so an interrupted import resumes; a machine crash can corrupt
     the store: rebuild it, do not resume.
   - Common Voice keeps `sync=True` and commits per chunk of 10,000 clips
     (three commits per chunk), so flushes are already rare and a rerun
     after any crash resumes: clips whose audio has a phrase are skipped.
     It clears the object cache after each chunk.
   - `save_many` writes new rows and their label-index entries in one
     transaction, so an interrupted load never leaves rows without their
     index entries.
2. **Rerun** failed recordings or clips.
3. **Repairs**, then **duration assessment**: the duration flags depend on
   the labels and timings that repairs change. A repair after assessment
   means reassessing the affected populations.
4. **Audit** the store.
5. **Compact**, as the last step that writes: `compact(store)` in place,
   or `copy_store(store, destination, compact=True)` to a staging path,
   then close it, move it into place and reopen. Both rewrite every
   database in key order with append puts and compare every key and value
   with the source.
6. **Install** the compacted store.

## Why compact in key order

Importers insert keys in an order unrelated to key order, so LMDB splits
pages and leaves them about half full. LMDB's own `env.copy(compact=True)`
only drops free pages; it copies the half-full pages as they are, so
phraser's compaction does not use it. Iterating a cursor yields keys in
sorted order, and appending them fills each page before the next. Any
later write that lands between existing keys splits pages again, so
compact last.

CGN AWD store, 2026-12-07 (51.68M main entries, 51.66M label-index
entries):

| Store | Size |
| --- | ---: |
| After import, duration flags and audit | 12.90 GB |
| `env.copy(compact=True)` | 12.79 GB |
| Rewritten in key order | 6.73 GB |

The key-order rewrite took 114 s to write and 194 s including
verification, on fancypants `/scratch`.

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
