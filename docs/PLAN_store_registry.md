# Plan: one shared Store per path (phraser, echoframe, fiemrok)

Goal: every process holds at most one phraser `Store` per store path, so a
store is never loaded twice, and the ad-hoc store caches in echoframe
(`PhraserStoreRegistry` live stores) and fiemrok (`repo/stores.py`
globals, `repo/lexicon_validation/lv_stores.py`) are no longer needed.
Backward compatibility is not a goal: all three repos have one user.

## State

phraser: done, on `main` (519350c, version 0.3.44, pushed with tags).
echoframe: done, follows phraser `main` (unpinned); rollback tags
`echoframe-alignment-complete` (echoframe) and `before-echoframe-alignment`
(phraser, f29b2b6). fiemrok: not started; its env has an old phraser
commit (`fiemrok_env` at 6b7a73c), so it runs the old phraser until it
is upgraded there; upgrade it only together with its step.

Tags on phraser:

| tag | commit | state |
|---|---|---|
| `pre-load-speedup` | b97e534 | before the load speed-ups |
| `load-speedup-1-structs` | f5039db | record and key structs prepared once |
| `load-speedup-2-one-pass-gc-freeze` | 49671f2 | objects built in one pass; gc paused and frozen in large loads |
| `load-speedup-3-preload-getmulti` | b3aad49 | preload without result bookkeeping; `getmulti` |
| `load-speedup-4-generated-loader` | 2da392a | one generated loader per class |
| `load-speedup-5-key-scan` | ef64610 | plain cursor loop for key lists |
| `shared-store-registry` | 519350c | one shared Store per path per process |

### phraser API

- `Store(path, prepare_queries=True)` returns the store already open for
  `path` in this process (`store._OPEN_STORES`, keyed by the resolved path),
  or opens it. A reused store is never reloaded; `prepare_queries=True` on a
  reused store loads its key lists if they are not loaded yet.
- `prepare_queries=True` (default) loads the key lists of all classes at
  open; `False` loads them on first query use.
- `store.close()` closes the store for every holder and removes it from the
  registry; `Store(path)` then opens a new instance. `close_stores()`
  closes all.
- The registry keeps open stores alive: `store = None` / `del store` does
  not free a store; `close()` removes the registry reference. Materialized
  query roots can still retain loaded objects while the Store is referenced.
- Removed: `fraction`, `eager_query_roots`, `verbose=` (now an attribute),
  `open_store`, `Segment.embedding`, `phraser/segment_embeddings.py`, the
  `echoframe_store` back-reference.
- gc: a load of more than `_GC_PAUSE_MIN` (100,000) uncached keys pauses
  gc and restores its previous state afterwards, as before the speed-ups.
  No collect, no `gc.freeze`.
- `close()` closes the LMDB environment, clears the cache, resets
  `_classes_loaded` (so `preload_class_instances` after `close()` +
  `open()` loads again) and leaves the registry.

### Review note: close and query caches (2026-12-02)

Stores are typically populated once with transcription metadata, possibly
cleaned up, then mostly read. Continuous editing is not the expected use.
Stale query results after `close()` + `open()` when another store changed
the database are therefore a minor edge case, not a reason to restore the
previous lifecycle machinery. Keep the simplified implementation.

Memory retention is a separate concern: materialized query roots can keep
loaded objects alive after `close()` even after garbage collection, while
the Store object remains referenced. Only add small query-cache cleanup on
`close()` if releasing that memory while retaining the Store object becomes
a required use case; rebuild query roots on `open()` if that cleanup is
added. This does not require restoring GC freezing or relation unlinking.

### gc.freeze (removed)

Tags `load-speedup-2` to `shared-store-registry` froze all objects after a
large load. Frozen reference cycles are never collected, which required
removing cached relation lists (`_children`, `_phrases`, ...) on close and
on every cache eviction. That removal also dropped staged, unsaved
children: with objects frozen, `replace_children` followed by a cache
clear (repair refresh, `store_copy`) gave the persisted tree back. Freezing
also froze unrelated objects of the process until the last store closed.

What freezing bought (`bench_gc.py`, 10M CGN phones, then 20M long-lived
allocations):

| gc handling | load | later workload | longest gc pause |
|---|---|---|---|
| freeze | 48.9 s | 19.4 s | 2.5 s |
| pause during load | 54.3 s | 60.4 s | 8.2 s |
| none | 95.0 s | 48.1 s | 6.8 s |

Python 3.12. On Python 3.14 (3M words, local) the later workload is about
the same with or without freezing; a full collection over 3M loaded
objects takes 1.3 s.

`store.path` and the LMDB environment use the canonical path (the registry
key), so `open()` after a change of working directory reopens the same
database.

Tests: `tests/test_store_load_builder.py` (`TestGarbageCollection`),
`tests/test_store_registry.py`; 652 tests pass.

### Measurements (fancypants, Python 3.12, copies in
`/scratch/mbentum/bench_load_20261201/stores/`)

CGN, CV English and CV French fully preloaded in one process (85M
objects), then workloads; `bench3/bench_three.py`, one run per version.
pre = `pre-load-speedup`; freeze = 79639dc; current = e84c940 (pause only,
generated loader, plain key scan).

| step | pre | freeze | current |
|---|---|---|---|
| open CGN (key scan) | 20.6 s | 14.8 s | 14.8 s |
| preload CGN / CV English / CV French | 898 / 608 / 226 s | 267 / 142 / 39 s | 273 / 155 / 37 s |
| total preload | 1732 s | 448 s | 466 s |
| gc during preload (longest pause) | 605 s (112 s) | 7.5 s (1.6 s) | 37 s (12 s) |
| memory after loading | 98 GB | 69 GB | 69 GB |
| navigate 1M words (`parent`, `children`) | 11.1 s | 11.4 s | 8.6 s |
| allocate 20M long-lived objects | 131 s | 25 s | 75 s (one 67 s pause) |
| full `gc.collect` | 88 s | 0.4 s | 49 s |
| close CV French | n/a | 9.6 s | 2.4 s |

The progress bar in the key scan cost about 5 s per CGN open (20.1 s with
it, 14.8 s without). Record decoding alone (1.5M CGN records, Python 3.14
local): pre 3.90 s, prepared structs with `__dict__.update` 3.09 s,
generated loader 1.40 s.

Checksums of every 1000th object per class are identical for pre, freeze
and current on CGN, CV English and CV French. Loading in threads is not faster (3.12:
185 s sequential, 234 s threaded; free-threaded 3.14 with `PYTHON_GIL=0`:
181 s threaded).

## Steps

The downstream steps are in two plans:

- `docs/PLAN_downstream_upgrade.md`: all repos that depend on phraser
  (echoframe, fiemrok, decomposition, codevectors, diphone, sonority_rsa,
  overview), usage rules for the shared `Store`, phraser prerequisites,
  rollout order.
- `echoframe/docs/archive/PLAN_shared_phraser_store.md`: echoframe, migrated
  first; the other repos follow later.

Decisions:

- `attach_phraser_store` is removed without an alias; callers use
  `register_phraser_store(source_id, store.path)`.
- `Segment.embedding` / `phraser/segment_embeddings.py` are not ported to
  echoframe: no callers; echoframe's `phraser_key_to_embedding`,
  `phraser_keys_to_embeddings` and `Embedding.sub_embedding` cover them.
- Upgrade phraser in echoframe and fiemrok only together with their
  migration: with the new phraser and the old code, echoframe
  `close_phraser_stores()` and fiemrok `lv_stores` close the shared store
  for every holder (`ClosedStoreError`).

## Open points

- Fork safety: a child forked with open stores inherits `_OPEN_STORES`;
  `Store(path)` there returns the parent's store and silently uses the
  inherited LMDB environment (unsupported by LMDB). py-lmdb 3.0.0 refuses a
  fresh open of the same files in the child ("already open in this
  process") unless the inherited environment is closed first. Proposed:
  `lmdb_helper.DB` records `os.getpid()` at open and raises a clear error
  when used from another process (open stores inside workers, forkserver or
  spawn start method). The check also covers `Store(path)` reuse and
  loads served from `_cache`, which do not touch LMDB. echoframe
  `lmdb_helper._ENV_CACHE` has the same issue. Workers that do not use
  stores are unaffected.
- Threads: `Store(path)` is not safe for concurrent first open (lookup
  and open are separate). No caller opens stores from threads and
  threaded loading is slower; document "open stores before starting
  threads" in the README and `Store` docstring. No lock.
- The benchmark folder `/scratch/mbentum/bench_load_20261201/` on
  fancypants (store copies, scripts, `venv_ft`, `uv_cache`) can be deleted
  when no longer needed.
