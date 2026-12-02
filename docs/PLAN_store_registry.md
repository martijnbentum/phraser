# Plan: one shared Store per path (phraser, echoframe, fiemrok)

Goal: every process holds at most one phraser `Store` per store path, so a
store is never loaded twice, and the ad-hoc store caches in echoframe
(`PhraserStoreRegistry` live stores) and fiemrok (`repo/stores.py`
globals, `repo/lexicon_validation/lv_stores.py`) are no longer needed.
Backward compatibility is not a goal: all three repos have one user.

## State

phraser: done, on `main` (519350c, version 0.3.44, pushed with tags).
echoframe and fiemrok: not started (steps 1 and 2 below). Both install
phraser from GitHub at a pinned commit (echoframe `uv.lock`, fiemrok
`fiemrok_env` at 6b7a73c), so they run the old phraser until it is
upgraded there; upgrade it only together with their step.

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
`/scratch/mbentum/bench_load_20261201/stores/`; taken with gc.freeze)

| | d55b81b (`load-speedup-3`) | `shared-store-registry` |
|---|---|---|
| full preload CGN / CV English | 383 / 191 s | 258 / 127 s |
| open CGN, CV English, CV French in one process | 20.9 / 48.7 / 69.3 s | 15.0 / 7.1 / 2.4 s |
| reopen CV French after close, others open | 53.4 s | 2.3 s |
| workload after closing one store | 122.9 s | 26.5 s |

Checksums of every 1000th object per class are identical to d55b81b for
CGN, CV English and CV French. Loading in threads is not faster (3.12:
185 s sequential, 234 s threaded; free-threaded 3.14 with `PYTHON_GIL=0`:
181 s threaded).

## Steps

### 1. echoframe

Files: `echoframe/echoframe/phraser_registry.py`, `echoframe/echoframe/store.py`,
`echoframe/tests/test_model_registry.py` (asserts on `echoframe_store`
back-reference, lines ~322-353).

- `PhraserStoreRegistry` keeps only the persistent source_id ↔ path
  mapping (`register`, `load_path`, `source_ids`, `segment_to_source_id`,
  `segments_to_source_id`); drop its live store dict, `attach`,
  `open_phraser_stores`, `close_phraser_stores`, `_is_open`.
- `Store.load_phraser_store(source_id)` returns
  `phraser.Store(path, prepare_queries=False)` (the shared instance).
- Remove `Store.attach_phraser_store` (and `set_back_reference`),
  `Store.open_phraser_stores`, `Store.close_phraser_stores`.
- Add `Store.segment_embedding(segment, model_name, layer, collar=500,
  fallback=False)`: stored embedding for a phraser segment; with
  `fallback`, walk ancestors (phone -> syllable -> word -> phrase) and
  return the first ancestor embedding sliced to the segment. The logic and
  tests are in phraser git history at tag `load-speedup-5-key-scan`:
  `phraser/segment_embeddings.py`,
  `tests/test_segment_embedding_fallback.py`,
  `tests/test_segment_embeddings_forwarding.py`.

### 2. fiemrok

Files: `fiemrok/repo/stores.py`, `fiemrok/repo/lexicon_validation/lv_stores.py`,
`fiemrok/repo/tests/test_neighbour_results.py`,
`fiemrok/repo/tests/test_lv_shared_stores.py`.

- `stores.py`: replace the module globals (`cgn`, `stimuli`,
  `echoframe_*`) and the `_attach_*` helpers with plain functions;
  phraser stores via `Store(path)`, phraser sources registered on the
  echoframe store by source_id and path (no attach).
- `lv_stores.py`: drop the path-keyed cache, lock and owned/borrowed
  handles for phraser stores; it must not call `close()` on a phraser store
  it did not open for itself (close now closes it for every holder).
- Callers of removed APIs: `attach_phraser_store`, `echoframe_store`
  attribute, `close_phraser_stores`.

### 3. upgrade, push, verify

- Upgrade phraser in echoframe and fiemrok only together with steps 1 and 2.
  With the new phraser and the old echoframe/fiemrok code, echoframe
  `close_phraser_stores()` and fiemrok `lv_stores` close the shared store
  under fiemrok's globals (`ClosedStoreError`).
- Push echoframe and fiemrok.
- One end-to-end run of a real job, `main` versus the new code (e.g. a
  fiemrok lexicon-validation run, or embedding extraction over CGN with a
  CV store open), tag `load-speedup-3-preload-getmulti` versus `main`:
  time, peak RSS, identical results.

## Open points

- Fork safety: a child forked with open stores inherits `_OPEN_STORES`;
  `Store(path)` there returns the parent's store and silently uses the
  inherited LMDB environment (unsupported by LMDB). py-lmdb 3.0.0 refuses a
  fresh open of the same files in the child ("already open in this
  process") unless the inherited environment is closed first. Proposed:
  `lmdb_helper.DB` records `os.getpid()` at open and raises a clear error
  when used from another process (open stores inside workers, forkserver or
  spawn start method). echoframe `lmdb_helper._ENV_CACHE` has the same
  issue. Workers that do not use stores are unaffected.
- The benchmark folder `/scratch/mbentum/bench_load_20261201/` on
  fancypants (store copies, scripts, `venv_ft`, `uv_cache`) can be deleted
  when no longer needed.
