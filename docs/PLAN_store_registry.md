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
  not free a store; `close()` does.
- Removed: `fraction`, `eager_query_roots`, `verbose=` (now an attribute),
  `open_store`, `Segment.embedding`, `phraser/segment_embeddings.py`, the
  `echoframe_store` back-reference.
- gc: a load of more than `_GC_PAUSE_MIN` (100,000) keys collects, pauses gc,
  then freezes all objects (`gc.freeze`). Freezing is process-wide;
  `gc.unfreeze()` runs only when the last open store closes.

### Close and cache eviction

While other stores stay open, frozen objects are never collected, so a
closed store's reference cycles (loaded objects linked through
`_children` / `_parent`, store and query roots) stayed in memory until the
last store closed. `close()` now:

- removes the cached lists of related objects (`CACHED_RELATION_LISTS`,
  declared on `Audio`, `Speaker`, `Segment`; `()` on `Phone` and `Marker`),
  only when other stores are open and objects are frozen
  (`store._unlink_objects`, never reads `obj.__dict__`: that builds a dict
  per object, 23 s for CV French);
- drops the key lists and query roots (`store.phones` on a closed store
  raises `ClosedStoreError`; `open()` attaches them again);
- resets `_classes_loaded`, so `preload_class_instances` after
  `close()` + `open()` loads again.

Every other removal from the cache goes through `Store._evict(keys, keep)`
or `Store.clear_cache()` (delete, update, tree replacement, objects replaced
under the same key on save, marker bulk delete, repair refresh,
`store_copy`); while objects are frozen these unlink the evicted objects
the same way, except objects that stay cached under another key.

`store.path` and the LMDB environment use the canonical path (the registry
key), so `open()` after a change of working directory reopens the same
database.

Tests: `tests/test_store_load_builder.py` (`TestGarbageCollection`),
`tests/test_store_registry.py`; 660 tests pass.

### Measurements (fancypants, Python 3.12, copies in
`/scratch/mbentum/bench_load_20261201/stores/`)

| | d55b81b (`load-speedup-3`) | `shared-store-registry` |
|---|---|---|
| full preload CGN / CV English | 383 / 191 s | 258 / 127 s |
| open CGN, CV English, CV French in one process | 20.9 / 48.7 / 69.3 s | 15.0 / 7.1 / 2.4 s |
| reopen CV French after close, others open | 53.4 s | 2.3 s |
| workload after closing one store | 122.9 s | 26.5 s |

Close fix, closing one store while the others stay open, 100k phrases
navigated (`children`, `parent`):

| | without fix | with fix |
|---|---|---|
| close CGN | 34.0 s, 11.5 GB RSS after | 46.6 s (unlink pass 10.3 s), 7.2 GB RSS after |
| close CV French | 2.6 s, ~0.9M objects left frozen | 8.4 s, none left |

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
