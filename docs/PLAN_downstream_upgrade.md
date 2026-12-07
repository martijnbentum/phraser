# Plan: upgrade the repos that depend on phraser

Follows `PLAN_store_registry.md` (the shared-store change in phraser) for
every repo that imports phraser, and defines one way to use the shared
`Store`.

## Repos

| repo | git | phraser installed | state | breaks on phraser main |
|---|---|---|---|---|
| echoframe | `main` | unpinned (`main`) | active | migrated (tag `echoframe-alignment-complete`) |
| fiemrok | `repo/` on `main`, docs dirty | `fiemrok_env` 6b7a73c (0.3.13) | active | `stores.py`, `lv_stores.py`, tests |
| decomposition | `main`, clean | unpinned | active | `eager_query_roots=` (vowels.py:54,75; vowel_embeddings.py:52) |
| codevectors | `repo/` on `main`, clean | unpinned | active | `models.open_store` (repo/stores.py:5) |
| diphone | `repo/` on `main` | unpinned, env 0.2.77 | stale (2026-09-30) | `close_phraser_stores`, per-function `close()` |
| sonority_rsa | `main` | unpinned | stale (2026-07-21) | only `attach_phraser_store` in tests |
| overview | `main`, scripts untracked | none declared | scripts recent | `phraser.copy`, `eager_query_roots=` (~15), Store subclasses |
| junk | not git | none | scratch | nothing; old phraser clones only |

Changes in phraser between the installed versions and main: see the API table in
"Reference" below. No store needs a rebuild for main. phraser 5e4b4c9
cannot read the current CGN store (key scan raises `KeyError: 6` on a
class rank it does not know); 6b7a73c and main can. Semantic repairs
(`scripts/migrate_overlap.py`; for CGN AWD `scripts/fix_syllable_labels.py`)
are a separate, per-store decision: the installed phraser revision does
not show whether a given LMDB copy already received them. Check the data
of each store before running either.

## Usage rule (the clean way)

Ownership: phraser owns open stores; echoframe owns the persistent
`source_id -> path` mapping; the application (top-level script) owns
shutdown.

1. A phraser store is obtained with `phraser.Store(path)`. Repeat calls
   return the same open instance; reuse is cheap once the store is
   prepared. `prepare_queries` defaults to True also on reuse: a
   `Store(path)` after a first `Store(path, prepare_queries=False)` runs
   the full key scan. Code that only loads known keys passes
   `prepare_queries=False`. Code that already holds a store (loops,
   helpers given a store or segment) keeps using that reference.
2. No caches whose only purpose is one live phraser instance per path:
   module globals, path-keyed dicts, lazy `_store` attributes, wrapper
   registries. A one-line `def cgn_store(): return
   Store(locations.cgn_lmdb)` per repo is the most that is needed, for
   the path default only. Caches with another purpose stay (computed
   features, selection items, a worker-local reference, diphone's
   phone-key alignment).
3. Closing follows ownership. Whoever creates a store for its own use
   closes that store (a test fixture or job with a temporary store closes
   it before deleting the directory). A store obtained by path for shared
   use is never closed by library code (echoframe, fiemrok helpers,
   analysis modules): `close()` closes it for every holder. A
   long-running process may close one corpus store once all its users are
   done. `phraser.close_stores()` only by a process owner that means to
   close every store.
4. echoframe knows phraser stores by `source_id -> path` only. It opens
   them with `phraser.Store(path, prepare_queries=False)` when needed and
   holds no live store and no back-reference.
5. No subclasses of `phraser.Store`: `Store.__new__` returns the
   already-open instance for the path, so a subclass opened after a plain
   `Store(path)` silently becomes the base class (and the other way
   round). Behaviour goes in functions that take a store.
6. Worker processes open their own store inside the worker (spawn or
   forkserver). Never pass or inherit an open store across fork.
7. Raw `lmdb.open` on a phraser store directory only for copy/compact
   targets and for read-only snapshot workers that need
   `readonly=True, create=False` and a transaction-id check (overview
   `apply_cgn_classifier_batches.planning_store`), until phraser offers
   an equivalent. Other reads go through `Store`.
8. Accessors for existing materials check `path.is_dir()` before
   `Store(path)`: opening a missing path creates a new empty store.
9. No locks around phraser store access: no consumer opens phraser
   stores from threads (echoframe's `StoreWriter` thread writes echoframe
   stores only; fiemrok imports `threading` only for the `RLock` in
   `lv_stores.py`), and parallel work uses spawn processes. phraser's
   registry has no first-open synchronisation and threaded loading gave
   no speed-up; documented in phraser (open stores before starting
   threads), no lock.

Dependencies: each repo declares phraser and echoframe as unpinned git
URLs and follows their `main`. `uv.lock` is gitignored and removed by
the pre-commit hook, so a fresh `uv sync` resolves the newest versions.

## Steps

### -1. Baseline (before any upgrade)

For each active repo (echoframe, fiemrok, decomposition, codevectors):
record the resolved phraser and echoframe revisions and one
representative result (segment keys, embedding values, selection
membership). Step 6 and each second-wave change compare against it.

### 0. phraser (core edits; agree each first)

- Done: `phraser.corpora.common_voice` is in `[tool.setuptools]
  packages` (checked in a built wheel).
- Output on open (separate change): `storage/lmdb_helper.py:249` prints
  `Scanning N keys...` on every key scan and `storage/store.py:85` prints
  `Store loaded in ...` on every open; both behind `store.verbose`, or
  remove.
- Fork safety: `lmdb_helper.DB` records `os.getpid()` at open and raises a
  clear error when used from another process (open point in
  `PLAN_store_registry.md`). The check must also cover `Store(path)`
  reuse (`Store.__new__` returns the registered instance without touching
  LMDB) and loads served from `_cache`. Test both in a forked child.
- Lazy refresh: `refresh_query_roots()` rebuilds the rank-to-keys dict
  at once (full key scan). phraser itself calls it after writes
  (`models/marker.py:172`, `repair/changes.py:582`, `store_copy.py`), so
  streaming writers pay a scan per call; overview's `MigrationStore` and
  `DeferredStore` exist only to make it lazy (clear `_cache`,
  `_classes_loaded`, `_rank_to_keys_dict`; reload on next query).
  Proposal: refresh invalidates, and re-prepares only for a store opened
  with `prepare_queries=True`. This removes both subclasses (usage rule
  5).
- Optional, on request from downstream:
  - `readonly=` (no create, read-only env, transaction id exposed) on
    `Store`/`DB`; would replace overview's raw read-only snapshot path.
  - public `TokenFilters` / `filter_candidates` (decomposition imports
    them from `phraser.sampling._selection`).
- Done: main pushed and tagged `before-echoframe-alignment` (f29b2b6,
  0.3.48) as a rollback point; downstream installs resolve from
  GitHub, not the local checkout. The thread constraint is
  documented in the README and the `Store` docstring.

### 0b. Contract test (phraser + echoframe, before any other repo)

Against the step-0 tag and the step-1 echoframe branch:

- Register a source; load it through two echoframe stores and through
  `phraser.Store(path)` directly; all three are the same instance.
- Close either echoframe store; the other and the direct phraser caller
  still load a segment from the source.
- Embedding lookup against an existing
  echoframe store (data written with the old code); existing
  `config.json` source mappings resolve (both sides resolve symlinks:
  echoframe `normalise_phraser_store_path`, phraser `_path_key`).

Release order: phraser pushed; echoframe tested against it and pushed;
then the consumers, each recording the resolved phraser and echoframe
revisions.

Done (echoframe `tests/test_shared_phraser_store.py` and the real-data
check in the echoframe plan, step 6). Tested pair: phraser
`before-echoframe-alignment` (f29b2b6) and echoframe
`echoframe-alignment-complete` (985e343); both tags are rollback points.
Consumers install phraser and echoframe unpinned from `main`.

### 1. echoframe (done)

Detailed plan: `echoframe/docs/archive/PLAN_shared_phraser_store.md`. In short:
`PhraserStoreRegistry` keeps only the `source_id -> path` mapping;
`load_phraser_store` returns `phraser.Store(path,
prepare_queries=False)`; `attach_phraser_store`, `open_phraser_stores`,
`close_phraser_stores` and the back-reference go; `Segment.embedding` is
not ported (no callers; `phraser_key_to_embedding`,
`phraser_keys_to_embeddings` and `Embedding.sub_embedding` cover it);
echoframe follows phraser `main` (unpinned). The pid check on
`lmdb_helper._ENV_CACHE` goes with the phraser fork-safety work.

### 2. fiemrok (`repo/`)

Detailed plan: `fiemrok/repo/docs/PLAN_phraser_upgrade.md` (supersedes
the notes below where they differ: `lv_stores.py` is removed).

- `stores.py`: globals and `_attach_*` go; functions
  `cgn_store()`/`stimuli_store()` return `Store(path)`; echoframe stores
  register phraser sources by `source_id, path`.
- `lexicon_validation/lv_stores.py`: drop the materials cache, `RLock`,
  owned/borrowed handles. Keep: the `FileNotFoundError` for missing
  materials (:32), the `_embeddings` cache of echoframe stores with its
  different-materials `ValueError` (:55). `close_stores()` closes only
  echoframe stores and clears `token_features` caches, never a phraser
  store; the exception path (:76-82) closes only the echoframe store it
  opened.
- Callers of removed APIs (`attach_phraser_store`, `echoframe_store`
  attribute, `close_phraser_stores`): `lexicon_validation/embeddings.py:71`,
  `neighbour_results.py:194`, `pipeline.py` `_local_phraser_store`.
- `token_features._items` cache: keep (identity + `is_open()` stays
  valid).
- Already broken today, fix or delete: `phone_analysis/codebooks.py:5`,
  `phone_model_outputs.py:7,18`, `archive/word_model_outputs.py:152`
  (`from stores import cgn` binds `None`; `stores.attach_cgn` does not
  exist).
- Tests: `test_lv_shared_stores.py` (rewrite: the owned/borrowed
  assertions at :67-68, :82-87, :131-132 can no longer hold),
  `test_neighbour_results.py:138,553,580,617-649`,
  `test_lexicon_validation_pipeline.py:175,218-284,404-418`,
  `test_cross_boundary_embeddings.py:53-93,265`,
  `testframe_offset_validation.py:209`, `test_neighbour_export.py:92`.
- Unpinned phraser and echoframe entries in `requirements.txt`; rebuild
  `fiemrok_env` from `main`.

### 3. decomposition and codevectors (active)

- decomposition: `eager_query_roots=False` -> `prepare_queries=False`
  (vowels.py:54,75; vowel_embeddings.py:52); `selection.load_store` and
  windowed_embeddings.py:129 call `Store(path)` directly; attach ->
  register (vowel_embeddings.py:87). `_worker_store` in vowels.py may stay
  (per spawned worker) or become `Store(path)` in the task.
- codevectors: `repo/stores.py` becomes `Store(locations.cgn_lmdb)` in a
  function (no import-time open); attach -> register (stores.py:11).
- Both: declare phraser (unpinned); codevectors has two requirements
  files.

### 4. diphone and sonority_rsa (stale; minimal)

- diphone: attach -> register at ~9 sites (f1f2_experiment.py:158,
  f0_experiment.py:154, cnn_phase_diagnostics.py:139,
  decomposition/extract_embeddings.py:44, decomposition/extract_mfcc.py:54,
  decomposition/load_embeddings.py:169, probing/extract_embeddings.py:48,
  probing/extract_mfcc.py:98, probing/train_binary_embedding_probe.py:457)
  and the fakes in 3 test files; remove `close_phraser_stores()`
  (load_embeddings.py:50), `cgn.close()` (compute_marker_mfcc.py:28),
  `owns_store` closes (load_mfcc.py:39, extract_mfcc.py:92,
  cnn_phase_diagnostics.py:122,247); merge the four CGN loaders
  (probing/metadata.py:583, decomposition/sampling.py:209,
  load_embeddings.py:177, marker_analysis.py:11) into one `Store(path)`;
  drop the lazy `_store` attributes (metadata.py:35,417). Declare phraser
  in requirements.txt (one entry, unpinned); env is at 0.2.77, so section B
  changes also apply - run its tests. Keep the phone-key alignment
  handling in `probing/metadata.py` (a separate problem). Verify one
  extraction followed by retrieval through its persisted source_id.
- sonority_rsa: attach -> register in tests/conftest.py:45; the fixture
  owns its temporary store and closes that store in teardown (usage rule
  3; otherwise it stays in the registry);
  drop `redirect_stdout` once phraser no longer prints on open.

### 5. overview scripts (untracked)

Decide first: fix in place, move the still-needed ones into
`phraser/scripts/`, or retire (most are one-off CGN migrations already
run). If kept:

- `phraser.copy` -> `phraser.store_copy`, preferably the public
  `compact`/`copy_store` instead of `_verify_copy` & co.
- `eager_query_roots=False` -> `prepare_queries=False` (~15 sites).
- `MigrationStore`, `DeferredStore`: plain `Store` once phraser has the
  lazy refresh (step 0). Without it, keep them and construct them before
  anything else opens the same path. Test on a disposable store copy: a
  write followed by refresh sees the new membership without a full scan.
- `READ_STORES` / `planning_store` (apply_cgn_classifier_batches.py:22-41)
  and the read-only env swap (audit_cgn_rebuilt_store.py:66-69): keep
  until phraser has `readonly=`. They give read-only/no-create access and
  a transaction-id snapshot check (:103, :222); `prepare_queries=False`
  gives neither.
- Acceptance before replacing any wrapper: read-only/no-create and the
  snapshot check still hold; after a write, the next query sees the
  changed membership with no eager scan during refresh.
- Private imports (`_WordTimeline`, `_existing_error_regressions`,
  `value_key_to_instance` - now in `storage/object_loader.py`).

### 6. Verify

- Each repo, from a fresh environment: record the resolved phraser and
  echoframe commits; test suite green against phraser and echoframe
  `main`.
- One end-to-end run per active repo, old environment versus new: fiemrok
  lexicon validation; decomposition vowel embeddings; codevectors CI
  counts. Compare source_ids, segment keys, embedding shapes and values,
  time and peak RSS.

## Second wave: duplicated functionality (optional, after step 6)

Not needed for the upgrade; each is a separate change. The replacements
are candidates, not equivalents: each must reproduce the current result
on a fixture before it replaces anything (compare full ordered key lists
or mapping tables against the step -1 baseline). Known differences:

- codevectors `phraser_handler.py` excludes components (`filter_comps`
  `'acdhm'`), uses strict bounds (`>`, `<`) and returns all matches;
  `select_audios(components=...)` includes, phraser bounds are
  inclusive, `sample_*_tokens` samples. A swap would change the research
  population unless the fixture (boundary durations, excluded
  components) matches.
- diphone `phoneme_mapper.py` / `cgn_phonemes.py` include corpus-specific
  filename recoding and language-specific mappings. The line count is an
  inventory to investigate, not removable code: compare the mappings in
  use, including unknown symbols and historical filenames, and keep a
  small adapter for conventions phone_mapper does not cover.

| repo | hand-rolled | phraser / sibling replacement |
|---|---|---|
| codevectors | `phraser_handler.py` component parsing and duration filters over `.all()` | `phraser.sampling.cgn.select_audios(components=...)`, then `audio.phrases`; `sample_*_tokens(min/max_duration_ms=...)` (bounds inclusive) |
| decomposition | `selection.filter_on_component`, `vowels.py:96` component from filename | `phraser.sampling.cgn.select_audios` |
| diphone | `phoneme_mapper.py`, `cgn_phonemes.py` (~900 lines) | `phone_mapper` (cgn, maus) |
| diphone | `probing/select_flemish_phones.py:65-142` sampling | `sample_audios` + `sample_phone_tokens(..., random_seed=)` |
| overview | `lru_cache` wrappers around dutch_syllabifier; `sys.path` hack | `phraser.phonology.syllabify` |
| overview | cursor walks over key ranges | `store.audios`, `audio.syllables` |
| junk | `make_dutch_disc_words_json.py` DISC mapping | `phone_mapper` |

Legitimately custom, keep: decomposition `vowel_sets.sample_cell`
(recording-disjoint split), sonority_rsa sonority weights.

## Reference: phraser API changes since the installed versions

After 6b7a73c (fiemrok env, old echoframe): `Store(path, prepare_queries=True)` only
(`fraction`, `eager_query_roots`, `verbose=` raise TypeError); shared
instance per resolved path; `close()` for every holder; `close_stores()`;
`store.path` is a resolved `Path`; `open()` raises if another instance
holds the path; `Segment.embedding`, `phraser/segment_embeddings.py`,
`echoframe_store` removed; `query.Data(eager=)` removed; `phraser.copy` ->
`phraser.store_copy`; CGN scripts -> `phraser.corpora.cgn`; TextGrid
`replace`/`upsert` removed; segment identity includes `speaker_id`;
phone features follow `Audio.language`; missing row raises KeyError.

5e4b4c9 to 6b7a73c (old echoframe only): flat modules moved into
`phraser.storage`, `phraser.models`, `phraser.phonology`,
`phraser.textgrids`; errors in `phraser.errors`; syllabify functions
renamed; `*_query` properties -> `filter_<level>()` returning lists;
`duration_seconds` is a property; unknown constructor kwargs raise.
