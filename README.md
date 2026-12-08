# phraser

`phraser` is a small Python package for working with time-aligned speech
annotations backed by LMDB. It models hierarchical speech data such as
`Audio`, `Phrase`, `Word`, `Syllable`, `Phone`, and `Speaker`, and provides
helpers for serialization, key generation, querying, and corpus imports.

The package is aimed at workflows where you want to:

- store aligned speech annotations in LMDB
- load and traverse phrase and segment hierarchies
- query objects by attributes and relations
- build or inspect speech datasets programmatically

## Install

The project now uses `pyproject.toml` and can be installed as a normal Python
package.

Create a local `.env` file before using the package. A starter template is
provided in [`example_env`](./example_env).

### Install with `pip`

```bash
pip install git+https://github.com/martijnbentum/phraser.git
```

### Install with `uv pip`

```bash
uv pip install git+https://github.com/martijnbentum/phraser.git
```

### Editable install

With `pip`:

```bash
git clone git@github.com:martijnbentum/phraser.git
cd phraser
mkdir -p .build
pip install -e .
```

With `uv pip`:

```bash
git clone git@github.com:martijnbentum/phraser.git
cd phraser
mkdir -p .build
uv pip install -e .
```

Editable-install metadata is stored in `.build/` instead of creating
`*.egg-info` at the repository root.

## Git-based dependencies

This project has required Git-based runtime dependencies:

- `ssh-audio-play`
- `webmaus`
- `frame`
- `phone-mapper`

They are declared in [`pyproject.toml`](./pyproject.toml). The current package
configuration uses `git+https` URLs, so installation requires:

- Git to be installed
- network access to GitHub
- permission to access the referenced repositories when they are private

## Configuration

Copy [`example_env`](./example_env) to `.env` and update the paths for your
machine.

```bash
cp example_env .env
```

Supported variables:

- `PHRASER_DATA_DIR`: base data directory used by the package
- `PHRASER_DEFAULT_LMDB`: LMDB path for the default database
- `PHRASER_CGN_LMDB`: LMDB path for the CGN database

Example:

```dotenv
PHRASER_DATA_DIR=/path/to/phraser-data
PHRASER_DEFAULT_LMDB=/path/to/phraser-data/default_lmdb
PHRASER_CGN_LMDB=/path/to/phraser-data/cgn_lmdb
```

### `ssh_audio_play` and the same `.env`

Yes, the same `.env` can also be used for `ssh_audio_play` configuration if
that dependency reads settings from process environment variables. `phraser`
forwards any `.env` keys starting with `SSH_AUDIO_PLAY_` into `os.environ`
when the package configuration is loaded.

## Example

### Load the default cache

```python
from phraser import load_cache

load_cache()
```

### Access objects from the package API

Every segment is constructed with its identity: `label`, `start`, `end`,
`audio_id`, and `speaker_id`. Construction stages the object in memory;
nothing is written until an explicit save.

```python
from phraser import Audio, Phrase, Word, Syllable, Phone, Speaker, Store

store = Store("/path/to/lmdb")
audio = store.create(Audio, filename="example.wav")
speaker = store.create(Speaker, name="spk1", dataset="demo")

identity = dict(audio_id=audio.identifier, speaker_id=speaker.identifier)
phrase = store.create(Phrase, label="hello world", start=0, end=1200,
    **identity)
word = store.create(Word, label="hello", start=0, end=500, **identity)
syllable = store.create(Syllable, label="he", start=0, end=250, **identity)
phone = store.create(Phone, label="h", start=0, end=100, **identity)
```

### Open a store

A process has one `Store` per path: `Store(path)` returns the store that is
already open for that path (with everything it has loaded), or opens it.

```python
from phraser import Store, close_stores

store = Store('/path/to/lmdb')    # ready to query
same = Store('/path/to/lmdb')     # the same object, nothing reloads
```

By default opening also loads the key lists of all classes, so the first
query does not wait for the key scan. For work on known keys, skip it:

```python
store = Store('/path/to/lmdb', prepare_queries=False)
phone = store.load(phone_key)  # direct read, no whole-store key scan
list(store.phones.filter(label='a'))  # the first query loads the key lists
```

`prepare_queries=True` (the default) on a store that is already open loads
its key lists if they are not loaded yet; `False` never undoes it. Only key
loading is deferred, not model-object loading. `repr(store)` is cheap;
`str(store)` requests database counts and can trigger the scan.
`store.refresh_query_roots()` always rebuilds the key lists.

`store.close()` closes the store for every user of it; `Store(path)` opens
it again. `close_stores()` closes all open stores.

Loads of more than 100,000 uncached keys pause garbage collection while
they run. After a large preload, a job that creates many long-lived
objects pays a full collection now and then: about a minute per ~20M new
objects with 85M objects loaded (Python 3.12). A job that does not edit
stores can avoid this by calling `gc.freeze()` in its own script after
preloading; frozen objects are never collected, so do not freeze in jobs
that edit, delete or repair.

Open stores before starting threads: `Store(path)` is not safe for a
concurrent first open of the same path from several threads (lookup and
open are separate steps), and there is no lock.

### Stage and save a phrase tree

On a `Segment`, only `save` and `delete` touch the database; every other
method and property (`add_parent`, `add_children`, `replace_children`, ...)
works in memory. Linking stages a tree; persisting it is an explicit call
to `store.save_phrase_trees`, which validates each tree and writes nothing
when any validation fails.

```python
phrase.add_children([word])       # staged, never writes
word.add_children([syllable])
syllable.add_children([phone])
phrase.validate_tree()            # optional early check

store.save_phrase_trees([phrase])
```

### Convert TextGrid annotations

TextGrid conversion is store-bound staging. Pass a `Store`: conversion
suppresses individual constructor/link writes so the loader can build all
`Phrase`, `Word`, `Syllable`, and `Phone` objects in memory and batch-save them
later.

```python
from phraser import Store
from phraser import textgrids

store = Store("/path/to/lmdb")
items = textgrids.textgrid_filename_to_database_objects(
    "example.TextGrid",
    audio=audio,
    speaker=speaker,
    store=store,
)

textgrids.save_textgrid_items(items, store=store, existing="append")
store.refresh_query_roots()
```

`save_textgrid_items()` supports `existing="append"` and `"add_missing"`.
`"add_missing"` runs an existence check using phrase identity
`(audio_id, speaker_id, start)`, skips phrases already stored, and requires an
existing `Audio` object. TextGrid imports do not replace stored phrases; use
`Store.save_phrase_trees(..., overwrite=True)` or the repair change-plan API.

### Build a CGN database from original AWD alignments

CGN has two import paths in `phraser.corpora.cgn`, one per alignment:

- `build_cgn_awd_textgrid_db` builds a fresh database directly from the
  original paired `.ort` phrase annotations and `.awd` word/phone
  alignments. It has no dependency on the WebMAUS CGN modules or
  `phraser.textgrids`.
- `prepare_cgn_webmaus_import` and `load_cgn_webmaus_textgrids_to_db` import
  WebMAUS-generated TextGrids, a different alignment of the same recordings.

The AWD builder takes phrase boundaries from the speaker tiers in `.ort`,
word and phone timing from the matching speaker, `_FON`, and `_SEG` tiers in
`.awd`, and maps CGN phones to IPA with phone_mapper's Dutch `cgn_sampa`
alphabet (`language('nld')`). Syllable tiers are derived during import with
`syllabifier` (Dutch, its default method `rules`).

The builder is a Python/IPython workflow rather than a CLI. It recursively
collects files below `audio_dir`, `awd_dir`, and `ort_dir`, then matches them
by bare recording stem, for example `fn000001.awd`, `fn000001.ort`, and
`fn000001.wav`. Their relative subdirectories do not need to match. Duplicate
stems within any one source directory are rejected. The defaults come
from `phraser.locations`, so the AWD and WebMAUS imports share them:

- audio: `PHRASER_CGN_BASE/data/audio/wav/`
- AWD: `PHRASER_DATA_DIR/awd/`
- ORT: `PHRASER_DATA_DIR/ort/`
- database: `PHRASER_CGN_AWD_LMDB` (default `PHRASER_DATA_DIR/cgn_awd_lmdb`)
- speakers: `PHRASER_CGN_BASE/data/meta/text/speakers.txt`
- report: `PHRASER_DATA_DIR/cgn_awd_import_report.json`

`PHRASER_CGN_BASE` defaults to `/vol/bigdata/corpora2/CGN2/` and
`PHRASER_DATA_DIR` to the repository `data/` directory; set either in `.env`
(see `example_env`). With all defaults, the import can be started as follows:

```python
from phraser.corpora.cgn.build_cgn_awd_textgrid_db import build_cgn_awd_database

report = build_cgn_awd_database(show_progress=True)

report.to_dict()
```

The default target is separate from the WebMAUS CGN database. The builder
refuses the configured WebMAUS CGN database and refuses any non-empty target
unless `resume=True` is supplied. Resume mode loads the database Audio records
once and fast-skips earlier recordings by normalized audio filename. It fully
audits the final three stored recordings, skipping each only when its staged
phrase signature matches. Missing label-index entries in that tail are
repaired in one batch; a partial or changed phrase signature is reported as
an error. This tail audit relies on deterministic source order and the rule
that database-write errors stop the import immediately.

Source-data errors occur before database writes, are reported and skipped,
and are retried on the next resume. Once database writing for a recording
starts, any write error aborts the run so an incomplete write cannot be
followed by later recordings. Set `strict_pairs=True` to require the audio,
ORT, and AWD directories to contain the same recording stems.

The import saves one recording at a time. `show_progress` controls the
corpus-level recording bar. LMDB retains its existing segment-batch progress
display. Equal-sized segment bars are the main segment rows followed by their
label-index entries; small bars usually represent newly saved speakers.

### Timing and phone annotation flags

Segments expose four independent boolean properties:

| Property | Intended objects | Meaning when set |
| --- | --- | --- |
| `timing_uncertain` | Any segment with a timing concern | A known concern about this object's timing, including a boundary inferred without acoustic verification |
| `shared_phone` | Phone | The source identifies this phone as shared across words |
| `missing_shared_phone` | Word or Syllable | A source-confirmed shared phone is missing from this object's linked phones |
| `inserted_phone` | Phone | The source identifies an inserted linking sound between words |

False means no concern or sharing information has been recorded for that
flag; it does not mean the annotation was verified. Sharing alone does not
imply uncertain timing. These properties describe each object's own state:
setting one does not set flags on parents, children, or neighboring words.
`inserted_phone` records inserted linking sounds separately from sharing.
Setting `phone.inserted_phone = True` does not set `shared_phone` or
`timing_uncertain`; it takes effect in the store only after explicitly saving.

```python
phone.shared_phone = True
word.missing_shared_phone = True
syllable.missing_shared_phone = True

# If this phone's boundary was inferred during a repair:
phone.timing_uncertain = True
syllable.timing_uncertain = True

store.save_many([phone, word, syllable], overwrite=True)
```

Assignments accept only `True` or `False` and modify memory until explicitly
saved. Flags do not change timing, parent links, `.phones` results, or audit
rules. In particular, `missing_shared_phone` records a known relationship
gap; it does not retrieve or attach the shared phone. Importers do not set
these flags automatically.

The existing flags byte stores duration assessments in bits 0–1,
`timing_uncertain` in bit 2, `shared_phone` in bit 3, and
`missing_shared_phone` in bit 4. `inserted_phone` uses bit 5 (`0x20`);
bits 6–7 remain unallocated. Setters preserve every unrelated bit.
Existing zero-valued flags read False, and the binary layout is unchanged.

### Speech overlap

`segment.overlap` is true when the segment's time span intersects a
non-silence word from another speaker in the same audio. This applies to
phrases, words, syllables, and phones. Touching boundaries do not count.
A phrase includes its pauses, so it can overlap while all its words do not.
`segment.overlap_items` returns the word evidence for that status and is
equivalent to `segment.overlap_words`.

Use `segment.overlap_phrases`, `segment.overlap_syllables`, and
`segment.overlap_phones` to inspect intersecting other-speaker segments at
other levels. These report time intersections in the same audio, without
changing the word-based status rule. For example, a word during another
speaker's phrase pause can have nonempty `overlap_phrases` while its
`overlap_words` is empty and `overlap` is false. Phone results include
explicit silence phones when their spans intersect. Results use persisted
annotations and are ordered by start time, then end time.

`segment.overlap_all_items()` combines these results across the hierarchy:
phrases, words, syllables, then phones, ordered by time within each level.
A nonempty result does not imply `overlap=True`; only words determine status.

Marker overlap properties retain their separate annotation-link behavior.

Stored `overlap_code` values are `0` (computed false), `1` (computed true),
and `9` (not computed). Code `9` computes on demand from persisted words,
without writing. Existing `0` and `1` codes are used until recomputed.

```python
from phraser import set_overlap_codes, update_audio_overlap

# Before saving: provide every segment from every speaker in the audio.
items = []
for phrase in phrases:
    items.extend(phrase.items)
set_overlap_codes(items)

# After saving: scan all stored segments, including unlinked segments.
update_audio_overlap(audio)
```

The AWD builder computes codes after staging all speakers. The WebMAUS bulk
importer recomputes affected audios after saving. Other write workflows must
call `update_audio_overlap(audio)` after adding, deleting, or retiming
annotations. Code updates do not happen automatically on individual saves.

Existing databases need a full recomputation of all three codes; updating
only `9` leaves results from the old phrase-based reference definition.
No database migration runs automatically.

Run the migration on a consistent database copy with annotations unchanged.
From Python or IPython with the repository importable, first create a dry-run
report. Close any existing Store for this database before calling:

```python
from scripts.migrate_overlap import migrate_overlap

db_path = '/path/to/database-copy'
report = migrate_overlap(db_path)
report['summary']
report['report_path']
```

Dry runs open LMDB read-only. The JSON report contains old-to-new code
counts per level, examples, and the number of overlapping phrases without
overlapping owned words. To apply all codes and verify after reopening:

```python
report = migrate_overlap(db_path, apply=True)
report['complete'], report['verified']
```

Apply mode commits one audio at a time, including unlinked segments, and
changes only overlap-code bytes. Other stored fields and indexes remain
intact. Default reports are saved beside the database as
`<database>.overlap-dry-run.json` and `<database>.overlap-apply.json`.
Set `report_path='/path/to/report.json'` to choose another location. Existing
reports are protected against accidental overwrites. To continue an
interrupted apply run:

```python
report = migrate_overlap(db_path, apply=True, resume=True)
```

Resume checks the database path, definition version, audio inventory, and
fingerprints of completed audios. A changed completed audio is rejected.
An audio committed just before interruption but not yet checkpointed is
safely recomputed; its original transition counts may be lost. `limit=N`
processes at most N new audios in a batch. `complete` means every audio was
processed; `verified` means the processed audios passed verification after
reopening. Reports must be outside the database directory. Progress prints
by default; use `show_progress=False` to suppress it. After migrating, open
a fresh Store to read the updated results.

### Query loaded objects

```python
from phraser import Word, load_cache

load_cache()

short_words = Word.objects.filter(end__lt=500)
for word in short_words:
    print(word.label, word.start, word.end)
```

### Get one object

```python
from phraser import Audio, load_cache

load_cache()

audio = Audio.objects.get(filename="example.wav")
print(audio)
```

### Access stored embeddings

Stored hidden-state embeddings of segments are read through
[`echoframe`](https://github.com/martijnbentum/echoframe), which links its
records to phraser keys; phraser itself does not depend on echoframe.

### Extract MFCC features

Segments expose a lazily computed, cached MFCC matrix:

```python
phone = store.phones.get(label='p')
features = phone.mfcc

features.shape   # (number_of_frames, 39)
```

The 39 columns contain 13 static MFCCs, 13 deltas, and 13 delta-deltas.
Extraction uses 25 ms windows, 40 mel bands, and a 10 ms computation grid.
`Segment.mfcc` returns frames on the wav2vec2-aligned 20 ms grid and caches
the result as the transient `segment._mfcc` attribute.

The module-level functions provide explicit control:

```python
from phraser.audio.mfcc import (
    mfcc,
    recording_mfcc,
    slice_recording_mfcc,
)

aligned = mfcc(phone)   # default 20 ms frame grid
full_rate = mfcc(phone, wav2vec2_frames=False)   # full 10 ms grid

recording = recording_mfcc(phone.audio)   # always the full 10 ms grid
phone_frames = slice_recording_mfcc(recording, phone)
```

For multiple segments, `mfcc_batch` groups work by recording, merges nearby
frame ranges, and can process recordings in parallel:

```python
from phraser.audio.batch import mfcc_batch

matrices = mfcc_batch(phones, workers=8)

len(matrices) == len(phones)
matrices[0] is phones[0].mfcc
```

Batch results preserve input order. By default, existing segment caches are
reused and newly computed 20 ms matrices are cached on the segments. The
function warns once that cached matrices remain in memory. Use
`cache_on_segment=False` for transient results. A batch requested with
`wav2vec2_frames=False` returns 10 ms matrices and does not update
`segment.mfcc`.

### Access phone linguistic features

A `Phone` looks up its label in phone_mapper (no audio, distinct from the
neural `embedding(...)` above). phone_mapper owns the phones and their
features; phraser keeps no feature table of its own. The phone_mapper
language is the audio's language (Dutch when empty); English uses the
variety in `Audio.dialect` (`eng-US`, `eng-GB`, `eng-AU`, `eng-NZ`,
`eng-SC`). Hungarian and Polish are not in phone_mapper yet: phraser keeps
their frozen type tables, and their phones have no `ipa_phone` or features.

```python
phone.type                    # 'vowel', 'consonant' or 'other'; None if unknown
phone.ipa_phone               # the phone_mapper Phone, None if unknown
phone.ipa_phone.scales        # height, backness, ... (per diphthong part)
phone.ipa_phone.as_dict()     # plain data (JSON)
phone.linguistic_features     # phone_mapper Features; ['voice'] -> '+'
```

For the binary distinctive features as a numeric vector (Hayes,
`+1 / -1 / 0`, where `0` = not applicable or left open):

```python
phone.linguistic_features_vector   # tuple of +1/-1/0 in feature order
phone.linguistic_features_names    # phone_mapper FEATURE_ORDER

dict(zip(phone.linguistic_features_names, phone.linguistic_features_vector))
# {'syllabic': -1, 'long': -1, 'consonantal': 1, ...}
```

`linguistic_features` and `linguistic_features_vector` return `None` for an
unknown or non-speech label (e.g. `''` or `'(..)'`).

Stress is **not** part of this matrix - it is suprasegmental and lives on the
syllable. `Phone.stress` reads it from the parent syllable, so every phone in
the syllable (including consonants) reports the same value:

```python
phone.stress   # 'unstressed' / 'primary' / 'secondary' / 'unknown'
```

The underlying helpers (`get_phone`, `get_feature_vector`,
`phone_mapper_id`) live in `phraser.phonology.phone_features`.

## Copy recording materials to another store

```python
from phraser import Store, copy_audio_materials

source = Store(path='/path/to/source')
goal = copy_audio_materials(audio_keys, '/path/to/experiment/phraser_store',
    source_store=source)
# Work with goal.audios, goal.words, etc.; the caller owns both stores.
goal.close()
source.close()
```

`copy_audio_materials` lives in `phraser.store_copy`. It copies the supplied
Audio records, all their phrases, words, syllables, and phones, and linked
speakers. Keys, identifiers, persisted metadata, and audio filenames are
preserved. Shared speakers and repeated Audio keys are copied once. Markers
are excluded, and links from speakers into unselected recordings are not
followed. The destination works independently of the source annotation
store; the audio files themselves stay at their original paths.

Copying reports key checking, destination creation, a recording-level
progress bar, and final object/speaker counts and elapsed time. Rows are
copied as stored bytes, one commit per recording, without a disk flush per
commit; speakers and the label index are written last, in key order, so the
pages come out full. The store is flushed once and reopened before it is
returned. On an error the destination directory is removed; after a machine
crash mid-copy, remove it by hand and rerun.

The destination directory must be new or empty. The function returns an open
Store with refreshed query roots and normal label indexes. Source records
and cached objects remain unchanged. Recording selection, such as corpus
component or language filtering, belongs to the caller.

## Copy and compact whole stores

```python
from phraser import compact, copy_store

goal = copy_store(source, '/path/to/new/store', compact=True)
goal.close()
result = compact(source)
print(result['before'], result['after'], result['elapsed_seconds'])
```

These operations also live in `phraser.store_copy`. Whole-store copying preserves
all records, markers, speaker links, and label indexes. It verifies keys and
values in every named database before returning an open destination Store.
The destination must not exist and must be outside the source directory.
With `compact=True` (the default) every database is rewritten in key order,
so each LMDB page is filled before the next; a store built by random inserts
shrinks to about half (see `docs/NOTE_bulk_store_build.md`). Set
`compact=False` for LMDB's native copy, which keeps the page layout.
The source remains open. The destination is private while copying; after
verification, its directory and data-file permission bits match the source.
A failed or keyboard-interrupted copy removes its new destination before
re-raising the error or interruption.

`compact(source)` prints a warning: prevent writes and close every other
handle to this store, including handles in other processes. This is a
caller-managed maintenance operation; it does not acquire an exclusive lock.
Transaction checks detect intervening writes, but cannot prevent a write
after the final check.

Compaction rewrites the store in key order (as `copy_store(...,
compact=True)`) into a temporary sibling directory, verifies all database keys
and values, and replaces only `data.mdb`, preserving other files in the store
directory and preserving the original file's permission bits. It reopens the
supplied Store and refreshes its query roots before deleting the original.
If replacement or reopening fails, it attempts to
restore and reopen the original, including after a keyboard interruption.
Recovery files are retained if restoration fails. A process crash during
replacement can require manual recovery from
the sibling backup directory. Temporary disk space for the copy is required.

The returned dictionary contains `before` and `after` dictionaries with
`file_bytes` and `allocated_bytes`, plus `elapsed_seconds` and `backup_path`.
Use `keep_backup=True` to retain the original in a sibling directory;
otherwise `backup_path` is `None` after success. Existing model objects and
query objects held by callers should be fetched again after compaction.

## Sampling

Sampling returns existing objects without replacement and does not save or
copy anything. Provide recordings through `audios`, or pass an open `store`
to use its full population. No store is opened implicitly.

```python
from phraser import sample_audios, sample_speakers, sample_word_tokens
from phraser.sampling import cgn

audios = cgn.select_audios(store=store, components='befg', variant='nl')
words = sample_word_tokens('huis', audios=audios, n_tokens=100,
    min_duration_ms=100, max_duration_ms=1500,
    include_only_within_range=True,
    gender='female', random_seed=0)
speakers = sample_speakers(store=store, n_speakers=10, gender='female',
    min_age=20, max_age=40)
recordings = sample_audios(store=store, n_audios=10, dataset='cgn',
    min_duration_ms=10000, random_seed=0)
```

`sample_phrase_tokens`, `sample_syllable_tokens`, and `sample_phone_tokens`
accept the same arguments as `sample_word_tokens`. `type_label` is an exact
label match; pass `None` to sample across labels. `n_tokens` is the total
for that call, not a quota per label. Word sampling defaults to inclusive
100–1500 ms bounds. Other segment levels default to no duration bounds.
Pass `None` to disable either bound.

All token samplers default to `include_only_within_range=True`, keeping only
tokens whose own `duration_outlier` flag is `within_range`. The flag is
assessed per label over the whole store; `unset`, `short` and `long` tokens
are excluded. The report shows unassessed (`Duration flag assessed`) and
outlier (`Duration flag within_range`) losses as separate stages. If no
candidate reaching that stage is assessed, sampling raises a `ValueError`
naming the likely cause: the store's flags were never populated. Set the
option to `False` to ignore the flag; absolute duration bounds still apply.
Sampling never assesses durations or changes flags. A parent's flag does not
exclude its children.

`min_phones` (words, syllables and phrases) keeps tokens with at least that
many linked phones. `exclude_timing_uncertain=True` drops tokens with a
recorded timing concern. Report stages follow label, speaker, gender, phone
count, duration, within_range flag, then timing order.

Speaker, duration, and flag restrictions apply before the final availability
check and random draw. Segment durations must be positive.
`speakers` accepts Speaker objects or byte keys
(one or a collection). Segment restrictions use each token's own speaker;
recording restrictions require one linked speaker matching all restrictions.

Speaker sampling returns unique speakers and supports `gender`, exact `age`,
inclusive `min_age`/`max_age`, `dataset`, and `speakers`. Without `audios`, it
uses all store speakers, including those without recordings. Age 0 means
unknown: range filters exclude it; `age=0` explicitly selects it. Recording
sampling supports inclusive duration bounds, `dataset`, `language`,
`dialect`, `speakers`, and `gender`.

All samplers raise `ValueError` if too few eligible objects remain. Set
`insufficient='drop'` to return an empty list instead. Empty input is valid;
requesting zero objects returns an empty list. A local random generator and
stable key ordering make seeded draws independent of input order without
changing global random state. Reuse selected keys to preserve a sample
across later annotation changes.

Pass `return_report=True` to any of the six samplers to receive
`(selected_objects, report)` instead of just the selected objects:

```python
from phraser import InsufficientSampleError

words, report = sample_word_tokens('huis', audios=audios, n_tokens=100,
    gender='female', return_report=True)
print(report)
for stage in report.stages:
    print(stage.condition, stage.before, stage.after, stage.removed)

try:
    words = sample_word_tokens('huis', audios=audios, n_tokens=10000)
except InsufficientSampleError as error:
    print(error.report)
```

Reports start with unique candidates in the supplied source material,
before label or other restrictions. They record sequential losses in a fixed
order, including zero-loss stages for active restrictions:

- Tokens: label, speaker selection, gender, positive duration, requested
  duration bounds, recorded duration outlier.
- Audios: dataset, language, dialect, duration, speaker selection, gender.
- Speakers: dataset, speaker selection, gender, exact age, age range.

Each candidate is counted only at its first failed condition. Losses therefore
depend on this order; they are not independent failure counts. Recording
gender filtering still requires the same linked speaker to satisfy any
speaker selection. Age losses are reported by `sample_speakers`; token
samplers restrict speakers through the supplied `speakers` collection.
Source restrictions already applied by callers, such as CGN component
selection, are outside the report.

`SelectionReport` exposes `starting_count`, `stages`, `requested_count`,
`eligible_count`, `selected_count`, `unselected_count`, and `shortfall`.
Each `SelectionStage` has `condition`, `before`, `after`, and `removed`.
Eligible but unselected objects are reported separately from filtering
losses. `InsufficientSampleError` is a `ValueError` carrying `.report`, even
without `return_report=True`. With `insufficient='drop'`, an optional report
records zero selected objects and the shortfall. Invalid arguments still
raise ordinary validation errors. Report classes are available from both
`phraser` and `phraser.sampling`.

### Lexicons

Build a reusable label-to-entry inventory when selecting many types from the
same material. `build_phone_lexicon`, `build_syllable_lexicon`,
`build_word_lexicon`, and `build_phrase_lexicon` return the same `Lexicon`
class. They are available from `phraser` and `phraser.sampling`, together
with `Lexicon` and `Entry`.

```python
from phraser import build_word_lexicon

lexicon = build_word_lexicon(store=store, min_duration_ms=100,
    max_duration_ms=1500, gender='female', exclude_duration_outliers=True,
    exclude_timing_uncertain=True, exclude_overlap=True)
lexicon.segment_class       # phraser.Word
lexicon.labels              # sorted exact labels
lexicon.counts              # label: total eligible token count
print(lexicon.report)       # eligibility losses before retaining keys
sampled = lexicon.sample(n_tokens=100, random_seed=42)
keys = sampled.token_keys   # label order, then key order
words = sampled.load_tokens(store)
print(sampled.sampling_report)

entry = lexicon['huis']
entry.total_count           # all eligible occurrences of huis
entry.retained_count        # len(entry.keys)
keys = entry.sample(n_tokens=100, random_seed=42)
words = store.load_many(keys)
```

Each builder accepts `audios`, `store`, `min_duration_ms`, `max_duration_ms`,
`exclude_duration_outliers`, `speakers`, `gender`, `min_phones` (not for
phones), `exclude_timing_uncertain`, `exclude_overlap`, and `verbose`.
The three exclusion flags default to `True`. Duration-outlier exclusion
requires assessed `within_range` flags; absolute duration bounds apply
independently. Overlap means intersecting another speaker's non-silence
word in the same recording, using Phraser's overlap status. Touching
boundaries do not overlap. Unassessed overlap is computed without saving,
using one lazily built reference-word index per recording. Labels are literal
segment labels at every level; phrase text is not normalized. Only labels
with eligible tokens appear in the mapping. Iteration yields sorted labels;
`len(lexicon)` counts types. The read-only `labels` and `counts` properties
return fresh lists/dictionaries derived from the entries.

`build_word_lexicon` and `build_syllable_lexicon` take
`require_complete_phones=True` to keep only tokens whose phones tile the
span (first phone at the start, last at the end, no gaps), reported as
`Phones cover the span`. `build_word_lexicon` also takes `exclude`, a
mapping of stage name to `condition(word, previous, next)`; True excludes
the word. Each condition is a report stage after the built-in ones, in
mapping order. `previous` and `next` are the adjacent words of the same
speaker in the recording, across phrases and before any filtering, or
None at the edges. Conditions are not stored in a saved Lexicon.
`phraser.sampling.cgn.word_exclusions()` gives the CGN AWD conditions:

```python
from phraser.sampling import cgn

lexicon = build_word_lexicon(store=store, require_complete_phones=True,
    exclude=cgn.word_exclusions())
```

They exclude unusable labels (`!` prefix, star codes, several words, `_`,
`xxx`/`ggg`, a leading or trailing dash), non-lexical labels (filled pauses,
backchannels, markers) and words touching an unreliable word (`!`,
`xxx`/`ggg`, `*x`, `*a`) with no gap on either side.

`max_retained_tokens_per_type=None` retains all eligible keys by default.
An integer cap retains a uniform random reservoir of at most that many keys
per label; `0` builds counts-only entries. `Entry.total_count` and
`lexicon.counts` always count all eligible tokens, regardless of the cap.
Keys are unique and sorted within each entry. Capped builds use a local
`random_seed` (default 0), and traverse recordings and their tokens in key
order, making retention independent of supplied recording order. Duplicate
recordings count once.

`min_tokens_per_type=n` is an inclusion condition: it drops labels with
fewer than `n` eligible tokens, recorded as a final `At least n tokens per
type` report stage. `max_retained_tokens_per_type` only caps the keys kept
per label. The minimum uses the full eligible count, so the two combine:
`min_tokens_per_type=100, max_retained_tokens_per_type=100` keeps exactly
100 random keys for every label with at least 100 eligible tokens.

Lexicon report stages also count types: `types_before`, `types_after` and
`types_removed`. With `min_tokens_per_type` set, `types_below_minimum`
counts labels that met the minimum before a stage and fall below it after,
showing which filter costs labels. The printed table aligns surviving
tokens/types, losses, and newly below-quota types in separate columns. Sampler reports leave these as
`None`.

`Lexicon.sample(n_tokens=None, random_seed=0, insufficient='drop')` returns
an independent copy retaining every type and retained key by default.
An explicit quota such as `sample(n_tokens=100)` returns another lexicon
with exactly that many retained keys per surviving type.
Types with too few retained keys are dropped; use `insufficient='raise'`
to raise `InsufficientSampleError` instead. The draw uses retained keys,
even if the full eligible count is larger. Keys are sampled without
replacement using a local RNG, then sorted by label and key. The source
lexicon is unchanged. Eligible counts and a copy of the original eligibility
report are preserved; `sampling_report` records retained-pool type losses
and selected token counts. `token_keys` returns a fresh flattened key list;
`n_tokens` and `retained_counts` describe retained keys, and
`load_tokens(store)` loads them in that order.

Builders print recording-loading time and scan progress at recording
boundaries, roughly every five seconds. Use `verbose=False` to suppress it.

`Entry.sample()` returns a fresh list of all retained keys by default.
An explicit `n_tokens` draws without replacement from retained keys only,
without store access or changing the entry. It accepts `random_seed`,
and `insufficient='raise'` or `'drop'`. Requesting more keys than retained
raises `InsufficientSampleError` even when `total_count` is higher; its
report describes the retained pool. Entries remain usable after closing
the source store, but loading their keys requires the appropriate open
store. Selected keys and counts describe the material at build time;
later annotation or flag changes are not reflected automatically.

`lexicon.report` aggregates eligibility losses across recordings, before
the retention cap. Its `requested_count`, `selected_count`,
`unselected_count`, and `shortfall` are `None`, since building an inventory
does not perform a final token draw. Retention limits are not reported as
eligibility failures.

Builders process one recording at a time and do not collect all segment
objects into a single list. A cap limits retained keys, not the source
Store's normal object cache. Building never saves records or changes flags;
source objects may be cached during loading. Lexicons are returned in memory;
no persistence is performed implicitly.

Save the full inventory for later inspection and sampling:

```python
from phraser import Lexicon

lexicon.save('word_lexicon.pkl')
lexicon = Lexicon.load('word_lexicon.pkl')
```

The pickle preserves the segment class, eligible counts, retained keys,
eligibility report, and sampling report. Saving creates missing parent
directories and atomically replaces an existing file; a failed save leaves
the previous file intact. Loading does not open a Store or reapply filters.
Load only trusted pickle files. Actual token objects remain in their source
Store and can be loaded separately with `lexicon.load_tokens(store)`.

CGN selection checks the `comp-X/nl/filename` or `comp-X/vl/filename` path
layout and rejects unrecognized paths. Variant `nl`/`vl` is distinct from
Audio language metadata (`nld`). Component selection returns all matching
recordings; compose it with sampling or `copy_audio_materials` as needed.

## Repair records

`phraser.repair` supports reviewed byte changes and segment edits, with
small numbered JSON receipts and immutable compressed row evidence saved
alongside an audit. Proposals retain exact original/proposed bytes; readable
examples are decoded on request. Related row/index changes are applied
atomically; stale original bytes cause refusal.

Use `plan_delete` for combined tree deletions and `plan_update` for routine
field edits. Application verifies bytes; run relevant domain checks when
selected, skipping empty audits for byte-only edits. Report counts/status
from the returned application result without reloading its payload.
Immediate undo is available only before
later writes; interrupted operations have a read-only state check, not an
automatic retry. The caller chooses bounded atomic groups for large jobs
and uses the same repair helpers for each group.

## Repository layout

```text
phraser/
├── phraser/
│   └── corpora/cgn/
├── scripts/
├── tests/
├── pyproject.toml
└── README.md
```

## Notes

- Importing `phraser` currently initializes the model cache through the package
  model layer.
- CGN import code lives in `phraser.corpora.cgn`. Repo-only maintenance
  scripts, not installed with the package, live in [`scripts/`](./scripts).
- A minimal packaging smoke test lives in [`tests/tester.py`](./tests/tester.py).
