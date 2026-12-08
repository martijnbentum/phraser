# Word exclusion conditions for lexicon building

> **Status: implemented in phraser and fiemrok; rerun verification (follow-up step 5) open.** Covers phraser sampling and its first
> user, fiemrok `lexicon_validation`.

## Problem

`build_word_lexicon` applies a fixed list of filters (label, speaker,
gender, phone count, duration, duration flag, timing, overlap). There is no
way to pass a condition of the caller's own. The CGN AWD store (release
2026-12-07) keeps corpus conventions in word labels, and a word sample has
to exclude some of them and words next to some of them:

| label | meaning (CGN) |
|---|---|
| `!…` | unreliable segmentation; always the only word in its phrase, sometimes a multi-word stretch (`!ja ggg`) |
| `x*a`, `x*x`, `x*v`, … | star codes: interrupted, uncertain hearing, foreign, dialect, … |
| `xxx`, `ggg` | unintelligible speech, other sounds |
| `_` | segment of a plosive shared by two words |
| `mond-` | unfinished word |
| `uh`, `mm-hu`, … | filled pauses and backchannels (non-lexical) |

fiemrok also drops word tokens whose phones do not tile the word span, in
its own pass after the lexicon (`word_lexicon.keep_complete_words`), so the
loss is reported outside phraser's stage report.

## Decisions

Word sample (fiemrok lexicon validation):

- Exclude a word whose label is unusable: `!` prefix, any star code, a
  space, `_`, `xxx` or `ggg` in any case, or a leading or trailing dash.
- Exclude non-lexical words (`dutch_text_clean.clean.is_non_lexical`).
- Exclude labels with capitals (fiemrok choice, not a CGN rule). Labels
  are not lowercased; types stay grouped on the exact stored label.
- Exclude a word that touches an unreliable word on either side.
  Unreliable: `!` prefix, `xxx`/`ggg`, star codes `*x` and `*a`. Touches:
  the neighbour ends exactly where the word starts (or starts where it
  ends). Neighbours are the adjacent words in the same speaker's stream in
  the recording, across phrase boundaries, as fiemrok's context features
  use them. Neighbours are taken from all words, not only eligible ones.
- Keep excluding words whose phones do not tile the word span (shared
  phone FON `=` or inserted linking phone FON `-` crossing the boundary,
  unlabelled segments).
- Exclude words flagged `missing_shared_phone`. The importer sets it on
  the word after a shared phone (FON `=`, or a shared plosive `_` folded
  into the word before it) and on both neighbours of a kept `_` Word.
  Many of these words pass the tiling check (their span starts after the
  shared phone) while missing a phone.

Cross-boundary control (fiemrok):

- A word with an unusable or non-lexical label blocks the boundaries on
  both its sides, like a word without phones. A single word between two
  blocked words then takes part in no item.
- Labels with capitals (names) do not block: names may be constituents
  of cross-boundary items, although the word sample excludes them.
- Pauses inside an item are kept (they are boundary cues and part of the
  word effect as defined in fiemrok `docs/word_effect.md`) and recorded
  per item as a feature.

Counted effect on store release 2026-12-07 (CGN components a, b, e-l,
n, o (no c, d, m), nl, the default validation population; current
eligibility rules; 3,036,549 eligible tokens): label rules remove 183,443
tokens, the neighbour rule 45,212, leaving 2,807,894 tokens and 4,693
types with at least 31 tokens. Excluding `missing_shared_phone` removes
another 88,050 tokens: 2,719,844 tokens, 4,589 types with at least 31
(142,259 tokens in a 31-per-type sample). These losses were counted with
the neighbour rule before the missing-phone rule; the planned report runs
them in the other order, so per-stage losses differ while the final
total is the same.

The rerun needs a store release that went through the full build:
import, repairs, store-wide duration assessment (`within_range` flags;
word selection raises without them and cross-boundary selection rejects
every candidate), audit, compaction, install. The release manifest
records the duration assessment as verified.

The next AWD release folds shared plosives (`_`) into the word before
them (phraser 59d9ebc; 183,871 of 192,565 `_` intervals). Then most `_`
Words disappear, their owners end at the plosive's end with
`shared_phone`, and owner|next-word boundaries become ordinary
cross-boundary candidates instead of being blocked by a `_` Word. The
counts above are recounted on the release used for the rerun.

## Phraser

### 1. Complete-phones stage

`TokenFilters` gains `require_complete_phones` (bool, default False). When
set, a stage `Phones cover the span` keeps tokens whose phones, in start
order, start at the token start, end at the token end and touch each
other. It runs after the phone-count stage. `build_word_lexicon` and
`build_syllable_lexicon` expose it. This replaces fiemrok's
`keep_complete_words` and `incomplete_word_keys`.

### 2. `exclude` on `build_word_lexicon`

```python
lexicon = phraser.build_word_lexicon(store=store, exclude={
    'Unusable label': cgn.unusable_word,
    'Non-lexical label': cgn.non_lexical_word,
    'Touches an unreliable word': cgn.touches_unreliable_word})
```

- `exclude`: mapping of stage name to `condition(word, previous, next)`
  returning True to exclude. `previous` and `next` are the adjacent words
  in the speaker's word stream of the recording, across phrases, or None
  at the stream edges.
- Stored in `TokenFilters` as a tuple of (name, condition) pairs, applied
  after the overlap stage in mapping order. Each pair adds one report
  stage through `filter_candidates`, so per-label counts, losses and
  "fell below quota" counts work as for built-in stages.
- Stage names come from the same `TokenFilters.apply` path in the empty
  template run (`_stage_conditions`) and in each recording, because the
  report merges stages by position.
- Per recording, `_recording_tokens` builds the neighbour lookup once from
  all words of the recording (`audio.words`), grouped by speaker and
  sorted by (start, end); previous and next are the adjacent items of that
  list, with no breaks (not `neighbours._speaker_sequence`, which breaks
  where another speaker's word crosses a phrase join). This matches
  fiemrok's context stream (`token_features._speaker_stream`). The lookup
  is passed to `apply` the way `overlap_test` is. Neighbours are
  unfiltered words.
- Conditions are not stored in the Lexicon; the report keeps stage names
  only, so `save`/`load` and `sample()` are unchanged.
- Only `build_word_lexicon` gets the argument.

### 3. CGN conditions in `phraser/sampling/cgn.py`

Label tests (plain functions on a label string) and conditions in the
`exclude` signature:

- `is_unusable_label(label)`: `!` prefix, `*`, space, `_`, `xxx`/`ggg`
  (case-insensitive, after removing `!`), leading or trailing `-`.
- `is_non_lexical_label(label)`: `dutch_text_clean.clean.is_non_lexical`
  on the lowercased label (dutch-text-clean is already a dependency).
- `is_unreliable_label(label)`: `!` prefix, `xxx`/`ggg`, `*x`, `*a`.
- `unusable_word`, `non_lexical_word`: label tests on the word.
- `touches_unreliable_word(word, previous, next)`: previous unreliable
  and `previous.end == word.start`, or next unreliable and
  `next.start == word.end`.
- `word_exclusions()`: the three conditions as an ordered dict with their
  stage names.

### Tests

- complete-phones stage: gap, phone past the word end, phone starting
  after the word start, word without phones.
- `exclude`: stage names and order in the report; loss counts; neighbours
  across a phrase edge; neighbours are unfiltered words; no neighbour at
  stream edges; another speaker's words are not neighbours.
- CGN label tests on the examples in the table above, including `Xxx`,
  `!ggg`, `d*a`, `tomorrow*v`, `mond-`, `D66` (usable), `'t` (usable).
- Saved lexicon round trip with custom stages.

fiemrok tests to update: the cross-boundary fixture builds word labels by
joining phones with spaces (`tests/test_cross_boundary_lexicon.py:21`),
which the new rule blocks; give fixture words plain labels. The frequency
fixture needs `phrase.words` for the split at words without phones
(`tests/test_frequencies.py:31`). Word-lexicon tests move from
`complete_phones` and the stage name `Phones cover the word span` to the
phraser stage (`tests/test_word_lexicon.py:105`). The duration-report test
builds a 99 ms word from two 49 ms phones (`tests/test_word_lexicon.py:44`),
which the coverage stage would remove before the duration stage; it gets
fully tiled phones (98 ms). New tests: blocking by
label; `?` context labels; `boundary_gap_ms`.

## fiemrok

1. `word_lexicon.select_words`: pass `require_complete_phones=True` and
   `exclude=` in this order: `Unusable label`, `Non-lexical label`,
   `Label has capitals`, `Missing shared phone`, `Touches an unreliable
   word`, so every label rule
   counts before the neighbour rule. Remove `keep_complete_words` and
   `incomplete_word_keys`.
2. `cross_boundary_lexicon.make_cross_word_boundary_phone_sequences`:
   treat a word as blocking when it has no phones or
   `cgn.is_unusable_label` or `cgn.is_non_lexical_label` holds. Phone
   indices (`start_index`) stay offsets into the full phrase phone list.
3. Pause feature: token feature `boundary_gap_ms`, the time between the
   last left-word phone and the first right-word phone inside a
   cross-boundary item (0 when they touch); 0 for words. It is time
   without a retained phone annotation: mostly silence, but the importer
   also skips blank intervals and unknown phone symbols, so it can hold
   unannotated sound. A test checks that a positive gap survives marker
   save and load and reaches the feature table. Not a term in the
   main word-effect model; available for the planned boundary sensitivity
   model.
4. Context labels: `token_features` joins context labels with spaces and
   `pair_features` splits them again, so a multi-word label (`!ja ggg`)
   shifts the words and a marker (`xxx`) counts as a shared word. Each
   context label with `cgn.is_unusable_label` or
   `cgn.is_non_lexical_label` is written as `?`; the `*` padding at
   recording edges stays `*`. `pair_features._word_at`
   treats `?` as missing (like the `*` padding: NaN in
   `shared_previous_word`/`shared_next_word`), and
   `shared_context_word` ignores it.
5. Frequencies:
   - `count_cross_boundary_sequences` reuses the candidate generator, so
     step 2 changes what it counts. It gets a `block_unusable` switch;
     with False it drops only the new label blocking and keeps the rule
     that a word without phones blocks both its boundaries. Frequency
     counts use False (all running speech).
   - `count_strings` slides over the phrase phone list and joins phones
     on both sides of a word without phones. It splits the phone list at
     such words.
6. Docs: selection section of `docs/lexicon_validation_pipeline.md`;
   names and star words excluded and the pause feature in
   `docs/word_effect.md`.
7. Environments: the fiemrok envs used for the rebuild (local and
   fancypants) need the phraser release with this change and a
   dutch-text-clean with `clean_dutch_cgn_word`, `is_non_lexical` and
   `is_partial` (local env: phraser 0.4.3 and an older dutch-text-clean;
   fancypants env: phraser 0.4.6). Upgrading needs the owner's approval.
   Check: import both in each env and call the three functions.
8. Rerun in a new workspace; the 2026-12-04 workspace is renamed to
   `lexicon_validation_awd_20261204`. It is not kept loadable by the new
   code (no compatibility layer): its echoframe stores register the old
   materials path and its feature tables lack `boundary_gap_ms`. Its
   results are read from the saved JSON summaries and figures. Opening its
   stores with the fiemrok commit in place for that run (bf32e1b, the
   last before the 2026-12-07 store) needs the
   workspace back at its original path, since echoframe refuses a changed
   path for source `cgn`.
   The rerun builds a fresh word inventory: `prepare_samples` is called
   without `word_inventory=`, because a saved inventory skips
   `select_words` and with it the new exclusions.

## Open decisions

None. Decided: cross-boundary sequence counts cover all running speech;
names may be cross-boundary constituents.

## Verification

- Unit tests above pass in phraser and fiemrok.
- `select_words` on a material store of the default population, built
  without a token quota, ends its last exclusion stage at 2,719,844
  tokens on release 2026-12-07 (4,589 types with at least 31 tokens), or
  at the recounted numbers for the release used. Its report shows each
  stage. (With the quota, as `prepare_samples` calls it, the final
  eligible total also includes the quota loss.)
- A full `prepare_samples(n_tokens=31, random_seed=0)` run on that store
  completes and saves markers: the cross-boundary sample reaches at least
  90% of the word types with 31 non-overlapping occurrences each, with the
  blocking rule in place.
- No selected word has `missing_shared_phone` set.
- No selected word label has `!`, `*`, a space, `_`, a capital, a dash at
  either edge, or is non-lexical.

## Follow-up from the implementation review

The implementation (uncommitted in phraser and fiemrok) has no critical
findings. Remaining work, in order:

1. Coverage-stage test: add a word without phones to
   `tests/test_lexicon_exclusions.py::test_complete_phones_stage`
   (phraser); it must be removed by `Phones cover the span`.
2. Gap test through real markers: in fiemrok
   `tests/test_cross_boundary_markers.py`, build two words with a 40 ms
   silence between their phones in a real phraser store, make and save a
   marker across that boundary (`make_markers(save=True)`), reload it by
   key, run `token_features.build_token_features` on it and assert
   `boundary_gap_ms == 40`.
3. Dependencies:
   - dutch-text-clean's `clean_dutch_cgn_word`, `is_non_lexical` and
     `is_partial` are pushed but its version is still 0.1.0, the same as
     older installs. Bump and push its version (owner's approval) before
     installing.
   - phraser: commit (the pre-commit hook bumps the version) and push
     (owner's approval).
   - fiemrok `requirements.txt` comment and
     `docs/lexicon_validation_pipeline.md` line 6: name the phraser and
     dutch-text-clean versions from those commits.
   - Upgrade both git packages in the local and fancypants fiemrok envs
     (owner's approval), from `repo/`:
     `uv pip install --python ../fiemrok_env/bin/python -r requirements.txt
     --reinstall-package phraser --reinstall-package dutch-text-clean`.
     The envs have no pip module; uv installs into them directly.
   - Check in each env: `clean_dutch_cgn_word('da\'s.', keep_case=True,
     keep_codes=True)`, `phraser.sampling.cgn.is_unusable_label('ja')`,
     `is_non_lexical_label('uh')`, `build_word_lexicon` accepts `exclude`;
     then the fiemrok test suite without PYTHONPATH overrides. Record the
     installed phraser and dutch-text-clean git revisions per env (they
     stay unpinned in requirements; the record shows both envs match).
4. fiemrok: commit after phraser (no version hook in this checkout), with
   `docs/word_effect.md` committed as the owner decides (it holds earlier
   uncommitted edits besides the three new Decisions bullets). Push it
   (owner's approval), pull it into the fancypants checkout
   (`/vol/mlusers/mbentum/fiemrok/repo`) and check that the checkout is at
   that commit.
5. Finish the verification that was stopped, on fancypants from the
   upgraded env, in a fresh workspace `W` under `/scratch/mbentum/`:
   - build the default-population material store from the 2026-12-07
     AWD store (`pipeline.build_local_phraser_store(source_store=...,
     workspace=W)`), then `pipeline.prepare_samples(n_tokens=31,
     random_seed=0, workspace=W)`;
   - record the word report: exclusion stages end at 2,719,844 tokens
     before the quota, 4,589 types reach 31 tokens;
   - the run completes and saves markers with at least 4,131
     cross-boundary types (90% of 4,589), 31 non-overlapping occurrences
     each;
   - reload the saved word keys: no excluded label, no
     `missing_shared_phone`, 31 tokens per type;
   - reload the saved marker keys: grouped by label, 31 markers per type
     and at least 4,131 types; no two markers share a source phone key;
   - phraser and fiemrok test results recorded with the versions.
   On a different store release the counts are recounted and the floor is
   90% of the actual word-type count.

Test fixture note for step 2: the marker test's audio needs a CGN-style
path (`/cgn/comp-b/nl/sample.wav`) because token features read the
component from it; use the fixture's temporary key file and close and
reopen the store before the reload, as the existing round-trip test does.
