# Plan: phone_mapper 0.2 and syllabifier in phraser

Move phraser from phone_mapper's 0.1 tables and dutch_syllabifier to the
phone_mapper 0.2 language interface and the multilingual `syllabifier`.
Both are public on GitHub; phraser keeps its unpinned git dependencies.

## Current use

| where | uses | becomes |
| --- | --- | --- |
| `phonology/syllabify.py:50,233,240` | `dutch_syllabifier.resyllabify_phones(phones)` | `syllabifier.resyllabify_phones(phones, 'nl', method)` |
| `corpora/cgn/build_cgn_awd_textgrid_db.py:12,14,362` | `resyllabify_phones`, `phone_mapper.cgn.cgn_to_ipa` | syllabifier; `language('nld').cgn_sampa.to_ipa` |
| `corpora/common_voice/dutch_syllables.py:23,24,70,78` | `resyllabify_phones`, `syllabify_phraser.analyse_syllable` | same functions in syllabifier, with `'nl'` |
| `corpora/common_voice/load_common_voice_to_db.py:25` | `phone_mapper.maus.maus_sampa_to_ipa[iso]` | `language(variety).webmaus_sampa`, variety per clip (`maus_varieties.py`); 0.1 table for hun, pol |
| `phonology/ipa_labels.py`, `tests/test_ipa_labels.py` | checks that phone_mapper.maus output is in phraser notation | same check on 0.2 output |
| `tests/test_phone_features.py` | `phone_mapper.cgn.cgn_to_ipa` | 0.2 interface |
| `pyproject.toml`, `requirements.txt` | `dutch-syllabifier`, `phone-mapper` | `syllabifier`, `phone-mapper` |

With phone_mapper 0.2 on the path and nothing else changed, all phraser
tests pass: the 0.1 tables still exist.

## What changes in the labels

Dutch CGN, old 0.1 table -> 0.2 `cgn_sampa` (one-to-one both ways):

| CGN | old | new |
| --- | --- | --- |
| `g` | g (U+0067) | ɡ (U+0261) |
| `h` | h | ɦ |
| `i u y` | iː uː yː | i u y |
| `O:` | ɒː | ɔː |
| `Y` | ʉ | ʏ |
| `E~ A~ O~` | æ̃ ɑ̃ː ɒ̃ː | ɛ̃ ɑ̃ ɔ̃ |

The 0.1 compatibility tables already give the first five rows' new values
except `h` and the nasal vowels; 0.2 gives all of them.

Dutch WebMAUS (Common Voice), 0.2 `webmaus_sampa` vs the 0.1 table:
`w` -> ʋ, `EI` -> ɛi, `ui` -> œy, `h` -> ɦ, `9:` -> øː, and the MAUS
diphthongs `a:i e:u o:i iu yu` become two-phone sequences (`aː j`, `eː ʋ`,
`oː j`, `i ʋ`, `y ʋ`). German `pf` -> p͡f.

## Gaps to close first

- syllabifier `nl` does not accept `ɦ`, the 0.2 Dutch h. Add it to the
  Dutch profile (consonant, onset like `h`). Every other 0.2 Dutch label
  is accepted.
- phraser's Dutch feature table (`phonology/data/ipa_features.json`) holds
  old and new labels (ɒː and ɔː, ʉ and ʏ, g and ɡ) but not `ɦ`, `ɑ̃`, `ɔ̃`,
  `ɛ̃` or the 0.2 Dutch MAUS labels `ãː õː ɔ̃ː ɛ̃ː əʊ`. The other languages'
  tables also miss labels that 0.2 WebMAUS produces (German 17, English 26,
  Italian, Spanish, French `ð θ`). The Dutch table was to stay unchanged;
  adding `ɦ` changes it.
- syllabifier's non-Dutch profiles miss many 0.2 labels (German short
  tense `i e o u y`, `ʁ`, tie-bar affricates; English `ɚ ɝ ɾ ʔ`; Italian
  and Spanish loans). phraser syllabifies Dutch only, so this does not
  block the Dutch upgrade.

## Decisions

1. **phone_mapper interface.** 0.2 `language(iso)` (all alignments,
   including `ɦ` and the nasal vowels) or the 0.1 tables (fewer changes,
   but deprecated and already partly changed). Proposal: 0.2.
2. **MAUS labels mapped to two phones.** Only Dutch has such mappings
   (`a:i e:u o:i iu yu` -> long vowel + glide), and the Dutch G2P never
   writes them: none occur in Common Voice Dutch or in WebMAUS output for
   CGN. Proposal: the Common Voice loader raises on a sequence mapping
   (the clip is reported as failed, as for other errors); no time
   splitting. Revisit if Italian glide + vowel labels (`ja jo wa`, open
   in phone_mapper) become sequences.
3. **Existing CGN stores.** Relabel in place with the table above (main
   keys do not contain the label, so segment identities and echoframe
   links stay), or rebuild from the AWD source. Proposal: relabel in
   place, as a new release of `cgn_awd_lmdb` with a new manifest.
4. **Dutch syllabification method in phraser.** syllabifier offers
   `classifier` (default; CELEX convention, 0.944 on CELEX), `rules`
   (Booij 1995 rule, 0.834), `maximal_onset` (dutch_syllabifier's output
   plus `pj tj kj ʋr` onsets, 0.795). And whether stored CGN syllables are
   re-syllabified: that changes syllable boundaries, so syllable keys and
   any echoframe syllable embeddings. Proposal: phraser passes the method
   explicitly; stored syllables stay as they are until measured (step 5).
5. **Home of the feature tables** (phraser or phone_mapper): open; the
   upgrade only adds the missing labels to phraser's tables.

## Steps

### 0. Prerequisites (outside phraser)

- syllabifier: `ɦ` in the Dutch profile; tests; push.
- dutch_syllabifier: one local commit (0.1.32, `ɲ`) is not pushed; push
  it or leave it for archiving once all callers have moved.

### 1. Dependencies

- `pyproject.toml` and `requirements.txt`: `dutch-syllabifier` ->
  `syllabifier @ git+https://github.com/martijnbentum/syllabifier.git`.

### 2. Code (phraser core; agree each change first)

- `phonology/syllabify.py`: `_syllabifier(language)` maps phraser's
  language (`'dutch'`, `'nld'`, `''`) to `'nl'`; `_group_phones` passes
  language and method; module docstring updated.
- CGN AWD builder: `cgn_to_ipa` -> `language('nld').cgn_sampa.to_ipa`;
  syllabifier with `'nl'`.
- Common Voice: `relabel_textgrid` uses `language(variety).webmaus_sampa`,
  where variety is the clip's WebMAUS model: the language, or for English
  the variety from the clip's own accent (`maus_varieties.py`, the table
  in phone_mapper `docs/languages/eng.md`). hun and pol keep the 0.1
  table until phone_mapper 0.2 covers them. A sequence mapping raises
  (decision 2); `dutch_syllables.py` uses syllabifier with `'nl'`.
- Common Voice English: the 2,413 US-model clips with accents
  philippines, malaysia, bermuda, singapore, southatlandtic were not in
  the stress fix and still have unsplit `V` and `` 3` ``.
- Feature tables: add the missing labels through
  `scripts/build_ipa_features.py` and `scripts/ipa_declarations/`.
- README: lines 228-229 (CGN import), 499-500 (feature tables).
- Tests: `test_phone_features`, `test_ipa_labels`, `test_common_voice_load`,
  `test_build_cgn_awd_textgrid_db`; full suite green.

### 3. Stores

- Relabel script (like `scripts/fix_syllable_labels.py`): phone labels by
  the table above; syllable labels rebuilt from their phones; label-index
  entries replaced. Dry run first: counts per old label, and any label not
  in the table.
- `cgn_awd_lmdb`: relabel, verify (audit, label counts), new manifest.
- `cgn_celex_syllabified_lmdb`: check how it was derived; relabel the same
  way or rebuild from the relabelled AWD store.
- Common Voice (fancypants, `/scratch`): only the throwaway Dutch test
  store exists; load Dutch after this upgrade.

### 4. Downstream

Add to `PLAN_downstream_upgrade.md`, second wave:

- dutch_syllabifier callers: fiemrok (1 file), sonority_rsa (1), overview
  (6).
- Hard-coded old Dutch labels (`ɒː ʉ iː uː yː`): fiemrok (1 file),
  diphone (12).

### 5. Measure before re-syllabifying

On the relabelled CGN AWD store: per method, the share of words whose
syllables would change, with examples. Decide on decision 4 from that.

### 6. Verify

- phraser tests green with phone_mapper 0.2 and syllabifier installed
  from GitHub (not editable).
- Relabel: label counts before/after match the table; audit unchanged
  apart from labels; one echoframe lookup by key still resolves.
