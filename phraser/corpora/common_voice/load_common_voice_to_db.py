'''Load a prepared Common Voice language into its own phraser store.

load_common_voice(iso) saves the speakers, then the clips in chunks: per
chunk the new Audio rows, their speaker-audio links and the segment trees
built from the TextGrids. A rerun skips clips whose audio already has a
phrase, so an interrupted load can be resumed; an audio saved without its
phrase (crash between the two writes) is reused.

TextGrid labels are MAUS SAMPA. relabel_textgrid maps the MAU, MAS and
KAN-MAU tiers to IPA before the segments are built, because the builder
assigns onset/nucleus/coda from the labels it reads. The table is the
phone_mapper webmaus_sampa alphabet of the clip's WebMAUS model
(clip['maus_variety'], one per English variety); languages phone_mapper
0.2 does not cover yet (hun, pol) use its 0.1 MAUS tables.
Words MAUS marks as non-words (<...>, e.g. a hashtag, aligned to a pause)
are blanked in ORT-MAU and KAN-MAU, so the builder skips them.
For Dutch, dutch_syllables then replaces invalid MAUS syllables with
syllabifier's grouping; the load report counts the outcomes.

estimate_store_size(iso) loads a small selection into a temporary store and
extrapolates bytes per clip (raw and compacted) and time per clip to the
whole language; the numbers are provisional until a production-sized pilot.

Build order (docs/NOTE_bulk_store_build.md): load -> rerun failures ->
repairs -> duration assessment -> audit -> compact(store) -> install.
'''
import shutil
import tempfile
import time
from collections import Counter
from functools import cache
from pathlib import Path

from phone_mapper import language
from phone_mapper.maus import maus_sampa_to_ipa

from phraser import locations
from phraser import models
from phraser import Store, copy_store
from phraser.storage import key_helper
from phraser.textgrids import textgrid_to_segments

from . import dutch_syllables
from . import prepare_common_voice_import as prepare_module

DATASET = prepare_module.DATASET
# Three LMDB commits per chunk (audios, speaker-audio links, segments with
# their label index); a commit rewrites pages across the whole index, so
# larger chunks load a big store much faster (2.7x for 10000 vs 2000 on a
# 60k-clip store).
DEFAULT_CHUNK_SIZE = 10000
# MAS pause label: the builder skips syllables with this mark, so it stays.
MAS_PAUSE = '<p:>'


# Languages without a phone_mapper 0.2 WebMAUS alphabet yet.
MAUS_01_LANGUAGES = ('hun', 'pol')


@cache
def maus_mapping(variety):
    '''Return {MAUS SAMPA label: IPA} for a WebMAUS model (a phone_mapper
    language such as 'nld' or 'eng-GB'). Labels phone_mapper maps to a
    sequence of phones map to None: the loader does not split them.'''
    if variety in MAUS_01_LANGUAGES: return dict(maus_sampa_to_ipa[variety])
    alphabet = language(variety).webmaus_sampa
    return {label: None if alphabet.mappings[label].kind == 'sequence'
        else alphabet.to_ipa(label) for label in alphabet.labels()}


def relabel_textgrid(tg, variety):
    '''Map the MAU, MAS and KAN-MAU labels of a loaded TextGrid from MAUS
    SAMPA to IPA in place, with the table of the clip's WebMAUS model
    (maus_mapping). MAS and KAN-MAU hold space-separated symbols;
    empty labels and the MAS pause stay. Non-word marks (<...>) in ORT-MAU
    and KAN-MAU become empty. An unmapped symbol, or one that maps to a
    sequence of phones, raises ValueError.'''
    mapping = maus_mapping(variety)
    tiers = dict(zip(tg.getNames(), tg.tiers))
    for name in ('ORT-MAU', 'KAN-MAU'):
        for interval in tiers[name]:
            if _is_non_word(interval.mark): interval.mark = ''
    for interval in tiers['MAU']:
        interval.mark = _map_symbol(mapping, interval.mark)
    for name in ('MAS', 'KAN-MAU'):
        for interval in tiers[name]:
            if interval.mark in ('', MAS_PAUSE): continue
            symbols = interval.mark.split()
            interval.mark = ' '.join(_map_symbol(mapping, s) for s in symbols)
    return tg


def _is_non_word(mark):
    return mark.startswith('<') and mark.endswith('>')


def _map_symbol(mapping, symbol):
    if symbol not in mapping:
        raise ValueError(f'no IPA for MAUS symbol {symbol!r}')
    if mapping[symbol] is None:
        raise ValueError(f'MAUS symbol {symbol!r} maps to several phones')
    return mapping[symbol]


def open_store(iso, path=None):
    '''Return the store for a language (opened once per process, created
    when new); key lists load on first query, as loading writes.'''
    if path is None: path = locations.common_voice_lmdb(iso)
    return Store(path=path, prepare_queries=False)


def save_speakers(speaker_infos, store):
    '''Save speakers not yet in the store; return {name: Speaker}.'''
    store.refresh_query_roots()
    existing = {s.name: s for s in store.speakers.filter(dataset=DATASET)}
    new = []
    for info in speaker_infos:
        if info['name'] in existing: continue
        speaker = models.Speaker(**info, save=False, store=store)
        existing[speaker.name] = speaker
        new.append(speaker)
    store.save_many(new)
    print(f'speakers: {len(new)} added, {len(speaker_infos) - len(new)} '
        'already stored')
    return existing


def existing_audios(store):
    '''Return {filename: Audio} for the Common Voice audios in the store.'''
    store.refresh_query_roots()
    return {a.filename: a for a in store.audios.filter(dataset=DATASET)}


def has_phrase(audio, store):
    return next(store.DB.audio_id_to_child_keys(audio.identifier),
        None) is not None


def build_clip(clip, audio, speaker, iso, store, syllable_counts=None):
    '''Return the staged segment items for one clip. For Dutch, invalid
    MAUS syllables are corrected first; outcomes are added to
    syllable_counts (a Counter) when given.'''
    filename = clip['textgrid_filename']
    tg = textgrid_to_segments.load_textgrid(filename)
    tg = relabel_textgrid(tg, clip['maus_variety'])
    if iso == 'nld':
        counts = dutch_syllables.check_and_correct(tg)
        if syllable_counts is not None: syllable_counts.update(counts)
    return textgrid_to_segments.textgrid_filename_to_database_objects(
        filename, audio=audio, speaker=speaker, multiple_speakers=False,
        store=store, textgrid=tg)


def load_chunk(clips, audio_infos, speakers, audios, iso, store,
    syllable_counts=None):
    '''Build and save one chunk; return (n_loaded, n_skipped, errors).
    audios ({filename: Audio}) is updated with the new audios.'''
    new_audios, links, items, errors, n_skipped = [], [], [], [], 0
    for clip, info in zip(clips, audio_infos):
        audio = audios.get(info['filename'])
        if audio is not None and has_phrase(audio, store):
            n_skipped += 1
            continue
        is_new = audio is None
        if is_new: audio = models.Audio(**info, save=False, store=store)
        speaker = speakers[clip['client_id']]
        counts = Counter()
        try: clip_items = build_clip(clip, audio, speaker, iso, store, counts)
        except (ValueError, KeyError, OSError) as e:
            errors.append({'stem': clip['stem'], 'error': repr(e)})
            continue
        if is_new:
            new_audios.append(audio)
            audios[audio.filename] = audio
        links.append(key_helper.speaker_audio_link(speaker, audio))
        items.extend(clip_items)
        if syllable_counts is not None: syllable_counts.update(counts)
    store.save_many(new_audios)
    if links: store.DB.write_many_speaker_audio_links(links)
    store.save_many(items)
    store.clear_cache()
    n_loaded = len(clips) - n_skipped - len(errors)
    return n_loaded, n_skipped, errors


def load_prepared(prepared, iso, store, chunk_size=DEFAULT_CHUNK_SIZE):
    '''Load prepare() output into store; return a load report.'''
    start = time.time()
    speakers = save_speakers(prepared['speakers'], store)
    audios = existing_audios(store)
    clips, audio_infos = prepared['clips'], prepared['audios']
    n_loaded, n_skipped, errors = 0, 0, []
    syllable_counts = Counter()
    for i in range(0, len(clips), chunk_size):
        loaded, skipped, chunk_errors = load_chunk(clips[i:i + chunk_size],
            audio_infos[i:i + chunk_size], speakers, audios, iso, store,
            syllable_counts)
        n_loaded += loaded
        n_skipped += skipped
        errors.extend(chunk_errors)
        done = min(i + chunk_size, len(clips))
        minutes = (time.time() - start) / 60
        print(f'{iso}: {done}/{len(clips)} clips, {n_loaded} loaded, '
            f'{n_skipped} skipped, {len(errors)} errors, {minutes:.1f} min',
            flush=True)
    store.refresh_query_roots()
    return {'iso': iso, 'n_loaded': n_loaded, 'n_skipped': n_skipped,
        'errors': errors, 'syllable_check': dict(syllable_counts),
        'seconds': time.time() - start}


def load_common_voice(iso, store=None, max_clips=None, max_per_speaker=None,
    chunk_size=DEFAULT_CHUNK_SIZE, base=None):
    '''Prepare and load one language; return (prepare report, load report).
    store defaults to locations.common_voice_lmdb(iso).'''
    prepared = prepare_module.prepare(iso, max_clips=max_clips,
        max_per_speaker=max_per_speaker, base=base)
    prepare_module.print_report(prepared['report'])
    if store is None: store = open_store(iso)
    report = load_prepared(prepared, iso, store, chunk_size=chunk_size)
    return prepared['report'], report


def store_bytes(store):
    '''Bytes in use by the store's LMDB environment.'''
    info, stat = store.DB.env.info(), store.DB.env.stat()
    return (info['last_pgno'] + 1) * stat['psize']


def estimate_store_size(iso, n_clips=500, max_per_speaker=None, base=None):
    '''Load n_clips (round-robin over speakers) into a temporary store and
    extrapolate size and load time to the full selection.
    Bytes per clip are measured raw (as loaded) and after a compacting
    copy (the installed size). The projections are provisional: the sample
    is one partial chunk, round-robin favours speakers, and duration flags
    and repairs come later; calibrate with a production-sized pilot.'''
    full = prepare_module.prepare(iso, max_per_speaker=max_per_speaker,
        base=base)
    n_total = len(full['clips'])
    sample = prepare_module.prepare(iso, max_clips=n_clips,
        max_per_speaker=max_per_speaker, base=base)
    tmp = tempfile.mkdtemp(prefix=f'cv_{iso}_estimate_')
    tmp = Path(tmp)
    store = None
    try:
        store = Store(path=tmp / 'raw', prepare_queries=False)
        empty = store_bytes(store)
        report = load_prepared(sample, iso, store)
        n = report['n_loaded']
        if n == 0: raise ValueError('no clips loaded in the sample')
        raw_bytes = (store_bytes(store) - empty) / n
        compacted = copy_store(store, tmp / 'compacted', compact=True)
        compacted.close()
        size = (tmp / 'compacted' / 'data.mdb').stat().st_size
        compacted_bytes = (size - empty) / n
        seconds_per_clip = report['seconds'] / n
    finally:
        if store is not None: store.close()
        shutil.rmtree(tmp, ignore_errors=True)
    estimate = {'iso': iso, 'n_sample': n, 'n_total': n_total,
        'n_sample_speakers': len(sample['speakers']),
        'n_total_speakers': len(full['speakers']),
        'raw_bytes_per_clip': raw_bytes,
        'compacted_bytes_per_clip': compacted_bytes,
        'projected_raw_gb': raw_bytes * n_total / 1e9,
        'projected_compacted_gb': compacted_bytes * n_total / 1e9,
        'seconds_per_clip': seconds_per_clip,
        'projected_hours': seconds_per_clip * n_total / 3600}
    _print_estimate(estimate)
    return estimate


def _print_estimate(e):
    print(f"{e['iso']}: sample {e['n_sample']} clips, "
        f"{e['n_sample_speakers']} speakers; target {e['n_total']} clips, "
        f"{e['n_total_speakers']} speakers")
    print(f"  {e['raw_bytes_per_clip'] / 1e3:.1f} kB/clip raw, "
        f"{e['compacted_bytes_per_clip'] / 1e3:.1f} kB/clip compacted")
    print(f"  provisional: {e['projected_raw_gb']:.1f} GB raw, "
        f"{e['projected_compacted_gb']:.1f} GB compacted, "
        f"{e['projected_hours']:.1f} h load")
