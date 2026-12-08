import contextlib
import inspect
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock
import wave

from textgrid import IntervalTier, TextGrid

from phraser import Store, models
from phraser.corpora.cgn import build_cgn_awd_textgrid_db as builder


def make_tier(name, intervals, maximum=2.0):
    tier = IntervalTier(name=name, minTime=0, maxTime=maximum)
    for start, end, mark in intervals:
        tier.add(start, end, mark)
    return tier


def make_pair(special=False):
    if special:
        words = [
            (0.0, 0.3, '!ggg.'),
            (0.3, 0.4, '_'),
            (0.4, 0.8, 'a'),
        ]
        fon = [
            (0.0, 0.3, '!#'),
            (0.3, 0.4, '_'),
            (0.4, 0.8, 'a'),
        ]
        segments = [
            (0.0, 0.3, '!#'),
            (0.3, 0.45, 't'),
            (0.45, 0.55, '[]'),
            (0.55, 0.65, '#'),
            (0.65, 0.8, 'a'),
        ]
        anchors = [(0.0, 1.0, 'special')]
    else:
        words = [(0.1, 0.6, 'pak'), (0.6, 0.9, 'ta')]
        fon = [(0.1, 0.6, 'pAk'), (0.6, 0.9, 'ta')]
        segments = [
            (0.1, 0.2, 'p'),
            (0.2, 0.5, 'A'),
            (0.5, 0.6, 'k'),
            (0.6, 0.72, 't'),
            (0.72, 0.9, 'a'),
        ]
        anchors = [(0.0, 0.7, 'pak'), (0.7, 1.2, 'ta')]
    ort = TextGrid(minTime=0, maxTime=2.0)
    ort.append(make_tier('N00001', anchors))
    ort.append(make_tier('BACKGROUND', []))
    ort.append(make_tier('COMMENT', []))
    awd = TextGrid(minTime=0, maxTime=2.0)
    awd.append(make_tier('N00001', words))
    awd.append(make_tier('N00001_FON', fon))
    segment_tier = make_tier('N00001_SEG', segments)
    awd.append(segment_tier)
    return ort, awd


def write_wav(path, seconds=2.0, sample_rate=16000):
    with wave.open(str(path), 'wb') as wav:
        wav.setnchannels(1)
        wav.setsampwidth(2)
        wav.setframerate(sample_rate)
        wav.writeframes(bytes(2 * int(seconds * sample_rate)))


def write_test_corpus(root, stems):
    '''Write a small CGN-shaped source tree.'''
    ort_dir = root / 'ort'
    awd_dir = root / 'awd'
    audio_dir = root / 'audio'
    nested_audio = audio_dir / 'nl'
    ort_dir.mkdir()
    awd_dir.mkdir()
    nested_audio.mkdir(parents=True)
    for stem in stems:
        ort, awd = make_pair()
        ort.write(str(ort_dir / f'{stem}.ort'))
        awd.write(str(awd_dir / f'{stem}.awd'))
        write_wav(nested_audio / f'{stem}.wav')
    speakers = root / 'speakers.txt'
    speakers.write_text(
        'ID\tsex\tbirthYear\tresRegion\n'
        'N00001\tsex1\t1970\tUtrecht\n', encoding='utf-8')
    return audio_dir, awd_dir, ort_dir, speakers


class TestTierParsing(unittest.TestCase):
    def test_validates_awd_triple_names(self):
        _, awd = make_pair()
        awd.tiers[1].name = 'wrong'
        with self.assertRaisesRegex(ValueError, 'invalid AWD tier triple'):
            builder.awd_speaker_tiers(awd)

    def test_rejects_mismatched_word_and_fon_intervals(self):
        _, awd = make_pair()
        awd.tiers[1].intervals[0].maxTime = 0.5
        with self.assertRaisesRegex(ValueError, 'times differ'):
            builder.awd_speaker_tiers(awd)

    def test_excludes_ort_annotation_tiers(self):
        ort, _ = make_pair()
        tiers = builder.ort_speaker_tiers(ort)
        self.assertEqual(set(tiers), {'N00001'})


class TestMapping(unittest.TestCase):
    def test_maps_compact_cgn_transcription_and_keeps_markers(self):
        mapped = builder.map_cgn_transcription('E+_O~')
        self.assertEqual(mapped, 'ɛi_ɔ̃')

    def test_reports_unknown_symbols_without_reinterpreting_them(self):
        report = builder.ImportReport()
        mapped = builder.map_cgn_transcription('Q', report)
        self.assertEqual(mapped, 'Q')
        self.assertEqual(report.counts['unknown_fon_symbol'], 1)


class TestPhraseTreeConstruction(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.store = Store(path=Path(self.directory.name) / 'db')
        self.audio = models.Audio(filename='/tmp/fn000001.wav',
            duration=2000, n_channels=1, sample_rate=16000, dataset='cgn',
            language='nld', dialect='nl-NL', store=self.store)
        self.speaker = models.Speaker(name='N00001', dataset='cgn',
            language='nld', dialect='nl-NL', store=self.store)

    def tearDown(self):
        self.store.close()
        self.directory.cleanup()

    def build(self, special=False):
        ort, awd = make_pair(special=special)
        report = builder.ImportReport()
        speakers = {'N00001': self.speaker}
        path = Path('/tmp/fn000001.awd')
        phrases = builder.textgrids_to_phrase_trees(ort, awd, self.audio,
            speakers, path, self.store, report)
        return phrases, report

    def test_assigns_boundary_crossing_word_by_midpoint(self):
        phrases, _ = self.build()
        self.assertEqual([word.label for word in phrases[0].words], ['pak'])
        self.assertEqual([word.label for word in phrases[1].words], ['ta'])
        self.assertEqual((phrases[0].start, phrases[0].end), (100, 600))
        self.assertEqual((phrases[1].start, phrases[1].end), (600, 900))

    def test_builds_mapped_word_syllable_phone_tree(self):
        phrases, _ = self.build()
        first = phrases[0].words[0]
        self.assertEqual(first.ipa, 'pɑk')
        self.assertEqual([phone.label for phone in first.phones],
            ['p', 'ɑ', 'k'])
        syllable_count = len(first.syllables)
        self.assertEqual(syllable_count, 1)
        self.assertEqual([phone.position for phone in first.phones],
            ['onset', 'nucleus', 'coda'])

    def test_computes_single_speaker_overlap_at_every_level(self):
        phrases, _ = self.build()
        for phrase in phrases:
            for item in phrase.items:
                self.assertEqual(item.overlap_code, 0)

    def test_computes_overlap_after_staging_all_speakers(self):
        ort, awd = make_pair()
        second_ort, second_awd = make_pair()
        second_ort.tiers[0].name = 'N00002'
        ort.append(second_ort.tiers[0])
        for tier in second_awd.tiers:
            tier.name = tier.name.replace('N00001', 'N00002')
            awd.append(tier)
        other = self.store.create(models.Speaker, name='N00002')
        speakers = {'N00001': self.speaker, 'N00002': other}
        phrases = builder.textgrids_to_phrase_trees(ort, awd, self.audio,
            speakers, Path('/tmp/fn000001.awd'), self.store)
        self.assertEqual(len(phrases), 4)
        for phrase in phrases:
            for item in phrase.items:
                self.assertEqual(item.overlap_code, 1)

    def test_handles_unreliable_shared_and_skipped_units(self):
        phrases, report = self.build(special=True)
        unreliable, shared, vowel = phrases[0].words
        self.assertEqual(unreliable.label, '!ggg')
        self.assertEqual(unreliable.phones, [])
        self.assertEqual(shared.label, '_')
        self.assertEqual([phone.label for phone in shared.phones], ['t'])
        self.assertEqual(shared.phones[0].position, 'unknown')
        self.assertEqual([phone.label for phone in vowel.phones], ['aː'])
        self.assertEqual(report.counts['skipped_segment_marker'], 2)
        self.assertEqual(report.counts['fallback_syllable'], 1)

    def test_read_after_write_preserves_hierarchy(self):
        phrases, _ = self.build()
        self.store.save_many([self.audio, self.speaker])
        self.store.DB.write_speaker_audio_link(self.speaker, self.audio)
        self.store.save_phrase_trees(phrases)
        self.store.close()
        self.store.open()
        self.store.refresh_query_roots()
        loaded = list(self.store.phrases.all())
        self.assertEqual(len(loaded), 2)
        self.assertEqual([word.label for word in loaded[1].words], ['ta'])
        self.assertEqual([phone.label for phone in loaded[1].phones],
            ['t', 'aː'])


def make_recording(words, fon, segments, maximum=2.0):
    '''One-speaker ORT/AWD pair with a single anchor over all words.'''
    ort = TextGrid(minTime=0, maxTime=maximum)
    ort.append(make_tier('N00001', [(0.0, maximum, 'anchor')], maximum))
    awd = TextGrid(minTime=0, maxTime=maximum)
    awd.append(make_tier('N00001', words, maximum))
    awd.append(make_tier('N00001_FON', fon, maximum))
    awd.append(make_tier('N00001_SEG', segments, maximum))
    return ort, awd


class TestLabelsFlagsAndClipping(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.store = Store(path=Path(self.directory.name) / 'db')
        self.audio = models.Audio(filename='/tmp/fn000001.wav',
            duration=2000, n_channels=1, sample_rate=16000, dataset='cgn',
            language='nld', dialect='nl-NL', store=self.store)
        self.speaker = models.Speaker(name='N00001', dataset='cgn',
            language='nld', dialect='nl-NL', store=self.store)

    def tearDown(self):
        self.store.close()
        self.directory.cleanup()

    def build(self, words, fon, segments, wav_end=None):
        ort, awd = make_recording(words, fon, segments)
        report = builder.ImportReport()
        phrases = builder.textgrids_to_phrase_trees(ort, awd, self.audio,
            {'N00001': self.speaker}, Path('/tmp/fn000001.awd'), self.store,
            report, wav_end)
        words = [word for phrase in phrases for word in phrase.words]
        return words, report, phrases

    def test_word_labels_are_cleaned_and_keep_codes_case_and_prefix(self):
        report = builder.ImportReport()
        clean_label = builder._clean_word_label
        expected = {'aan.': 'aan', 'aan?': 'aan', 'uh...': 'uh',
            "da's.": "da's", "'t": "'t", 'Amsterdam.': 'Amsterdam',
            'Xxx.': 'xxx', 'd*a...': 'd*a', 'tomorrow*v': 'tomorrow*v',
            'mond-': 'mond-', '!ggg.': '!ggg', '!ja ja.': '!ja ja',
            '_': '_'}
        for mark, label in expected.items():
            self.assertEqual(clean_label(mark, report), label)
        counts = report.counts
        self.assertEqual(counts['word_star_code_a'], 1)
        self.assertEqual(counts['word_star_code_v'], 1)
        self.assertEqual(counts['word_non_lexical'], 3)
        self.assertEqual(counts['word_partial'], 1)
        self.assertEqual(counts['word_multiple_tokens'], 1)
        self.assertEqual(counts['word_unreliable'], 2)
        self.assertEqual(counts['word_shared_plosive'], 1)
        self.assertEqual(counts['word_label_empty'], 0)

    def test_shared_phone_flags_owner_and_receiving_word(self):
        words, report, _ = self.build(
            [(0.1, 0.4, 'is'), (0.4, 0.9, 'zes')],
            [(0.1, 0.4, 'Is='), (0.4, 0.9, '=sEs')],
            [(0.1, 0.25, 'I'), (0.25, 0.5, 's'), (0.5, 0.7, 'E'),
            (0.7, 0.9, 's')])
        owner, receiver = words
        shared = owner.phones[-1]
        self.assertTrue(shared.shared_phone)
        self.assertEqual((shared.start, shared.end), (250, 500))
        self.assertFalse(shared.timing_uncertain)
        self.assertTrue(owner.shared_phone)
        self.assertTrue(owner.syllables[0].shared_phone)
        self.assertTrue(receiver.missing_shared_phone)
        self.assertTrue(receiver.syllables[0].missing_shared_phone)
        self.assertFalse(receiver.shared_phone)
        self.assertEqual([p.label for p in receiver.phones], ['ɛ', 's'])
        self.assertEqual(report.counts['shared_phones'], 1)

    def test_inserted_linking_phone_is_flagged_and_keeps_its_times(self):
        words, report, _ = self.build(
            [(0.1, 0.4, 'die.'), (0.4, 0.9, 'om')],
            [(0.1, 0.4, 'di-j'), (0.4, 0.9, 'j-Om')],
            [(0.1, 0.2, 'd'), (0.2, 0.35, 'i'), (0.35, 0.45, 'j'),
            (0.45, 0.7, 'O'), (0.7, 0.9, 'm')])
        linking = words[0].phones[-1]
        self.assertEqual(linking.label, 'j')
        self.assertTrue(linking.inserted_phone)
        self.assertEqual(linking.end, 450)
        self.assertFalse(linking.shared_phone)
        self.assertFalse(words[1].missing_shared_phone)
        self.assertEqual(words[0].label, 'die')
        self.assertEqual(report.counts['inserted_phones'], 1)

    def test_other_crossing_phone_ends_at_the_word_end(self):
        words, report, _ = self.build(
            [(0.1, 0.6, 'pak')], [(0.1, 0.6, 'pAk')],
            [(0.1, 0.2, 'p'), (0.2, 0.5, 'A'), (0.5, 1.5, 'k')])
        word = words[0]
        last = word.phones[-1]
        self.assertEqual(last.end, 600)
        self.assertTrue(last.timing_uncertain)
        self.assertEqual(word.syllables[0].end, 600)
        self.assertTrue(word.syllables[0].timing_uncertain)
        self.assertFalse(word.timing_uncertain)
        self.assertEqual(report.counts['phone_clipped_to_word_end'], 1)

    def test_ends_beyond_the_wav_are_clipped_and_later_phones_dropped(self):
        words, report, phrases = self.build(
            [(0.1, 0.6, 'pak'), (0.6, 0.9, 'ta')],
            [(0.1, 0.6, 'pAk'), (0.6, 0.9, 'ta')],
            [(0.1, 0.2, 'p'), (0.2, 0.5, 'A'), (0.5, 0.6, 'k'),
            (0.6, 0.72, 't'), (0.72, 0.9, 'a')], wav_end=700)
        first, last = words
        self.assertFalse(first.timing_uncertain)
        self.assertEqual(last.end, 700)
        self.assertTrue(last.timing_uncertain)
        self.assertEqual([p.label for p in last.phones], ['t'])
        self.assertEqual(last.phones[0].end, 700)
        self.assertTrue(last.phones[0].timing_uncertain)
        self.assertTrue(last.syllables[0].timing_uncertain)
        self.assertEqual(phrases[0].end, 700)
        self.assertTrue(phrases[0].timing_uncertain)
        self.assertEqual(report.counts['phone_beyond_audio'], 1)
        self.assertEqual(report.counts['word_clipped_to_audio_end'], 1)

    def test_shared_plosive_folds_into_the_word_before_it(self):
        words, report, phrases = self.build(
            [(0.1, 0.4, 'ligt'), (0.4, 0.5, '_'), (0.5, 0.8, 'dan')],
            [(0.1, 0.4, 'lIxd'), (0.4, 0.5, '_'), (0.5, 0.8, 'dAn')],
            [(0.1, 0.2, 'l'), (0.2, 0.3, 'I'), (0.3, 0.4, 'x'),
            (0.4, 0.5, 'd'), (0.5, 0.65, 'A'), (0.65, 0.8, 'n')])
        owner, receiver = words
        self.assertEqual([p.label for p in owner.phones], ['l', 'ɪ', 'x', 'd'])
        self.assertEqual((owner.start, owner.end), (100, 500))
        plosive = owner.phones[-1]
        self.assertEqual((plosive.start, plosive.end), (400, 500))
        self.assertTrue(plosive.shared_phone)
        self.assertTrue(owner.shared_phone)
        self.assertTrue(owner.syllables[-1].shared_phone)
        self.assertEqual(owner.syllables[-1].end, 500)
        self.assertFalse(owner.missing_shared_phone)
        self.assertTrue(receiver.missing_shared_phone)
        self.assertTrue(receiver.syllables[0].missing_shared_phone)
        self.assertEqual(owner.ipa, 'lɪxd')
        self.assertEqual((phrases[0].start, phrases[0].end), (100, 800))
        self.assertEqual(report.counts['shared_plosive_folded'], 1)
        self.assertEqual(report.counts['word_shared_plosive'], 0)

    def test_folded_plosive_keeps_its_times_after_an_empty_stretch(self):
        words, _, _ = self.build(
            [(0.1, 0.5, 'rond'), (0.5, 0.55, '_'), (0.55, 0.7, 'de')],
            [(0.1, 0.5, 'rOnd'), (0.5, 0.55, '_'), (0.55, 0.7, 'd@')],
            [(0.1, 0.2, 'r'), (0.2, 0.3, 'O'), (0.3, 0.38, 'n'),
            (0.38, 0.5, ''), (0.5, 0.55, 'd'), (0.55, 0.7, '@')])
        owner = words[0]
        self.assertEqual(owner.end, 550)
        times = [(p.start, p.end) for p in owner.phones]
        self.assertEqual(times[-2:], [(300, 380), (500, 550)])

    def test_plosive_folds_into_a_word_without_phones(self):
        words, _, _ = self.build(
            [(0.1, 0.3, "'t"), (0.3, 0.4, '_'), (0.4, 0.7, 'dan')],
            [(0.1, 0.3, '@t'), (0.3, 0.4, '_'), (0.4, 0.7, 'dAn')],
            [(0.1, 0.3, ''), (0.3, 0.4, 't'), (0.4, 0.55, 'A'),
            (0.55, 0.7, 'n')])
        clitic = words[0]
        self.assertEqual([p.label for p in clitic.phones], ['t'])
        self.assertEqual(len(clitic.syllables), 1)
        self.assertTrue(clitic.shared_phone)

    def test_consecutive_shared_plosives_fold_into_their_own_words(self):
        words, report, _ = self.build(
            [(0.1, 0.3, 'deed'), (0.3, 0.35, '_'), (0.35, 0.5, 'dat'),
            (0.5, 0.55, '_'), (0.55, 0.8, 'deze')],
            [(0.1, 0.3, 'ded'), (0.3, 0.35, '_'), (0.35, 0.5, 'dAt'),
            (0.5, 0.55, '_'), (0.55, 0.8, 'dez@')],
            [(0.1, 0.15, 'd'), (0.15, 0.3, 'e'), (0.3, 0.35, 'd'),
            (0.35, 0.5, 'A'), (0.5, 0.55, 'd'), (0.55, 0.65, 'e'),
            (0.65, 0.7, 'z'), (0.7, 0.8, '@')])
        self.assertEqual([w.label for w in words], ['deed', 'dat', 'deze'])
        deed, dat, deze = words
        self.assertEqual([p.label for p in dat.phones], ['ɑ', 'd'])
        self.assertTrue(dat.shared_phone and dat.missing_shared_phone)
        self.assertTrue(deze.missing_shared_phone)
        self.assertEqual(report.counts['shared_plosive_folded'], 2)

    def test_shared_plosive_after_an_unreliable_word_is_kept(self):
        words, report, _ = self.build(
            [(0.1, 0.4, '!ligt'), (0.4, 0.5, '_'), (0.5, 0.8, 'dan')],
            [(0.1, 0.4, 'lIxd'), (0.4, 0.5, '_'), (0.5, 0.8, 'dAn')],
            [(0.1, 0.2, 'l'), (0.2, 0.3, 'I'), (0.3, 0.4, 'x'),
            (0.4, 0.5, 'd'), (0.5, 0.65, 'A'), (0.65, 0.8, 'n')])
        left, plosive, right = words
        self.assertEqual(plosive.label, '_')
        self.assertEqual([p.label for p in plosive.phones], ['d'])
        self.assertTrue(left.missing_shared_phone)
        self.assertTrue(right.missing_shared_phone)
        self.assertTrue(right.syllables[0].missing_shared_phone)
        self.assertEqual(report.counts['shared_plosive_kept_left_unreliable'],
            1)
        self.assertEqual(report.counts['words_missing_shared_plosive'], 2)

    def test_shared_plosive_without_usable_phone_or_left_word_is_kept(self):
        words, report, _ = self.build(
            [(0.1, 0.2, '_'), (0.2, 0.5, 'dan'), (0.5, 0.6, '_'),
            (0.6, 0.9, 'de')],
            [(0.1, 0.2, '_'), (0.2, 0.5, 'dAn'), (0.5, 0.6, '_'),
            (0.6, 0.9, 'd@')],
            [(0.1, 0.2, 'd'), (0.2, 0.35, 'A'), (0.35, 0.5, 'n'),
            (0.5, 0.6, '!d'), (0.6, 0.9, '@')])
        self.assertEqual([w.label for w in words], ['_', 'dan', '_', 'de'])
        self.assertEqual(report.counts['shared_plosive_kept_no_left_word'],
            1)
        kept = report.counts['shared_plosive_kept_no_usable_phone']
        self.assertEqual(kept, 1)

    def test_audio_duration_is_the_wav_end(self):
        path = Path(self.directory.name) / 'nl' / 'fn000001.wav'
        path.parent.mkdir()
        write_wav(path, seconds=0.50007)
        audio = builder._audio_from_path(path, store=None)
        self.assertEqual(audio.duration, 501)
        self.assertEqual((audio.n_channels, audio.sample_rate), (1, 16000))
        self.assertEqual(audio.dialect, 'nl-NL')

    def test_listed_audio_info_is_used_without_reading_the_wav(self):
        path = Path(self.directory.name) / 'vl' / 'fv000001.wav'
        filename = builder.normalize_audio_filename(path)
        info = dict(filename=filename, n_channels=1, sample_rate=8000,
            duration=1234)
        audio = builder._audio_from_path(path, None, {filename: info})
        self.assertEqual(audio.duration, 1234)
        self.assertEqual(audio.sample_rate, 8000)
        self.assertEqual(audio.dialect, 'nl-BE')

    def test_load_audio_infos_reads_every_audio(self):
        self.audio.filename = '/tmp/fn000001.wav'
        self.store.save(self.audio)
        self.store.refresh_query_roots()
        infos = builder.load_audio_infos(self.store)
        expected = dict(filename='/tmp/fn000001.wav', n_channels=1,
            sample_rate=16000, duration=2000)
        self.assertEqual(infos, {'/tmp/fn000001.wav': expected})


class TestDatabaseBuild(unittest.TestCase):
    def test_uses_cgn_source_directory_defaults(self):
        signature = inspect.signature(builder.build_cgn_awd_database)
        parameters = signature.parameters
        self.assertEqual(parameters['audio_dir'].default,
            builder.cgn_audio_dir)
        self.assertEqual(parameters['awd_dir'].default, builder.cgn_awd_dir)
        self.assertEqual(parameters['ort_dir'].default, builder.cgn_ort_dir)
        self.assertEqual(parameters['db_path'].default, builder.cgn_db_path)
        self.assertEqual(parameters['speaker_file'].default,
            builder.cgn_speaker_file)
        self.assertEqual(parameters['report_file'].default,
            builder.cgn_report_file)

    def test_collects_audio_and_transcriptions_recursively_by_stem(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            audio_dir = root / 'audio'
            ort_dir = root / 'ort'
            awd_dir = root / 'awd'
            audio_nested = audio_dir / 'third'
            ort_nested = ort_dir / 'one'
            awd_nested = awd_dir / 'another'
            audio_nested.mkdir(parents=True)
            ort_nested.mkdir(parents=True)
            awd_nested.mkdir(parents=True)
            audio = audio_nested / 'fn000001.WAV'
            ort = ort_nested / 'fn000001.ORT'
            awd = awd_nested / 'fn000001.AWD'
            audio.touch()
            ort.touch()
            awd.touch()
            report = builder.ImportReport()
            recordings = builder.collect_cgn_audio_and_transcription_files(
                audio_dir, ort_dir, awd_dir, report=report)
            resolved_audio = audio.resolve()
            resolved_ort = ort.resolve()
            resolved_awd = awd.resolve()
            self.assertEqual(len(recordings), 1)
            self.assertEqual(recordings[0].stem, 'fn000001')
            self.assertEqual(recordings[0].audio_path, resolved_audio)
            self.assertEqual(recordings[0].ort_path, resolved_ort)
            self.assertEqual(recordings[0].awd_path, resolved_awd)
            self.assertEqual(report.counts['paired_recordings'], 1)

    def test_reports_or_rejects_incomplete_source_triples(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            audio_dir = root / 'audio'
            ort_dir = root / 'ort'
            awd_dir = root / 'awd'
            audio_dir.mkdir()
            ort_dir.mkdir()
            awd_dir.mkdir()
            (audio_dir / 'fn000001.wav').touch()
            (ort_dir / 'fn000001.ort').touch()
            report = builder.ImportReport()
            recordings = builder.collect_cgn_audio_and_transcription_files(
                audio_dir, ort_dir, awd_dir, report=report)
            self.assertEqual(recordings, [])
            self.assertEqual(report.counts['missing_awd'], 1)
            with self.assertRaisesRegex(ValueError, 'stems do not match'):
                builder.collect_cgn_audio_and_transcription_files(
                    audio_dir, ort_dir, awd_dir, strict=True)

    def test_rejects_missing_annotation_directory(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            audio_dir = root / 'audio'
            awd_dir = root / 'awd'
            audio_dir.mkdir()
            awd_dir.mkdir()
            with self.assertRaisesRegex(
                ValueError, 'ort_dir is not a directory'):
                builder.collect_cgn_audio_and_transcription_files(
                    audio_dir, root / 'missing-ort', awd_dir)

    def test_rejects_duplicate_audio_stems(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            audio_dir = root / 'audio'
            ort_dir = root / 'ort'
            awd_dir = root / 'awd'
            first = audio_dir / 'nl'
            second = audio_dir / 'vl'
            first.mkdir(parents=True)
            second.mkdir()
            ort_dir.mkdir()
            awd_dir.mkdir()
            (first / 'fn000001.wav').touch()
            (second / 'fn000001.wav').touch()
            with self.assertRaisesRegex(ValueError, 'duplicate audio stem'):
                builder.collect_cgn_audio_and_transcription_files(
                    audio_dir, ort_dir, awd_dir)

    def test_refuses_webmaus_and_nonempty_targets(self):
        with self.assertRaisesRegex(ValueError, 'WebMAUS CGN DB'):
            builder.validate_target_path(builder.locations.cgn_lmdb)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            (path / 'existing').write_text('data', encoding='utf-8')
            with self.assertRaisesRegex(ValueError, 'non-empty'):
                builder.validate_target_path(path)
            target = builder.validate_target_path(path, resume=True)
            self.assertEqual(target, path.resolve())

    def test_fresh_state_skips_resume_database_reads(self):
        report = builder.ImportReport()
        audio_patch = mock.patch.object(
            builder, '_get_database_audios_by_filename')
        speaker_patch = mock.patch.object(
            builder, '_get_database_speakers_by_id')
        with audio_patch as get_audios, speaker_patch as get_speakers:
            state = builder.make_cgn_import_state(
                mock.sentinel.store, report, {}, [], resume=False)
        get_audios.assert_not_called()
        get_speakers.assert_not_called()
        self.assertEqual(state.filename_to_audio, {})
        self.assertEqual(state.id_to_speaker, {})
        self.assertFalse(state.audit_stems)
        audio_count = report.counts['database_audio_files']
        audit_count = report.counts['resume_audit_recordings']
        self.assertEqual(audio_count, 0)
        self.assertEqual(audit_count, 0)

    def test_resume_repairs_label_index_and_skips_complete_recording(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            paths = write_test_corpus(root, ['fn000001'])
            audio_dir, awd_dir, ort_dir, speakers = paths
            database = root / 'database'
            output = io.StringIO()
            redirect = contextlib.redirect_stdout(output)
            recording_progress = mock.patch.object(builder, 'progressbar')
            with redirect, recording_progress as recording_bar:
                first = builder.build_cgn_awd_database(audio_dir,
                    database, awd_dir=awd_dir, ort_dir=ort_dir,
                    speaker_file=speakers, report_file=None,
                    show_progress=False)
                repair_store = Store(path=database)
                label_keys = repair_store.DB.all_label_index_keys()
                missing_key = label_keys[0]
                repair_store.DB.delete(
                    missing_key, db_name='label_segment')
                repair_store.close()
                second = builder.build_cgn_awd_database(audio_dir,
                    database, awd_dir=awd_dir, ort_dir=ort_dir,
                    speaker_file=speakers, resume=True,
                    report_file=None, show_progress=False)
            recording_bar.assert_not_called()
            self.assertEqual(first.counts['recordings_saved'], 1)
            self.assertEqual(second.counts['recordings_skipped'], 1)
            self.assertEqual(second.counts['recordings_audited'], 1)
            self.assertEqual(second.counts['label_indices_repaired'], 1)
            store = Store(path=database)
            try:
                phrases = list(store.phrases.all())
                self.assertEqual(len(phrases), 2)
                exists = store.DB.key_exists(
                    missing_key, db_name='label_segment')
                self.assertTrue(exists)
            finally:
                store.close()

    def test_build_uses_audio_infos_instead_of_reading_wavs(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            paths = write_test_corpus(root, ['fn000001'])
            audio_dir, awd_dir, ort_dir, speakers = paths
            filename = builder.normalize_audio_filename(
                audio_dir / 'nl' / 'fn000001.wav')
            info = dict(filename=filename, n_channels=1, sample_rate=16000,
                duration=1900)
            read_wav = mock.patch.object(builder.audio_helper, 'audio_info')
            with read_wav as audio_info:
                builder.build_cgn_awd_database(audio_dir, root / 'database',
                    awd_dir=awd_dir, ort_dir=ort_dir, speaker_file=speakers,
                    report_file=None, show_progress=False,
                    audio_infos={filename: info})
            audio_info.assert_not_called()
            store = Store(path=root / 'database')
            try:
                self.assertEqual(store.audios.get_one().duration, 1900)
            finally:
                store.close()

    def test_resume_audits_only_last_three_database_audios(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            stems = [f'fn{index:06d}' for index in range(1, 5)]
            paths = write_test_corpus(root, stems)
            audio_dir, awd_dir, ort_dir, speakers = paths
            database = root / 'database'
            output = io.StringIO()
            redirect = contextlib.redirect_stdout(output)
            with redirect:
                builder.build_cgn_awd_database(audio_dir, database,
                    awd_dir=awd_dir, ort_dir=ort_dir,
                    speaker_file=speakers, report_file=None,
                    show_progress=False)
                stage_patcher = mock.patch.object(
                    builder, 'stage_cgn_recording',
                    wraps=builder.stage_cgn_recording)
                with stage_patcher as stage_recording:
                    report = builder.build_cgn_awd_database(
                        audio_dir, database, awd_dir=awd_dir,
                        ort_dir=ort_dir, speaker_file=speakers,
                        resume=True, report_file=None,
                        show_progress=False)
            self.assertEqual(stage_recording.call_count, 3)
            self.assertEqual(report.counts['recordings_fast_skipped'], 1)
            self.assertEqual(report.counts['recordings_audited'], 3)

    def test_resume_completes_tail_audio_without_phrases(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            paths = write_test_corpus(root, ['fn000001'])
            audio_dir, awd_dir, ort_dir, speakers = paths
            database = root / 'database'
            filename = audio_dir / 'nl' / 'fn000001.wav'
            store = Store(path=database)
            resolved_filename = str(filename.resolve())
            audio = models.Audio(filename=resolved_filename,
                duration=2000, n_channels=1, sample_rate=16000,
                dataset='cgn', language='nld', dialect='nl-NL',
                store=store)
            store.save(audio)
            store.close()
            output = io.StringIO()
            redirect = contextlib.redirect_stdout(output)
            with redirect:
                report = builder.build_cgn_awd_database(
                    audio_dir, database, awd_dir=awd_dir,
                    ort_dir=ort_dir, speaker_file=speakers,
                    resume=True, report_file=None, show_progress=False)
            self.assertEqual(report.counts['recordings_repaired'], 1)
            store = Store(path=database)
            try:
                phrases = list(store.phrases.all())
                self.assertEqual(len(phrases), 2)
            finally:
                store.close()

    def test_source_error_retries_and_does_not_stop_later_recordings(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            paths = write_test_corpus(
                root, ['fn000001', 'fn000002'])
            audio_dir, awd_dir, ort_dir, speakers = paths
            database = root / 'database'
            report_file = root / 'report.json'
            original_load = builder.load_textgrid
            failed = []

            def load_with_error(filename):
                if Path(filename).stem == 'fn000001':
                    failed.append(Path(filename).stem)
                    raise ValueError('bad source recording')
                return original_load(filename)

            output = io.StringIO()
            patch_load = mock.patch.object(builder, 'load_textgrid',
                side_effect=load_with_error)
            redirect = contextlib.redirect_stdout(output)
            with patch_load, redirect:
                with self.assertRaisesRegex(
                    RuntimeError, 'recording imports failed'):
                    builder.build_cgn_awd_database(
                        audio_dir, database, awd_dir=awd_dir,
                        ort_dir=ort_dir, speaker_file=speakers,
                        report_file=report_file, show_progress=False)
                with self.assertRaisesRegex(
                    RuntimeError, 'recording imports failed'):
                    builder.build_cgn_awd_database(
                        audio_dir, database, awd_dir=awd_dir,
                        ort_dir=ort_dir, speaker_file=speakers,
                        resume=True, report_file=report_file,
                        show_progress=False)
            self.assertEqual(failed, ['fn000001', 'fn000001'])
            report_text = report_file.read_text(encoding='utf-8')
            report = json.loads(report_text)
            self.assertEqual(report['counts']['source_recording_errors'], 1)
            self.assertEqual(report['counts']['recordings_audited'], 1)
            store = Store(path=database)
            try:
                filenames = []
                for audio in store.audios.all():
                    filenames.append(Path(audio.filename).stem)
                self.assertEqual(filenames, ['fn000002'])
            finally:
                store.close()

    def test_database_write_error_aborts_before_next_recording(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            paths = write_test_corpus(
                root, ['fn000001', 'fn000002'])
            audio_dir, awd_dir, ort_dir, speakers = paths
            database = root / 'database'
            report_file = root / 'report.json'
            output = io.StringIO()
            write_error = OSError('write failed')
            patch_save = mock.patch.object(
                Store, 'save_phrase_trees', side_effect=write_error)
            redirect = contextlib.redirect_stdout(output)
            with patch_save as save_recording, redirect:
                with self.assertRaisesRegex(OSError, 'write failed'):
                    builder.build_cgn_awd_database(
                        audio_dir, database, awd_dir=awd_dir,
                        ort_dir=ort_dir, speaker_file=speakers,
                        report_file=report_file, show_progress=False)
            self.assertEqual(save_recording.call_count, 1)
            report_text = report_file.read_text(encoding='utf-8')
            report = json.loads(report_text)
            self.assertEqual(report['counts']['recording_write_errors'], 1)


if __name__ == '__main__':
    unittest.main()
