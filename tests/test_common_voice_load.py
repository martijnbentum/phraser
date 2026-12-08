import io
import shutil
import tempfile
import unittest
from contextlib import redirect_stdout
from unittest import mock
from pathlib import Path

from textgrid import IntervalTier, TextGrid

from phraser import Store
from phraser.corpora.common_voice import load_common_voice_to_db as m

# (start, end, ORT, KAN, MAS, MAU per phone) - MAUS SAMPA, pauses as CV has
NLD = [(0, .2, '', '', '<p:>', ['<p:>']),
    (.2, .5, 'dat', 'd A t', 'd A t', ['d', 'A', 't']),
    (.5, .7, '', '', '<p:>', ['<p:>'])]
NON_WORD = [(.5, .7, '<#tag_x.>', '<#tag_x.>', '<p:>', ['<p:>'])]
ENG = [(0, .2, '', '', '<p:>', ['<p:>']),
    (.2, .5, 'her', 'h @`', 'h @`', ['h', '@`'])]


def write_textgrid(path, words):
    end = words[-1][1]
    tiers = {n: IntervalTier(n, 0, end) for n in
        ('ORT-MAU', 'KAN-MAU', 'KAS-MAU', 'MAU', 'MAS')}
    for start, stop, ort, kan, mas, phones in words:
        tiers['ORT-MAU'].add(start, stop, ort)
        tiers['KAN-MAU'].add(start, stop, kan)
        tiers['KAS-MAU'].add(start, stop, kan)
        tiers['MAS'].add(start, stop, mas)
        step = (stop - start) / len(phones)
        for i, phone in enumerate(phones):
            tiers['MAU'].add(round(start + i * step, 6),
                round(start + (i + 1) * step, 6), phone)
    tg = TextGrid(maxTime=end)
    for tier in tiers.values(): tg.append(tier)
    with open(path, 'w') as f: tg.write(f)


def prepared(folder, iso, stems_words, client_id='spk', variety=None):
    speakers = [{'name': client_id, 'dataset': 'common_voice',
        'gender': 'female', 'age': 25, 'language': iso, 'region': '',
        'dialect': ''}]
    audios, clips = [], []
    for stem, words in stems_words:
        tg = folder / f'{stem}.TextGrid'
        write_textgrid(tg, words)
        audio = str(folder / f'{stem}.flac')
        audios.append({'filename': audio, 'sample_rate': 16000,
            'n_channels': 1, 'duration': 700, 'dataset': 'common_voice',
            'language': iso, 'dialect': ''})
        clips.append({'stem': stem, 'client_id': client_id, 'sentence': '',
            'audio_filename': audio, 'textgrid_filename': str(tg),
            'maus_variety': variety or iso})
    return {'speakers': speakers, 'audios': audios, 'clips': clips}


class TestRelabel(unittest.TestCase):
    def setUp(self):
        self.folder = Path(tempfile.mkdtemp())

    def tearDown(self):
        shutil.rmtree(self.folder, ignore_errors=True)

    def load(self, words):
        path = self.folder / 'x.TextGrid'
        write_textgrid(path, words)
        tg = TextGrid.fromFile(str(path))
        return {t.name: [i.mark for i in t] for t in
            m.relabel_textgrid(tg, 'nld').tiers}

    def test_relabel(self):
        tiers = self.load(NLD)
        self.assertEqual(tiers['MAU'], ['(...)', 'd', 'ɑ', 't', '(...)'])
        self.assertEqual(tiers['MAS'], ['<p:>', 'd ɑ t', '<p:>'])
        self.assertEqual(tiers['KAN-MAU'], ['', 'd ɑ t', ''])
        self.assertEqual(tiers['ORT-MAU'], ['', 'dat', ''])

    def test_non_word_is_blanked(self):
        tiers = self.load(NLD[:2] + NON_WORD)
        self.assertEqual(tiers['ORT-MAU'][-2:], ['dat', ''])
        self.assertEqual(tiers['KAN-MAU'][-2:], ['d ɑ t', ''])
        self.assertEqual(tiers['MAU'][-1], '(...)')

    def test_unknown_symbol_raises(self):
        with self.assertRaises(ValueError):
            self.load([(0, .3, 'x', 'Q9', 'Q9', ['Q9'])])

    def test_sequence_symbol_raises(self):
        '''a:i maps to two phones (aː j); the loader does not split it.'''
        with self.assertRaisesRegex(ValueError, 'several phones'):
            self.load([(0, .3, 'x', 'a:i', 'a:i', ['a:i'])])

    def test_01_table_for_hun(self):
        self.assertIn('d_j', m.maus_mapping('hun'))


class TestLoad(unittest.TestCase):
    def setUp(self):
        self.folder = Path(tempfile.mkdtemp())
        with redirect_stdout(io.StringIO()):
            self.store = Store(path=self.folder / 'lmdb')

    def tearDown(self):
        with redirect_stdout(io.StringIO()):
            self.store.close()
        shutil.rmtree(self.folder, ignore_errors=True)

    def load(self, data, iso, chunk_size=1):
        with redirect_stdout(io.StringIO()):
            return m.load_prepared(data, iso, self.store,
                chunk_size=chunk_size)

    def phones(self):
        return sorted((p.label, p.position) for p in self.store.phones.all())

    def test_load_ipa_labels_and_positions(self):
        data = prepared(self.folder, 'nld', [('c1', NLD), ('c2', NLD)])
        report = self.load(data, 'nld')
        self.assertEqual((report['n_loaded'], report['errors']), (2, []))
        self.assertEqual(len(list(self.store.phrases.all())), 2)
        self.assertEqual(self.phones(), sorted(
            [('d', 'onset'), ('ɑ', 'nucleus'), ('t', 'coda')] * 2))
        audio = self.store.audios.get(filename=data['audios'][0]['filename'])
        speaker = self.store.speakers.get(name='spk', dataset='common_voice')
        self.assertEqual(audio.language, 'nld')
        self.assertEqual(sorted(a.filename for a in speaker.audios),
            sorted(a['filename'] for a in data['audios']))

    def test_non_word_is_skipped(self):
        data = prepared(self.folder, 'nld', [('c1', NLD[:2] + NON_WORD)])
        report = self.load(data, 'nld')
        self.assertEqual((report['n_loaded'], report['errors']), (1, []))
        self.assertEqual([w.label for w in self.store.words.all()], ['dat'])

    def test_language_table_used(self):
        '''ɚ is a vowel only in the English table.'''
        data = prepared(self.folder, 'eng', [('e1', ENG)], variety='eng-US')
        self.load(data, 'eng')
        self.assertEqual(self.phones(), [('h', 'onset'), ('ɚ', 'nucleus')])

    def test_variety_table_used(self):
        '''The clip's WebMAUS model decides the table: US 3` is not a
        label of the GB model, so the GB clip fails.'''
        words = [(0, .3, 'her', 'h 3`', 'h 3`', ['h', '3`'])]
        us = prepared(self.folder, 'eng', [('u1', words)], variety='eng-US')
        self.assertEqual(self.load(us, 'eng')['errors'], [])
        gb = prepared(self.folder, 'eng', [('g1', words)], variety='eng-GB')
        errors = self.load(gb, 'eng')['errors']
        self.assertEqual(len(errors), 1)
        self.assertIn('3`', errors[0]['error'])

    def test_rerun_skips(self):
        data = prepared(self.folder, 'nld', [('c1', NLD)])
        self.load(data, 'nld')
        report = self.load(data, 'nld')
        self.assertEqual((report['n_loaded'], report['n_skipped']), (0, 1))
        self.assertEqual(len(list(self.store.audios.all())), 1)
        self.assertEqual(len(list(self.store.phrases.all())), 1)

    def test_audio_without_phrase_is_reused(self):
        '''An audio saved before a crash, without its phrase, is reused.'''
        data = prepared(self.folder, 'nld', [('c1', NLD)])
        from phraser import models
        with redirect_stdout(io.StringIO()):
            self.store.save_many([models.Audio(**data['audios'][0],
                store=self.store)])
        report = self.load(data, 'nld')
        self.assertEqual(report['n_loaded'], 1)
        self.assertEqual(len(list(self.store.audios.all())), 1)
        self.assertEqual(len(list(self.store.phrases.all())), 1)

    def reopen(self):
        with redirect_stdout(io.StringIO()):
            self.store.close()
            self.store = Store(path=self.folder / 'lmdb')

    def test_resume_after_stop_before_segment_commit(self):
        '''Audio and links are committed, the segments are not: the rerun
        loads the clip and its words are found through the label index.'''
        data = prepared(self.folder, 'nld', [('c1', NLD)])
        save_many = self.store.save_many
        def stop_at_segments(objs, *args, **kwargs):
            objs = list(objs)
            if any(o.object_type == 'Phrase' for o in objs):
                raise RuntimeError('stopped')
            return save_many(objs, *args, **kwargs)
        with mock.patch.object(self.store, 'save_many', stop_at_segments):
            with self.assertRaises(RuntimeError): self.load(data, 'nld')
        self.reopen()
        self.assertEqual(len(list(self.store.audios.all())), 1)
        report = self.load(data, 'nld')
        self.assertEqual((report['n_loaded'], report['n_skipped']), (1, 0))
        self.assertEqual(len(self.store.label_to_instances('dat', 'Word')), 1)

    def test_resume_after_stop_right_after_segment_commit(self):
        '''The segments and their label index are committed together: the
        rerun skips the clip and its words are found through the index.'''
        data = prepared(self.folder, 'nld', [('c1', NLD)])
        stop = mock.patch.object(self.store, 'clear_cache',
            side_effect=RuntimeError('stopped'))
        with stop, self.assertRaises(RuntimeError): self.load(data, 'nld')
        self.reopen()
        report = self.load(data, 'nld')
        self.assertEqual((report['n_loaded'], report['n_skipped']), (0, 1))
        self.assertEqual(len(self.store.label_to_instances('dat', 'Word')), 1)

    def test_estimate_reports_raw_and_compacted_size(self):
        data = prepared(self.folder, 'nld', [('c1', NLD), ('c2', NLD)])
        with mock.patch.object(m.prepare_module, 'prepare',
                return_value=data), redirect_stdout(io.StringIO()):
            estimate = m.estimate_store_size('nld', n_clips=2)
        self.assertEqual((estimate['n_sample'], estimate['n_total']), (2, 2))
        self.assertEqual(estimate['n_sample_speakers'], 1)
        self.assertGreater(estimate['compacted_bytes_per_clip'], 0)
        self.assertLessEqual(estimate['compacted_bytes_per_clip'],
            estimate['raw_bytes_per_clip'])

    def test_bad_clip_reported_and_not_saved(self):
        data = prepared(self.folder, 'nld', [('c1', NLD),
            ('bad', [(0, .3, 'x', 'Q9', 'Q9', ['Q9'])])])
        report = self.load(data, 'nld', chunk_size=10)
        self.assertEqual(report['n_loaded'], 1)
        self.assertEqual([e['stem'] for e in report['errors']], ['bad'])
        self.assertEqual(len(list(self.store.audios.all())), 1)



def write_syllabified(path, words):
    '''words: (start, end, ort, [syllable, ...]) with syllables as lists of
    MAUS phones; phones get equal time, MAS one interval per syllable.'''
    end = words[-1][1]
    tiers = {n: IntervalTier(n, 0, end) for n in
        ('ORT-MAU', 'KAN-MAU', 'KAS-MAU', 'MAU', 'MAS')}
    for start, stop, ort, syllables in words:
        phones = [p for s in syllables for p in s]
        kan = ' '.join(phones)
        for name, mark in (('ORT-MAU', ort), ('KAN-MAU', kan),
                ('KAS-MAU', kan)):
            tiers[name].add(start, stop, mark)
        step = (stop - start) / len(phones)
        i = 0
        for syllable in syllables:
            s0 = round(start + i * step, 6)
            for phone in syllable:
                tiers['MAU'].add(round(start + i * step, 6),
                    round(start + (i + 1) * step, 6), phone)
                i += 1
            tiers['MAS'].add(s0, round(start + i * step, 6),
                ' '.join(syllable))
    tg = TextGrid(maxTime=end)
    for tier in tiers.values(): tg.append(tier)
    with open(path, 'w') as f: tg.write(f)


class TestDutchSyllables(unittest.TestCase):
    def setUp(self):
        self.folder = Path(tempfile.mkdtemp())

    def tearDown(self):
        shutil.rmtree(self.folder, ignore_errors=True)

    def check(self, words):
        from phraser.corpora.common_voice import dutch_syllables
        path = self.folder / 'x.TextGrid'
        write_syllabified(path, words)
        tg = m.relabel_textgrid(TextGrid.fromFile(str(path)), 'nld')
        counts = dutch_syllables.check_and_correct(tg)
        mas = [i.mark for i in dict(zip(tg.getNames(), tg.tiers))['MAS']]
        return mas, counts

    def test_invalid_onset_corrected(self):
        mas, counts = self.check([(0, .5, 'zange',
            [['z', 'A'], ['N', '@']])])
        self.assertEqual(mas, ['z ɑ ŋ', 'ə'])
        self.assertEqual(counts, {'corrected': 1})

    def test_valid_split_kept(self):
        '''n ə s . x ɪ p is legal, so MAUS's compound split stays even
        though maximal onset would give n ə . s x ɪ p.'''
        mas, counts = self.check([(0, .5, 'nesschip',
            [['n', '@', 's'], ['x', 'I', 'p']])])
        self.assertEqual(mas, ['n ə s', 'x ɪ p'])
        self.assertEqual(counts, {'valid': 1})

    def test_no_vowel_kept(self):
        mas, counts = self.check([(0, .2, 'de', [['d']])])
        self.assertEqual(mas, ['d'])
        self.assertEqual(list(counts), ['kept: phone sequence has no '
            'nucleus'])

    def test_load_reports_counts_and_positions(self):
        path = self.folder / 'c1.TextGrid'
        write_syllabified(path, [(0, .5, 'zange',
            [['z', 'A'], ['N', '@']])])
        data = prepared(self.folder, 'nld', [])
        data['audios'] = [{'filename': str(self.folder / 'c1.flac'),
            'sample_rate': 16000, 'n_channels': 1, 'duration': 500,
            'dataset': 'common_voice', 'language': 'nld', 'dialect': ''}]
        data['clips'] = [{'stem': 'c1', 'client_id': 'spk', 'sentence': '',
            'audio_filename': str(self.folder / 'c1.flac'),
            'textgrid_filename': str(path), 'maus_variety': 'nld'}]
        with redirect_stdout(io.StringIO()):
            store = Store(path=self.folder / 'lmdb')
            report = m.load_prepared(data, 'nld', store)
        self.assertEqual(report['syllable_check'], {'corrected': 1})
        syllables = sorted(s.label for s in store.syllables.all())
        self.assertEqual(syllables, ['z ɑ ŋ', 'ə'])
        positions = {p.label: p.position for p in store.phones.all()}
        self.assertEqual(positions['ŋ'], 'coda')
        self.assertEqual(positions['z'], 'onset')
        with redirect_stdout(io.StringIO()): store.close()


if __name__ == '__main__':
    unittest.main()
