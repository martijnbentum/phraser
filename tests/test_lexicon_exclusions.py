'''Verify the complete-phones stage, exclude conditions and CGN labels.'''

from contextlib import redirect_stdout
import io
from pathlib import Path
import tempfile
import unittest

import phraser
from phraser.models import Audio, Phone, Phrase, Speaker, Syllable, Word
from phraser.sampling import cgn


class TestLexiconExclusions(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        with redirect_stdout(io.StringIO()):
            self.store = phraser.Store(path=self.directory.name)
        self.addCleanup(self.store.close)
        self.speaker = self.store.create(Speaker, name='a', dataset='test',
            gender='female', age=30, save=True)
        self.other = self.store.create(Speaker, name='b', dataset='test',
            gender='male', age=40, save=True)
        self.audio = self.store.create(Audio, filename='rec.wav',
            duration=100000, save=True)
        self.speaker.add_audio(self.audio)
        self.other.add_audio(self.audio)

    def identity(self, speaker):
        return {'audio_id': self.audio.identifier,
            'speaker_id': speaker.identifier, 'store': self.store}

    def make_word(self, label, start, end, speaker, phone_spans=None):
        '''A word with one syllable; phones cover the span unless given.'''
        identity = self.identity(speaker)
        if phone_spans is None:
            middle = (start + end) // 2
            phone_spans = [(start, middle), (middle, end)]
        word = Word(label, start, end, **identity)
        syllable = Syllable(label, start, end, **identity)
        phones = [Phone('a', a, b, **identity) for a, b in phone_spans]
        for segment in (word, syllable, *phones):
            segment.duration_outlier = 'within_range'
        syllable.add_children(phones)
        word.add_children([syllable])
        return word

    def make_phrase(self, words, speaker=None):
        speaker = speaker or self.speaker
        start = min(word.start for word in words)
        end = max(word.end for word in words)
        label = ' '.join(word.label for word in words)
        phrase = Phrase(label, start, end, **self.identity(speaker))
        phrase.duration_outlier = 'within_range'
        phrase.add_children(words)
        return phrase

    def save(self, phrases):
        self.store.save_phrase_trees(phrases)
        self.store.refresh_query_roots()

    def build(self, **kwargs):
        return phraser.build_word_lexicon(store=self.store, verbose=False,
            exclude_overlap=False, **kwargs)

    def stage(self, lexicon, condition):
        for stage in lexicon.report.stages:
            if stage.condition == condition: return stage
        raise AssertionError(f'no stage {condition!r}')

    def test_complete_phones_stage(self):
        s = self.speaker
        words = [self.make_word('heel', 0, 200, s),
            self.make_word('gat', 1000, 1200, s, [(1000, 1080), (1120, 1200)]),
            self.make_word('lang', 2000, 2200, s, [(2000, 2100), (2100, 2250)]),
            self.make_word('laat', 3000, 3200, s, [(3050, 3100), (3100, 3200)]),
            self.make_word('leeg', 4000, 4200, s, [])]
        self.save([self.make_phrase([word]) for word in words])
        lexicon = self.build(require_complete_phones=True)
        self.assertEqual(lexicon.labels, ['heel'])
        stage = self.stage(lexicon, 'Phones cover the span')
        self.assertEqual((stage.before, stage.after), (5, 1))
        without = self.build()
        self.assertEqual(without.labels, ['gat', 'heel', 'laat', 'lang',
            'leeg'])

    def test_exclude_stages_follow_built_in_stages_in_order(self):
        s = self.speaker
        words = [self.make_word('ja', 0, 200, s),
            self.make_word('uh', 200, 400, s),
            self.make_word('!nee', 400, 600, s)]
        self.save([self.make_phrase(words)])
        lexicon = self.build(exclude=cgn.word_exclusions())
        names = [stage.condition for stage in lexicon.report.stages]
        expected = ['Unusable label', 'Non-lexical label',
            'Touches an unreliable word']
        self.assertEqual(names[-3:], expected)
        self.assertEqual(lexicon.labels, ['ja'])
        self.assertEqual(self.stage(lexicon, 'Unusable label').after, 2)
        self.assertEqual(self.stage(lexicon, 'Non-lexical label').after, 1)
        stage = self.stage(lexicon, 'Touches an unreliable word')
        self.assertEqual((stage.before, stage.after), (1, 1))

    def test_neighbours_cross_phrases_and_use_unfiltered_words(self):
        s = self.speaker
        left = self.make_phrase([self.make_word('xxx', 0, 200, s)])
        right = self.make_phrase([self.make_word('boom', 200, 400, s),
            self.make_word('huis', 400, 600, s)])
        self.save([left, right])
        lexicon = self.build(exclude=cgn.word_exclusions())
        self.assertEqual(lexicon.labels, ['huis'])

    def test_touching_requires_no_gap_and_same_speaker(self):
        s, o = self.speaker, self.other
        words = [self.make_word('ggg', 0, 200, s),
            self.make_word('boom', 250, 450, s)]
        other = [self.make_word('xxx', 450, 650, o)]
        self.save([self.make_phrase(words), self.make_phrase(other, o)])
        lexicon = self.build(exclude=cgn.word_exclusions())
        self.assertEqual(lexicon.labels, ['boom'])

    def test_stream_edges_have_no_neighbours(self):
        self.save([self.make_phrase([self.make_word('boom', 0, 200,
            self.speaker)])])
        seen = []
        def condition(word, previous, next_word):
            seen.append((previous, next_word))
            return False
        lexicon = self.build(exclude={'Record': condition})
        self.assertEqual(lexicon.labels, ['boom'])
        self.assertEqual(seen, [(None, None)])

    def test_save_load_keeps_custom_stage_names(self):
        s = self.speaker
        self.save([self.make_phrase([self.make_word('boom', 0, 200, s),
            self.make_word('uh', 200, 400, s)])])
        lexicon = self.build(exclude=cgn.word_exclusions())
        path = Path(self.directory.name) / 'lexicon.pkl'
        lexicon.save(path)
        loaded = phraser.Lexicon.load(path)
        names = [stage.condition for stage in loaded.report.stages]
        self.assertIn('Non-lexical label', names)
        self.assertEqual(loaded.labels, ['boom'])
        self.assertEqual(loaded.sample(n_tokens=1).labels, ['boom'])


class TestCgnLabels(unittest.TestCase):
    def test_unusable_labels(self):
        unusable = ['!ja', '!ja ggg', 'd*a', 'tomorrow*v', 'dat is', '_',
            'xxx', 'Xxx', 'GGG', 'mond-', '-achtig']
        usable = ['ja', 'D66', "'t", "da's", 'uh', 'mm-hu', 'Nederland']
        for label in unusable:
            self.assertTrue(cgn.is_unusable_label(label), label)
        for label in usable:
            self.assertFalse(cgn.is_unusable_label(label), label)

    def test_non_lexical_labels(self):
        for label in ('uh', 'uhm', 'mm-hu', 'xxx', 'Xxx', 'ggg'):
            self.assertTrue(cgn.is_non_lexical_label(label), label)
        for label in ('ja', 'oh', "'t", 'Nederland'):
            self.assertFalse(cgn.is_non_lexical_label(label), label)

    def test_unreliable_labels(self):
        for label in ('!ja', '!ja ggg', 'xxx', 'Ggg', 'vij*a', 'huis*x'):
            self.assertTrue(cgn.is_unreliable_label(label), label)
        for label in ('ja', 'tomorrow*v', 'boer*d', 'uh', '_', 'mond-'):
            self.assertFalse(cgn.is_unreliable_label(label), label)


if __name__ == '__main__':
    unittest.main()
