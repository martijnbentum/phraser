from pathlib import Path
import tempfile
import unittest

from phraser import Audio, Phone, Phrase, Speaker, Store, Syllable, Word
from phraser import audit_store, copy_audio_materials, make_markers
from phraser.storage import key_helper, struct_value


class CopyMaterialsTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.source = Store(path=self.root / 'source')
        self.addCleanup(self.source.close)
        self.speaker = self.source.create(Speaker, name='shared',
            dataset='test', gender='female', age=37, save=True)
        self.other = self.source.create(Speaker, name='other',
            dataset='test', save=True)
        self.audios = []
        self.phrases = []
        for index in range(3):
            speaker = self.other if index == 2 else self.speaker
            audio = self.source.create(Audio, filename=f'/audio/{index}.wav',
                duration=1000, language='Dutch', save=True)
            phrase = self.make_phrase(audio, speaker, 0)
            self.audios.append(audio)
            self.phrases.append(phrase)
        make_markers([dict(label='old sample', start=0, end=100,
            audio=self.audios[0], phrase=self.phrases[0])], self.source,
            save=True)
        self.destination = self.root / 'goal'

    def make_phrase(self, audio, speaker, start, second_phone='n'):
        identity = dict(audio_id=audio.identifier,
            speaker_id=speaker.identifier)
        phrase = Phrase('phrase', start, start + 200, **identity)
        word = Word('word', start, start + 200, **identity)
        syllable = Syllable('syllable', start, start + 200, **identity)
        phrase.add_child(word)
        word.add_child(syllable)
        for offset, label in ((0, 'a'), (100, second_phone)):
            syllable.add_child(Phone(label, start + offset,
                start + offset + 100, **identity))
        self.source.save_many(phrase.items)
        speaker.add_audio(audio)
        return phrase

    def copy(self, keys=None):
        if keys is None: keys = [audio.key for audio in self.audios[:2]]
        goal = copy_audio_materials(keys, self.destination, self.source)
        self.addCleanup(goal.close)
        return goal

    def test_subset_preserves_keys_metadata_and_excludes_markers(self):
        expected = {self.speaker.key}
        for audio, phrase in zip(self.audios[:2], self.phrases[:2]):
            expected.add(audio.key)
            expected.update(item.key for item in phrase.items)
        goal = self.copy()
        self.assertEqual(set(goal.all_keys()), expected)
        for key in expected:
            self.assertEqual(goal.DB.load(key), self.source.DB.load(key))
        self.assertEqual(list(goal.markers.all()), [])
        self.assertEqual(len(list(goal.speakers.all())), 1)
        self.assertEqual(len(goal.label_to_instances('word', 'Word')), 2)
        self.assertEqual(len(list(goal.audios.all())), 2)

    def test_reopened_hierarchy_works_after_source_is_closed(self):
        source_word = self.phrases[0].words[0]
        source_word.audio
        source_word.speaker
        source_word.phrase
        source_word.phones
        goal = self.copy()
        self.assertIs(source_word.store, self.source)
        self.assertIs(source_word.audio.store, self.source)
        key = source_word.key
        expected_phones = [phone.key for phone in source_word.phones]
        goal.close()
        self.source.close()
        reopened = Store(path=self.destination)
        self.addCleanup(reopened.close)
        word = reopened.load(key)
        self.assertIs(word.store, reopened)
        self.assertIs(word.audio.store, reopened)
        self.assertIs(word.speaker.store, reopened)
        self.assertIs(word.phrase.store, reopened)
        self.assertEqual([phone.key for phone in word.phones], expected_phones)
        self.assertEqual(word.audio.filename, '/audio/0.wav')
        self.assertEqual(word.speaker.name, 'shared')
        self.assertEqual(word.speaker.age, 37)
        self.assertEqual([item.key for item in word.phrase.words], [key])

    def test_copy_does_not_change_source_records_or_cached_objects(self):
        keys = self.source.all_keys()
        values = self.source.DB.load_many(keys)
        source_word = self.source.load(self.phrases[0].words[0].key)
        cache = dict(self.source._cache)
        self.copy()
        self.assertEqual(self.source.all_keys(), keys)
        self.assertEqual(self.source.DB.load_many(keys), values)
        self.assertEqual(self.source._cache, cache)
        self.assertTrue(self.source.is_open())
        self.assertIs(source_word.store, self.source)

    def test_all_speakers_of_selected_recording_are_copied(self):
        phrase = self.make_phrase(self.audios[0], self.other, 400)
        goal = self.copy([self.audios[0].key])
        self.assertEqual({s.key for s in goal.speakers.all()},
            {self.speaker.key, self.other.key})
        self.assertEqual(goal.load(phrase.key).speaker.key, self.other.key)
        self.assertEqual(len(list(goal.audios.all())), 1)

    def test_source_links_preserve_reopened_speaker_navigation(self):
        self.make_phrase(self.audios[2], self.speaker, 400)
        source_links = set(self.source.DB.all_links())
        goal = self.copy()
        goal.close()
        reopened = Store(path=self.destination)
        self.addCleanup(reopened.close)
        speaker = reopened.load(self.speaker.key)
        expected = {audio.key for audio in self.audios[:2]}
        self.assertEqual({audio.key for audio in speaker.audios}, expected)
        expected = {phrase.key for phrase in self.phrases[:2]}
        self.assertEqual({phrase.key for phrase in speaker.phrases}, expected)
        expected = {phrase.words[0].key for phrase in self.phrases[:2]}
        self.assertEqual({word.key for word in speaker.words}, expected)
        self.assertEqual(len(list(reopened.DB.all_links())), 2)
        report = audit_store(reopened, checks=['speaker_audio_links'],
            save=False)
        self.assertEqual(report.n_errors, 0)
        self.assertEqual(set(self.source.DB.all_links()), source_links)

    def test_missing_source_link_is_not_created(self):
        audio = self.audios[0]
        self.source.DB.delete_speaker_audio_link(self.speaker, audio)
        goal = self.copy()
        expected = key_helper.speaker_audio_link(self.speaker, self.audios[1])
        self.assertEqual(set(goal.DB.all_links()), {expected})
        self.assertEqual(goal.load(self.phrases[0].key).speaker.key,
            self.speaker.key)

    def test_duplicate_audio_keys_are_copied_once(self):
        goal = self.copy([self.audios[0].key] * 2)
        self.assertEqual(len(list(goal.audios.all())), 1)
        self.assertEqual(len(list(goal.words.all())), 1)

    def test_missing_or_non_audio_keys_do_not_create_destination(self):
        missing = key_helper.pack_audio_key(b'missing!')
        for keys, error in (([missing], KeyError),
            ([self.phrases[0].key], ValueError)):
            with self.subTest(keys=keys), self.assertRaises(error):
                self.copy(keys)
            self.assertFalse(self.destination.exists())

    def test_nonempty_and_source_destinations_are_rejected(self):
        with self.assertRaises(ValueError):
            copy_audio_materials([], self.source.path, self.source)
        self.destination.mkdir()
        unrelated = self.destination / 'keep.txt'
        unrelated.write_text('unchanged')
        with self.assertRaises(FileExistsError): self.copy()
        self.assertEqual(unrelated.read_text(), 'unchanged')

    def test_label_index_matches_copied_segment_rows(self):
        self.make_phrase(self.audios[0], self.speaker, 400, second_phone='')
        goal = self.copy()
        expected = set()
        for key in goal.all_keys():
            if len(key) != key_helper.SEGMENT_LEN: continue
            object_type = key_helper.key_to_object_type(key)
            fields = struct_value.unpack_instance(object_type,
                goal.DB.load(key))
            expected.add(key_helper.label_to_label_index_key(
                fields['label'], object_type, key))
        self.assertIn('', {phone.label for phone in goal.phones.all()})
        self.assertEqual(set(goal.DB.all_keys('label_segment')), expected)
        self.assertEqual(len(goal.label_to_instances('', 'Phone')), 1)

    def test_returned_store_flushes_each_commit(self):
        goal = self.copy()
        self.assertTrue(goal.DB.env.flags()['sync'])

    def test_missing_speaker_row_removes_destination(self):
        self.source.DB.delete(self.other.key)
        with self.assertRaises(KeyError):
            self.copy([self.audios[2].key])
        self.assertFalse(self.destination.exists())


if __name__ == '__main__':
    unittest.main()
