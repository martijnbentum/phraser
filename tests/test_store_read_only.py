'''Verify opening an existing store read-only.'''

from contextlib import redirect_stdout
import io
import tempfile
import unittest

import lmdb

import phraser
from phraser.models import Audio, Phrase, Speaker, Word


class TestReadOnlyStore(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = self.directory.name
        with redirect_stdout(io.StringIO()):
            store = phraser.Store(path=self.path)
        speaker = store.create(Speaker, name='a', dataset='test', save=True)
        audio = store.create(Audio, filename='a.wav', duration=1000,
            save=True)
        speaker.add_audio(audio)
        identity = {'audio_id': audio.identifier,
            'speaker_id': speaker.identifier, 'store': store}
        phrase = Phrase('boom', 0, 200, **identity)
        phrase.add_children([Word('boom', 0, 200, **identity)])
        store.save_phrase_trees([phrase])
        self.word_key = phrase.words[0].key
        store.close()

    def open(self):
        with redirect_stdout(io.StringIO()):
            store = phraser.Store(path=self.path, read_only=True)
        self.addCleanup(store.close)
        return store

    def test_reads_objects_and_queries(self):
        store = self.open()
        self.assertEqual(store.load(self.word_key).label, 'boom')
        self.assertEqual([w.label for w in store.words.all()], ['boom'])
        self.assertEqual(len(store.audios.all()), 1)

    def test_writes_raise(self):
        store = self.open()
        word = store.load(self.word_key)
        word.label = 'huis'
        with self.assertRaises(lmdb.ReadonlyError): word.save()

    def test_no_lock_file_is_needed(self):
        import os
        os.remove(os.path.join(self.path, 'lock.mdb'))
        store = self.open()
        self.assertEqual(store.load(self.word_key).label, 'boom')


if __name__ == '__main__':
    unittest.main()
