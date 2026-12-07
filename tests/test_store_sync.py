'''Store(sync=False): commits skip the disk flush; close flushes once.'''

import io
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import Mock

from phraser import Audio, Store


def quiet(function, *args, **kwargs):
    with redirect_stdout(io.StringIO()):
        return function(*args, **kwargs)


class TestStoreSync(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / 'store'

    def test_default_store_syncs_each_commit(self):
        store = quiet(Store, self.path)
        self.addCleanup(store.close)
        self.assertTrue(store.DB.env.flags()['sync'])

    def test_unsynced_store_keeps_data_after_reopening(self):
        store = quiet(Store, self.path, sync=False)
        self.assertFalse(store.DB.env.flags()['sync'])
        audio = store.create(Audio, filename='a.wav', duration=10, save=True)
        key = audio.key
        store.close()
        store = quiet(Store, self.path)
        self.addCleanup(store.close)
        self.assertTrue(store.DB.env.flags()['sync'])
        self.assertEqual(store.load(key).filename, 'a.wav')

    def test_close_flushes_an_unsynced_store(self):
        store = quiet(Store, self.path, sync=False)
        env = store.DB.env = Mock(wraps=store.DB.env)
        store.close()
        env.sync.assert_called_once_with(True)
        env.close.assert_called_once_with()

    def test_clear_cache_keeps_the_store_open(self):
        store = quiet(Store, self.path)
        self.addCleanup(store.close)
        audio = store.create(Audio, filename='a.wav', duration=10, save=True)
        store.clear_cache()
        self.assertTrue(store.is_open())
        self.assertIsNone(store.get_cached(audio.key))
        self.assertEqual(store.load(audio.key).filename, 'a.wav')


if __name__ == '__main__':
    unittest.main()
