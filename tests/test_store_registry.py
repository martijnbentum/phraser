'''One Store per path per process: Store(path), close and prepare_queries.'''

import io
import os
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

from phraser import Audio, Store, close_stores
from phraser.storage import store as store_module


def quiet(function, *args, **kwargs):
    with redirect_stdout(io.StringIO()):
        return function(*args, **kwargs)


class TestStoreRegistry(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.path = self.root / 'store'

    def test_store_returns_the_open_store_for_equivalent_paths(self):
        store = quiet(Store, self.path)
        self.assertIs(quiet(Store, self.path), store)
        self.assertIs(quiet(Store, self.path / '.'), store)
        self.assertIs(quiet(Store, str(self.path)), store)
        cwd = os.getcwd()
        self.addCleanup(os.chdir, cwd)
        os.chdir(self.root)
        self.assertIs(quiet(Store, 'store'), store)

    def test_reused_store_keeps_its_cache(self):
        store = quiet(Store, self.path)
        audio = store.create(Audio, filename='a.wav', duration=10, save=True)
        loaded = store.load(audio.key)
        self.assertIs(quiet(Store, self.path).load(audio.key), loaded)

    def test_reuse_does_not_reinitialize_the_store(self):
        store = quiet(Store, self.path)
        store.verbose = True
        cache = store._cache
        self.assertIs(quiet(Store, self.path), store)
        self.assertIs(store._cache, cache)
        self.assertTrue(store.verbose)

    def test_different_paths_get_different_stores(self):
        first = quiet(Store, self.root / 'first')
        second = quiet(Store, self.root / 'second')
        self.assertIsNot(first, second)

    def test_close_removes_the_store_and_store_opens_a_new_one(self):
        store = quiet(Store, self.path)
        store.close()
        self.assertNotIn(store._path_key, store_module._OPEN_STORES)
        again = quiet(Store, self.path)
        self.assertIsNot(again, store)
        self.assertTrue(again.is_open())
        self.assertFalse(store.is_open())

    def test_close_stores_closes_every_open_store(self):
        first = quiet(Store, self.root / 'first')
        second = quiet(Store, self.root / 'second')
        close_stores()
        self.assertFalse(first.is_open())
        self.assertFalse(second.is_open())
        self.assertEqual(store_module._OPEN_STORES, {})

    def test_reopen_registers_again_and_refuses_a_taken_path(self):
        store = quiet(Store, self.path)
        store.close()
        store.open()
        self.assertIs(quiet(Store, self.path), store)
        store.close()
        other = quiet(Store, self.path)
        with self.assertRaisesRegex(ValueError, 'another store is open'):
            store.open()
        self.assertIs(quiet(Store, self.path), other)

    def test_reopen_after_chdir_opens_the_registered_database(self):
        cwd = os.getcwd()
        self.addCleanup(os.chdir, cwd)
        os.chdir(self.root)
        store = quiet(Store, 'store')
        audio = store.create(Audio, filename='a.wav', duration=10, save=True)
        store.close()
        elsewhere = self.root / 'elsewhere'
        elsewhere.mkdir()
        os.chdir(elsewhere)
        store.open()
        self.assertEqual(Path(store.DB.path), self.path.resolve())
        self.assertEqual(store.load(audio.key).filename, 'a.wav')
        self.assertFalse((elsewhere / 'store').exists())

    def test_failed_open_leaves_the_path_free(self):
        failing = patch.object(Store, '_register_default_classes',
            side_effect=RuntimeError('boom'))
        with failing, self.assertRaises(RuntimeError):
            quiet(Store, self.path)
        self.assertEqual(store_module._OPEN_STORES, {})
        self.assertTrue(quiet(Store, self.path).is_open())


class TestPrepareQueries(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / 'store'

    def test_default_open_loads_key_lists(self):
        store = quiet(Store, self.path)
        self.assertTrue(hasattr(store, '_rank_to_keys_dict'))

    def test_unprepared_open_loads_key_lists_on_first_query(self):
        store = quiet(Store, self.path, prepare_queries=False)
        self.assertFalse(hasattr(store, '_rank_to_keys_dict'))
        self.assertEqual(len(store.phones), 0)
        self.assertTrue(hasattr(store, '_rank_to_keys_dict'))

    def test_prepared_request_prepares_an_unprepared_open_store(self):
        store = quiet(Store, self.path, prepare_queries=False)
        self.assertIs(quiet(Store, self.path), store)
        self.assertTrue(hasattr(store, '_rank_to_keys_dict'))

    def test_unprepared_request_keeps_prepared_store_and_scans_once(self):
        store = quiet(Store, self.path)
        scan = store.DB.rank_to_keys_dict
        with patch.object(store.DB, 'rank_to_keys_dict', wraps=scan) as read:
            self.assertIs(quiet(Store, self.path,
                prepare_queries=False), store)
            self.assertIs(quiet(Store, self.path), store)
        read.assert_not_called()
