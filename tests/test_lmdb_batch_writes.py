from contextlib import redirect_stdout
import io
from pathlib import Path
import tempfile
import unittest
from unittest import mock

import lmdb

from phraser import Audio, Phrase, Speaker, Store
from phraser.storage.lmdb_helper import DB


class TestLmdbBatchWrites(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.database = DB(path=self.directory.name)
        self.addCleanup(self.database.close)

    def test_late_collision_aborts_the_complete_transaction(self):
        self.database.write(b'existing', b'old')
        keys = [b'new', b'existing']
        values = [b'value', b'changed']

        with self.assertRaisesRegex(KeyError, 'At least one key'):
            self.database.write_many(keys, values)

        new_value = self.database.load(b'new')
        existing_value = self.database.load(b'existing')
        self.assertIsNone(new_value)
        self.assertEqual(existing_value, b'old')

    def test_check_any_key_exist_does_not_scan_all_database_keys(self):
        self.database.write(b'existing', b'value')
        with mock.patch.object(self.database, 'all_keys') as all_keys:
            existing = self.database.check_any_key_exist([b'existing'])
            missing = self.database.check_any_key_exist([b'missing'])
        all_keys.assert_not_called()
        self.assertTrue(existing)
        self.assertFalse(missing)

    def test_insert_many_failure_in_labels_writes_nothing(self):
        with self.assertRaises(lmdb.Error):
            self.database.insert_many([b'new'], [b'value'], [b'label', b''])
        self.assertIsNone(self.database.load(b'new'))
        self.assertIsNone(self.database.load(b'label',
            db_name='label_segment'))

    def test_insert_many_existing_key_writes_nothing(self):
        self.database.write(b'existing', b'old')
        with self.assertRaises(KeyError):
            self.database.insert_many([b'new', b'existing'],
                [b'value', b'changed'], [b'label'])
        self.assertIsNone(self.database.load(b'new'))
        self.assertEqual(self.database.load(b'existing'), b'old')
        self.assertIsNone(self.database.load(b'label',
            db_name='label_segment'))


class TestStoreSaveTransaction(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.store = Store(path=Path(directory.name) / 'store')
        self.addCleanup(self.store.close)
        self.audio = self.store.create(Audio, filename='/a.wav',
            duration=1000, save=True)
        self.speaker = self.store.create(Speaker, name='speaker',
            dataset='test', save=True)

    def make_phrase(self, label='phrase', start=0):
        return Phrase(label, start, start + 500,
            audio_id=self.audio.identifier,
            speaker_id=self.speaker.identifier)

    def label_count(self):
        return len(self.store.DB.all_keys('label_segment'))

    def test_failed_label_write_leaves_no_rows_and_no_bookkeeping(self):
        phrase = self.make_phrase()
        count = self.store.save_counter['Phrase']
        bad_label_keys = mock.patch('phraser.storage.store.'
            'items_to_label_index_keys', return_value=[b'label', b''])
        with bad_label_keys, self.assertRaises(lmdb.Error):
            self.store.save(phrase)
        self.assertFalse(self.store.DB.key_exists(phrase.key))
        self.assertEqual(self.label_count(), 0)
        self.assertEqual(self.store.save_counter['Phrase'], count)
        self.assertIsNone(self.store.get_cached(phrase.key))

    def test_save_writes_row_and_label_together(self):
        phrase = self.make_phrase()
        self.store.save(phrase)
        self.assertTrue(self.store.DB.key_exists(phrase.key))
        found = self.store.label_to_instances('phrase', 'Phrase')
        self.assertEqual([item.key for item in found], [phrase.key])

    def test_fail_gracefully_on_existing_key_writes_nothing(self):
        phrase = self.make_phrase()
        self.store.save(phrase)
        with redirect_stdout(io.StringIO()):
            self.store.save_many([self.make_phrase('other', 600), phrase],
                fail_gracefully=True)
        self.assertEqual(self.label_count(), 1)
        self.assertEqual(self.store.label_to_instances('other', 'Phrase'), [])


if __name__ == '__main__':
    unittest.main()
