'''Object building and garbage collection handling in Store loading.'''

import gc
import io
import unittest
import weakref
from contextlib import redirect_stdout
from unittest.mock import patch

from test_repairs import RepairCase

from phraser import Store
from phraser.models import Phone
from phraser.storage import key_helper, store as store_module, struct_value


def old_style_fields(key, value):
    '''Fields in the order the former dict path wrote them to __dict__.'''
    info = key_helper.key_to_info(key)
    data = struct_value.unpack_instance(info['object_type'], value)
    data.update(info)
    return list(data.items())


class Plain:
    pass


class WithProperty:
    @property
    def label(self):
        return 'from property'


class WithSetattr:
    def __setattr__(self, name, value):
        raise AssertionError('__setattr__ must not be called')


class TestBuilder(unittest.TestCase):
    def build(self, cls, names, values):
        obj = cls.__new__(cls)
        with patch.object(struct_value, 'field_names', return_value=()):
            builder = store_module._make_builder(cls, 'Phone', names)
        builder(obj, *values)
        return obj

    def test_plain_class_gets_attribute_stores(self):
        obj = self.build(Plain, ('label', 'start'), ('a', 10))
        self.assertEqual(obj.__dict__, {'label': 'a', 'start': 10})

    def test_data_descriptor_field_is_written_to_dict(self):
        obj = self.build(WithProperty, ('label',), ('a',))
        self.assertEqual(obj.__dict__, {'label': 'a'})
        self.assertEqual(obj.label, 'from property')

    def test_class_with_setattr_bypasses_it(self):
        obj = self.build(WithSetattr, ('label',), ('a',))
        self.assertEqual(obj.__dict__, {'label': 'a'})

    def test_keyword_field_name_is_written_to_dict(self):
        obj = self.build(Plain, ('class', 'label'), ('c', 'a'))
        self.assertEqual(obj.__dict__, {'class': 'c', 'label': 'a'})

    def test_duplicate_names_keep_first_position_and_last_value(self):
        obj = self.build(Plain, ('start', 'label', 'start'), (1, 'a', 2))
        self.assertEqual(list(obj.__dict__.items()),
            [('start', 2), ('label', 'a')])


class TestLoadedFields(RepairCase):
    def test_loaded_fields_match_former_dict_path(self):
        phrase, word, syllable, phone = self.tree()
        objs = [self.audio, self.speaker, phrase, word, syllable, phone]
        keys = [obj.key for obj in objs]
        self.store.close()
        with redirect_stdout(io.StringIO()):
            self.store = Store(self.root / 'store')
        values = self.store.DB.load_many(keys=keys)
        loaded = self.store.load_many(keys)
        for key, value, obj in zip(keys, values, loaded):
            expected = old_style_fields(key, value)
            self.assertEqual(list(obj.__dict__.items())[:len(expected)],
                expected)

    def test_preloaded_fields_match_former_dict_path(self):
        self.tree()
        self.store.close()
        with redirect_stdout(io.StringIO()):
            self.store = Store(self.root / 'store')
        rank = key_helper.CLASS_RANK_MAP['Phone']
        keys = self.store.rank_to_keys_dict()[rank]
        self.assertEqual(len(keys), 2)
        self.store.preload_class_instances(Phone)
        values = self.store.DB.load_many(keys=keys)
        for key, value in zip(keys, values):
            obj = self.store._cache[key]
            self.assertIs(obj._store, self.store)
            expected = old_style_fields(key, value)
            self.assertEqual(list(obj.__dict__.items())[:len(expected)],
                expected)
        self.assertEqual(self.store.load_counter['Phone'], 2)


class TestGarbageCollection(RepairCase):
    def setUp(self):
        super().setUp()
        self.addCleanup(gc.enable)
        self.addCleanup(gc.unfreeze)
        self.keys = [obj.key for obj in self.tree()]
        patcher = patch.object(store_module, '_GC_PAUSE_MIN', 1)
        patcher.start()
        self.addCleanup(patcher.stop)

    def fresh_store(self):
        self.store.close()
        with redirect_stdout(io.StringIO()):
            self.store = Store(self.root / 'store')

    def test_large_load_freezes_and_close_unfreezes(self):
        self.fresh_store()
        self.store.load_many(self.keys)
        self.assertTrue(gc.isenabled())
        self.assertGreater(gc.get_freeze_count(), 0)
        self.store.close()
        self.assertEqual(gc.get_freeze_count(), 0)

    def test_large_preload_freezes_and_close_unfreezes(self):
        self.fresh_store()
        self.store.preload_class_instances(Phone)
        self.assertTrue(gc.isenabled())
        self.assertGreater(gc.get_freeze_count(), 0)
        self.store.close()
        self.assertEqual(gc.get_freeze_count(), 0)

    def test_small_load_does_not_freeze(self):
        self.fresh_store()
        with patch.object(store_module, '_GC_PAUSE_MIN', 100):
            self.store.load_many(self.keys)
        self.assertEqual(gc.get_freeze_count(), 0)

    def test_disabled_gc_stays_disabled(self):
        self.fresh_store()
        gc.disable()
        self.store.load_many(self.keys)
        self.assertFalse(gc.isenabled())

    def test_failed_load_reenables_gc(self):
        self.fresh_store()
        missing = self.keys[-1][:-1] + b'\xff'
        with self.assertRaises(KeyError):
            self.store.load_many(self.keys + [missing])
        self.assertTrue(gc.isenabled())

    def test_new_store_frees_store_dropped_without_close(self):
        self.fresh_store()
        self.store.load_many(self.keys)
        dropped = weakref.ref(self.store)
        db = self.store.DB
        self.store = None
        self.assertIsNotNone(dropped())
        with redirect_stdout(io.StringIO()):
            self.store = Store(self.root / 'store')
        self.assertIsNone(dropped())
        self.assertEqual(gc.get_freeze_count(), 0)
        self.assertIsNone(db.env)
