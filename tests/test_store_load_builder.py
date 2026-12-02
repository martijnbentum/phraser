'''Object loading and garbage collection handling in Store loading.'''

import gc
import io
import unittest
import weakref
from contextlib import redirect_stdout
from unittest.mock import patch

from test_repairs import RepairCase

from phraser import Store, close_stores
from phraser.errors import ClosedStoreError
from phraser.models import Audio, Phone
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
        self.__dict__.setdefault('_set_names', []).append(name)
        object.__setattr__(self, name, value)


SPEAKER = b'speaker1'


def phone_value(label='a', tail=b''):
    '''A stored Phone record with the given label.'''
    fixed_struct, _, _ = struct_value.record_layout('Phone')
    fixed = fixed_struct.pack(1, 0, 0, 0, 20, 10, 10, SPEAKER, b'p' * 8,
        b'q' * 8)
    label = label.encode('utf-8')
    return fixed + bytes([len(label)]) + label + tail


def load(cls, key_names, key_values, value=None):
    if value is None: value = phone_value()
    loader = store_module._make_loader(cls, 'Phone', key_names)
    return loader(value, b'key', *key_values)


class TestLoader(unittest.TestCase):
    def test_plain_class_gets_fields_key_and_speaker_stamp(self):
        obj = load(Plain, ('start',), (10,))
        names = struct_value.record_layout('Phone')[1] + ('label', 'start')
        self.assertEqual(list(obj.__dict__)[:len(names)], list(names))
        self.assertEqual((obj.label, obj.start, obj.end), ('a', 10, 20))
        self.assertEqual(obj._key, b'key')
        self.assertEqual(obj._persisted_speaker_id, SPEAKER)

    def test_non_ascii_label(self):
        obj = load(Plain, (), (), phone_value('ɛi'))
        self.assertEqual(obj.label, 'ɛi')

    def test_data_descriptor_field_is_written_to_dict(self):
        obj = load(WithProperty, (), ())
        self.assertEqual(obj.__dict__['label'], 'a')
        self.assertEqual(obj.label, 'from property')

    def test_class_with_setattr_bypasses_it_for_record_fields(self):
        obj = load(WithSetattr, ('start',), (10,))
        self.assertEqual((obj.label, obj.start), ('a', 10))
        self.assertEqual(obj._set_names, ['_key', '_persisted_speaker_id'])

    def test_keyword_field_name_is_written_to_dict(self):
        obj = load(Plain, ('class',), ('c',))
        self.assertEqual(obj.__dict__['class'], 'c')

    def test_duplicate_names_keep_first_position_and_last_value(self):
        obj = load(Plain, ('label',), ('k',))
        names = list(obj.__dict__)
        self.assertEqual(names.count('label'), 1)
        self.assertLess(names.index('label'), names.index('_key'))
        self.assertEqual(obj.label, 'k')

    def test_bad_records_raise_like_unpack_values(self):
        good = phone_value()
        fixed_size = struct_value.record_layout('Phone')[0].size
        bad = {'too short': good[:fixed_size - 1],
            'no length prefix': good[:fixed_size],
            'truncated payload': phone_value('abc')[:-1],
            'trailing bytes': phone_value(tail=b'x')}
        for cls in (Plain, WithSetattr):
            for name, value in bad.items():
                with self.subTest(cls=cls.__name__, case=name):
                    with self.assertRaises(ValueError) as expected:
                        struct_value.unpack_values('Phone', value)
                    with self.assertRaises(ValueError) as got:
                        load(cls, (), (), value)
                    self.assertEqual(str(got.exception),
                        str(expected.exception))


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

    def test_long_and_non_ascii_strings_round_trip(self):
        filename = 'ë/' * 200 + 'clip.wav'
        audio = self.store.create(Audio, filename=filename, duration=1000,
            dataset='cv', language='nld', save=True)
        key = audio.key
        self.store.close()
        with redirect_stdout(io.StringIO()):
            self.store = Store(self.root / 'store')
        loaded = self.store.load_many([key, self.audio.key])[0]
        self.assertGreater(len(filename.encode('utf-8')), 255)
        self.assertEqual(loaded.filename, filename)
        self.assertEqual((loaded.dataset, loaded.language), ('cv', 'nld'))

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


class Cycle:
    '''An object in a reference cycle, freed only by the cycle collector.'''
    def __init__(self):
        self.me = self


class TestGarbageCollection(RepairCase):
    def setUp(self):
        close_stores()
        gc.unfreeze()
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

    def other_store(self):
        with redirect_stdout(io.StringIO()):
            return Store(self.root / 'other')

    def test_large_load_freezes_and_closing_the_last_store_unfreezes(self):
        self.fresh_store()
        self.store.load_many(self.keys)
        self.assertTrue(gc.isenabled())
        self.assertGreater(gc.get_freeze_count(), 0)
        self.store.close()
        self.assertEqual(gc.get_freeze_count(), 0)

    def test_large_preload_freezes_and_closing_the_last_store_unfreezes(self):
        self.fresh_store()
        self.store.preload_class_instances(Phone)
        self.assertTrue(gc.isenabled())
        self.assertGreater(gc.get_freeze_count(), 0)
        self.store.close()
        self.assertEqual(gc.get_freeze_count(), 0)

    def test_opening_and_closing_other_stores_keeps_objects_frozen(self):
        self.fresh_store()
        self.store.load_many(self.keys)
        frozen = gc.get_freeze_count()
        other = self.other_store()
        self.assertGreaterEqual(gc.get_freeze_count(), frozen)
        other.close()
        self.assertGreaterEqual(gc.get_freeze_count(), frozen)
        self.store.close()
        self.assertEqual(gc.get_freeze_count(), 0)

    def test_closed_store_and_linked_objects_free_while_others_open(self):
        self.fresh_store()
        other = self.other_store()
        objs = self.store.load_many(self.keys)
        phrase, word = objs[0], objs[1]
        self.assertIs(word.parent, phrase)
        self.assertIn(word, phrase.children)
        self.assertGreater(gc.get_freeze_count(), 0)
        store, refs = weakref.ref(self.store), [weakref.ref(o) for o in objs]
        self.store.close()
        self.store = None
        del objs, phrase, word
        gc.collect()
        self.assertTrue(other.is_open())
        self.assertIsNone(store())
        self.assertEqual([ref() for ref in refs], [None] * len(refs))

    def test_deleted_linked_objects_free_while_store_open(self):
        self.fresh_store()
        objs = self.store.load_many(self.keys)
        phrase, word = objs[0], objs[1]
        self.assertIs(word.parent, phrase)
        self.assertIn(word, phrase.children)
        self.assertGreater(gc.get_freeze_count(), 0)
        refs = [weakref.ref(o) for o in objs]
        self.store.delete_many(self.keys)
        del objs, phrase, word
        gc.collect()
        self.assertTrue(self.store.is_open())
        self.assertEqual([ref() for ref in refs], [None] * len(refs))

    def test_evict_keeps_links_of_objects_cached_again(self):
        self.fresh_store()
        phrase, word = self.store.load_many(self.keys)[:2]
        self.assertIn(word, phrase.children)
        self.store._evict([phrase.key], keep=[phrase])
        self.assertIn('_children', phrase.__dict__)

    def test_close_drops_key_lists_and_query_roots(self):
        self.fresh_store()
        self.store.prepare_queries()
        self.store.close()
        self.assertFalse(hasattr(self.store, '_rank_to_keys_dict'))
        with self.assertRaises(ClosedStoreError): self.store.phones
        with self.assertRaises(ClosedStoreError):
            self.store.query_for_class(Phone)
        with self.assertRaises(AttributeError): self.store.no_such_name

    def test_preload_after_close_and_open_loads_again(self):
        self.fresh_store()
        self.store.preload_class_instances(Phone)
        self.store.close()
        self.store.open()
        self.store.preload_class_instances(Phone)
        self.assertEqual(len(self.store._cache), 2)
        self.assertEqual(len(self.store.phones), 2)

    def test_large_load_collects_earlier_garbage_before_freezing(self):
        self.fresh_store()
        gc.disable()
        garbage = weakref.ref(Cycle())
        self.assertIsNotNone(garbage())
        self.store.load_many(self.keys)
        self.assertIsNone(garbage())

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
