from pathlib import Path
import pickle

import lmdb
from progressbar import progressbar

from .. import locations
from . import key_helper
from . import struct_value

default_db_name = 'main'

class DB:
    def __init__(self, path=locations.cgn_lmdb, map_size=1024**4,
        db_names = ['main', 'speaker_audio', 'label_segment'], sync=True,
        read_only=False):
        self.path = path
        self.map_size = map_size
        self.sync = sync
        self.read_only = read_only
        self.db_names = db_names
        self.max_dbs = len(db_names)
        self.open()

    def open(self):
        self.close()
        env, db = open_lmdb(self.path, self.map_size, self.db_names,
            self.max_dbs, sync=self.sync, read_only=self.read_only)
        self.env = env
        self.db = db

    def close(self):
        env = getattr(self, 'env', None)
        if env is None: return
        if not self.sync: env.sync(True)
        env.close()
        self.env = None
        self.db = {}

    def _open_env(self):
        self.open()

    def all_keys(self, db_name = 'main'):
        '''Return a list of all keys in the LMDB store for a named db.
        db_name:   Name of the LMDB database to use (default 'main').
        '''
        keys = []
        db = self.db[db_name]
        with self.env.begin() as txn:
            cursor = txn.cursor(db = db)
            for k in cursor.iternext(keys=True, values=False):
                keys.append(k)
        return keys

    def all_links(self, db_name = 'speaker_audio'):
        return self.all_keys(db_name = db_name)

    def all_label_index_keys(self, db_name = 'label_segment'):
        return self.all_keys(db_name = db_name)

    def key_exists(self, key, db_name = 'main'):
        '''Check whether a key exists in the LMDB store.
        key:       Key to retrieve. 
        db_name:   Name of the LMDB database to use (default 'main').
        '''
        db = self.db[db_name]
        with self.env.begin() as txn:
            return txn.get(key, db = db) is not None

    def check_any_key_exist(self, keys, db_name = 'main'):
        db = self.db[db_name]
        with self.env.begin() as txn:
            for key in keys:
                if txn.get(key, db=db) is not None: return True
        return False

    def load(self, key, db_name = 'main'):
        '''load an object from LMDB under key.
        key:       Key to retrieve. 
        db_name:   Name of the LMDB database to use (default 'main').
        '''
        db = self.db[db_name]
        with self.env.begin() as txn:
            raw = txn.get(key, db= db)
            if raw is None: return None
        return raw

    def load_many(self, keys, db_name = 'main'):
        """
        Load multiple LMDB values in a single read transaction.
        keys:       List of keys (bytes) to retrieve.
        db_name:   Name of the LMDB database to use (default 'main').
        """

        db = self.db[db_name]
        with self.env.begin() as txn:
            # getmulti reads in one C call but skips missing keys;
            # fall back to per-key reads so a missing key gives None
            pairs = txn.cursor(db = db).getmulti(keys)
            if len(pairs) == len(keys): return [value for _, value in pairs]
            return [txn.get(key, db = db) for key in keys]

    def write(self, key, value, db_name = 'main', overwrite = False):
        '''Write byte value to LMDB under byte key.
        key:       Key to write value under. 
        value:     struct made in struct_value.  
        db_name:   Name of the LMDB database to use (default 'main').
        overwrite:  If False, raises an error if the key already exists. 
                    If True, overwrites existing value.
        '''
        if not overwrite:
            exists= self.key_exists(key, db_name = db_name)
            if exists:
                m = f'Key {key} already exists in LMDB store at {db_name}. '
                m += f'Use overwrite=True to overwrite.'
                raise KeyError(m)
        db = self.db[db_name]
        with self.env.begin(write=True) as txn:
            txn.put(key, value, db = db)  

    def write_many(self, keys, values, db_name = 'main', overwrite = False):
        '''
        key:       Key to write value under. 
        value:     struct made in struct_value.  
        db_name:   Name of the LMDB database to use (default 'main').
        overwrite:  If False, raises an error if the key already exists. 
                    If True, overwrites existing value.
        '''
        db = self.db[db_name]
        message = f'At least one key already exists in LMDB store at '
        message += f'{db_name}. Use overwrite=True to overwrite. '
        message += 'written nothing.'
        items = zip(keys, values)
        item_count = len(keys)
        with self.env.begin(write=True) as txn:
            for k, v in progressbar(items, max_value=item_count):
                written = txn.put(k, v, db=db, overwrite=overwrite)
                if not written: raise KeyError(message)

    def insert_many(self, keys, values, label_keys):
        '''Write new main rows and their label-index entries in one
        transaction; raise KeyError, writing nothing, if a main key exists.'''
        main, label = self.db['main'], self.db['label_segment']
        with self.env.begin(write=True) as txn:
            for key, value in zip(keys, values):
                if not txn.put(key, value, db=main, overwrite=False):
                    raise KeyError(f'key already exists in main: {key.hex()}')
            for key in label_keys:
                txn.put(key, b'', db=label)

    def replace_many(self, delete_keys, delete_label_keys, keys, values,
            label_keys):
        '''Replace rows atomically: delete old main rows and their
        label-index entries, then write the new rows and theirs, all in
        one transaction — a crash leaves either the old rows or the new
        ones, never neither. No existence checks: the caller decides
        what is replaced. A key in both delete_keys and keys ends up
        holding its new value.'''
        main = self.db['main']
        label = self.db['label_segment']
        with self.env.begin(write=True) as txn:
            for key in delete_keys:
                txn.delete(key, db = main)
            for key in delete_label_keys:
                txn.delete(key, db = label)
            for key, value in zip(keys, values):
                txn.put(key, value, db = main)
            for key in label_keys:
                txn.put(key, b'', db = label)

    def audio_id_to_child_keys(self, audio_id, child_class_name='Phrase'):
        db = self.db['main']
        prefix = key_helper.pack_audio_scan_prefix(audio_id, child_class_name)
        with self.env.begin() as txn:
            cur = txn.cursor(db = db)
            if not cur.set_range(prefix):
                return
            for k in cur.iternext(keys=True, values=False):
                if not k.startswith(prefix):
                    break
                yield k  # or (k, v)

    def label_to_segment_keys(self, label, object_type):
        db = self.db['label_segment']
        prefix = key_helper.label_to_label_index_prefix(label, object_type)
        with self.env.begin() as txn:
            cur = txn.cursor(db = db)
            if not cur.set_range(prefix):
                return
            for k in cur.iternext(keys=True, values=False):
                if not k.startswith(prefix):
                    break
                yield key_helper.label_index_key_to_instance_key(k)  # or (k, v)





    def instance_to_child_keys(self, instance, child_class_name=None):
        '''Yield keys for child objects of instance, ordered by start time.
        instance:          An Segment instance (Phrase, Word, Syllable).
        child_class_name:  Class name of child objects to retrieve
                           (Word, Syllable, Phone).
                           If None, uses instance.child_class_name.
        '''
        if child_class_name is None:
            child_class_name = instance.child_class_name
        return self.time_range_keys(instance.audio_id, child_class_name,
            instance.start, instance.end)

    def time_range_keys(self, audio_id, child_class_name, start, end):
        '''Yield keys of child_class_name segments in the audio starting
        in [start, end), ordered by start time.'''
        db = self.db['main']
        start_prefix = key_helper.make_time_scan_prefix(audio_id,
            child_class_name, start)
        end_prefix = key_helper.make_time_scan_prefix(audio_id,
            child_class_name, end)
        with self.env.begin() as txn:
            cur = txn.cursor(db = db)
            if not cur.set_range(start_prefix):
                return
            for k in cur.iternext(keys=True, values=False):
                if k > end_prefix:
                    break
                yield k  # or (k, v)

    def instance_to_descendant_keys(self, instance):
        '''Candidate keys of all lower levels in instance's time range,
        grouped by level (parents before children); not ownership-filtered.
        '''
        if instance.object_type == 'Phone': return []
        if instance.object_type == 'Phrase':
            child_classes = ['Word', 'Syllable', 'Phone']
        if instance.object_type == 'Word':
            child_classes = ['Syllable', 'Phone']
        if instance.object_type == 'Syllable':
            return list(self.instance_to_child_keys(instance))
        keys = []
        for child_class_name in child_classes:
            o = self.instance_to_child_keys(instance, child_class_name)
            if o: keys.extend(o)
        return keys
                

    def object_type_to_keys_dict(self):
        db = self.db['main']
        d = {k:[] for k in key_helper.RANK_CLASS_MAP.values()}
        with self.env.begin() as txn:
            cursor = txn.cursor(db = db)
            for key, _ in cursor:
                object_type = key_helper.RANK_CLASS_MAP[key[9]]
                d[object_type].append(key)
        return d

    def rank_to_keys_dict(self):
        '''Return {class rank: keys} for the main db, keys in LMDB order.
        A plain loop over the cursor with no other per-key work; this
        matters with tens of millions of keys.
        '''
        db = self.db['main']
        d = {k:[] for k in key_helper.RANK_CLASS_MAP.keys()}
        with self.env.begin() as txn:
            print(f"Scanning {txn.stat(db)['entries']:,} keys...", flush=True)
            cursor = txn.cursor(db = db)
            for key in cursor.iternext(keys=True, values=False):
                d[key[9]].append(key)
        return d

    def all_object_type_keys(self, object_type, d = None):
        db = self.db['main']
        if d is None: d = self.object_type_to_keys_dict()
        if object_type not in d:
            raise ValueError(f'No keys found for object type: {object_type}')
        selected_keys = d[object_type]
        return selected_keys

    def all_audio_keys(self):
        return self.all_object_type_keys('Audio')

    def all_phrase_keys(self):
        return self.all_object_type_keys('Phrase')

    def all_word_keys(self):
        return self.all_object_type_keys('Word')

    def all_syllable_keys(self):
        return self.all_object_type_keys('Syllable')

    def all_phone_keys(self):
        return self.all_object_type_keys('Phone')

    def all_speaker_keys(self):
        return self.all_object_type_keys('Speaker')

    def delete(self, key, db_name = 'main'):
        db = self.db[db_name]
        if not self.key_exists(key, db_name = db_name): return
        with self.env.begin(write=True) as txn:
            txn.delete(key, db = db)

    def delete_many(self, keys, db_name = 'main'):
        db = self.db[db_name]
        batch_size = 10_000
        i = 0
        txn = self.env.begin(write=True)
        try:
            for k in progressbar(keys):
                i += 1
                txn.delete(k, db = db)
                if i % batch_size == 0:
                    txn.commit()
                    txn = self.env.begin(write=True)
            txn.commit()
        except Exception as e:
            print(f'Error {e}, while deleting key: {k}')
            txn.abort()
            raise e

    def delete_labelled_keys(self, keys, label, object_type):
        '''Delete exact label matches and their index entries atomically.

        keys:           candidate keys from the label index, for one batch
        label:          exact label to delete
        object_type:    class name used for decoding and index keys
        '''
        deleted = []
        main, index = self.db['main'], self.db['label_segment']
        with self.env.begin(write=True) as txn:
            for key in keys:
                raw = txn.get(key, db=main)
                index_key = key_helper.label_to_label_index_key(
                    label, object_type, key)
                if raw is not None:
                    fields = struct_value.unpack_instance(object_type, raw)
                    if fields['label'] != label: continue
                    txn.delete(key, db=main)
                    deleted.append(key)
                txn.delete(index_key, db=index)
        return deleted

    def delete_main(self):
        """Delete all keys in the main LMDB database."""
        keys_to_delete = self.all_keys(db_name = 'main')
        print(f"Deleting all {len(keys_to_delete)} keys in db main.")
        self.delete_many(keys_to_delete, db_name = 'main')

    def delete_all_speaker_audio(self):
        """Delete all keys in the speaker_audio LMDB database."""
        keys_to_delete = self.all_links()
        print(f"Deleting all {len(keys_to_delete)} keys in db speaker_audio.")
        self.delete_many(keys_to_delete, db_name = 'speaker_audio')

    def delete_all_label_segment(self):
        keys_to_delete = self.all_label_index_keys()
        print(f"Deleting all {len(keys_to_delete)} keys in db label_segment.")
        self.delete_many(keys_to_delete, db_name = 'label_segment')

    def delete_all(self) :
        """Delete all keys in the LMDB store."""
        self.delete_main()
        self.delete_all_speaker_audio()
        self.delete_all_label_segment()

    def write_speaker_audio_link(self, speaker, audio):
        link= key_helper.speaker_audio_link(speaker, audio)
        self.write(link, b'', db_name = 'speaker_audio', overwrite = True)

    def write_many_speaker_audio_links(self, links):
        '''Write many speaker-audio links in one transaction.'''
        self.write_many(links, [b''] * len(links), db_name = 'speaker_audio',
            overwrite = True)

    def write_label_index_link(self, link):
        self.write(link, b'', db_name = 'label_segment', overwrite = True)

    def write_many_label_index_links(self, links):
        values = [b''] * len(links)
        self.write_many(links, values, db_name = 'label_segment',
            overwrite = True)

    def delete_label_index_link(self, link):
        '''Remove one label-index entry (db 'label_segment'). Mirror of
        write_label_index_link. Idempotent: a missing key is a no-op.'''
        self.delete(link, db_name = 'label_segment')

    def delete_many_label_index_links(self, links):
        '''Remove many label-index entries in one batched write
        (db 'label_segment'). Mirror of write_many_label_index_links; delegates
        to delete_many, which writes on the named db directly and does not
        consult key_exists.'''
        self.delete_many(links, db_name = 'label_segment')

    def delete_speaker_audio_link(self, speaker, audio):
        link = key_helper.speaker_audio_link(speaker, audio)
        self.delete(link, db_name = 'speaker_audio')

    def _speaker_audio_links(self, speaker):
        db = self.db['speaker_audio']

        prefix = key_helper.make_speaker_scan_prefix(speaker.identifier)
        with self.env.begin() as txn:
            cur = txn.cursor(db = db)
            if not cur.set_range(prefix):
                return
            for k in cur.iternext(keys=True, values=False):
                if not k.startswith(prefix):
                    break
                yield k

    def speaker_to_audio_keys(self, speaker):
        links = self._speaker_audio_links(speaker)
        z = b'\x00'
        audio_keys = [z + k[-8:] + z for k in links]
        return audio_keys

        


def open_lmdb(path=locations.cgn_lmdb, map_size=1024**4,
    db_names = ['main', 'speaker_audio'], max_dbs = 2, sync=True,
    read_only=False):
    '''
    env : lmdb.Environment or None
    path : str
    map_size : int
    sync : bool, False skips the disk flush at each commit (bulk builds)
    read_only : bool, open an existing store without locking and without
        any write transaction; writes raise lmdb.ReadonlyError. Safe for
        several readers on several hosts while nothing writes the store

    lmdb.Environment    The LMDB environment ready for use.
    '''

    path = Path(path)
    if read_only:
        env = lmdb.open(str(path), map_size=map_size, max_dbs=max_dbs,
            readonly=True, lock=False)
        db = {name: env.open_db(name.encode(), create=False)
            for name in db_names}
        return env, db
    path.mkdir(parents=True, exist_ok=True)
    env = lmdb.open(str(path), map_size=map_size, max_dbs=max_dbs,
        sync=sync)

    db = {}
    with env.begin(write = True) as txn:
        for name in db_names:
            db[name] = env.open_db(name.encode(), txn=txn)
    return env, db
