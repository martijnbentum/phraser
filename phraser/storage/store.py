import contextlib
import gc
import inspect
import keyword
import pickle
import time
from pathlib import Path

from .. import locations
from .. import models
from .. import query
from .. import utils
from ..errors import ClosedStoreError, UnboundStoreError
from ..models.segment import keep_owned_descendants
from ..utils import B, G, R, RE
from . import key_helper
from . import lmdb_helper
from . import save_validation
from . import struct_value
from .struct_helper import CLASS_RANK_MAP, RANK_CLASS_MAP

# load_many pauses garbage collection above this many keys
_GC_PAUSE_MIN = 100_000
# open stores in this process: resolved path -> Store (one per path)
_OPEN_STORES = {}


def close_stores():
    '''Close every open store in this process.'''
    for store in list(_OPEN_STORES.values()):
        store.close()


def _path_key(path):
    '''Registry key of a store path: absolute, symlinks resolved.'''
    return Path(path).expanduser().resolve()


class Store:
    """
    One Store per path per process: Store(path) returns the store that is
    already open for that path (cache and loaded objects included), or
    opens it. close() closes it for every user; Store(path) opens it again.

    The registry keeps every open store alive: dropping your reference
    (store = None, del store) does not free its memory or close its LMDB
    environment. Call store.close() or close_stores() for that.

    Barebones LMDB-backed store with:
    - safe caching
    - no nested pickles
    - resolver for parent, children, speaker, audio

    Query roots such as store.words are snapshots for the read/query phase.
    Write/build first, then call refresh_query_roots() or reopen the store
    before relying on store-level query roots.
    """

    def __new__(cls, path=locations.cgn_lmdb, prepare_queries=True):
        '''Return the open store for path; a new instance otherwise.'''
        store = _OPEN_STORES.get(_path_key(path))
        if store is not None: return store
        return super().__new__(cls)

    def __init__(self, path=locations.cgn_lmdb, prepare_queries=True):
        '''Open the store for path, or reuse it when this process has it
        open (see __new__); never reloads an open store.
        path:              LMDB directory
        prepare_queries:   load the key lists of all classes before
                           returning (also on a reused store), so the first
                           query does not wait for it; False loads them on
                           first query use and never undoes preparation
        '''
        if self._is_registered():
            if prepare_queries: self.prepare_queries()
            return
        t = time.time()
        self._path_key = _path_key(path)
        self.DB = lmdb_helper.DB(path = self._path_key)
        _OPEN_STORES[self._path_key] = self
        self.closed = False
        self._cache = {}      # key:bytes → object
        try: self._init_state(prepare_queries)
        except BaseException:
            self._close()
            raise
        print(f'Store loaded in {time.time() - t:.2f} seconds')

    def _is_registered(self):
        '''True when this instance is the open store for its path.'''
        path_key = getattr(self, '_path_key', None)
        return _OPEN_STORES.get(path_key) is self

    def _init_state(self, prepare_queries):
        '''Set up caches, counters and query roots of a newly opened store.'''
        self.path = self._path_key  # canonical: cwd changes do not move it
        self.CLASS_MAP = {}
        self.save_counter = {}
        self.load_counter = {}
        self.save_key_counter = {}
        self.verbose = False  # print extra loading information
        self._classes_loaded = {}
        self._register_default_classes()
        if prepare_queries: self.prepare_queries()

    def __getattr__(self, name):
        '''Query roots (store.phones, ...) of a closed store: raise
        ClosedStoreError; close() drops them (see _close).'''
        attributes = self.__dict__
        roots = attributes.get('relations_to_class_map', {})
        is_root = name in roots or name == '_query_roots'
        if is_root and attributes.get('closed'): self._ensure_open()
        raise AttributeError(name)

    def __repr__(self):
        m = f'<{R}Store{RE} {B}path{RE} {self.path} | '
        m += f'{B}cached objects{RE} {len(self._cache)}>'
        return m

    def __str__(self):
        d = self.rank_to_keys_dict()
        m = self.__repr__() + '\n'
        m += f'{G}cached objects per class:{RE}\n'
        for class_name, count in self.load_counter.items():
            m += f'  {B}{class_name:<9}{RE} {count}\n'
        m += f'{G}db objects per class:{RE}\n'
        for rank, keys in d.items():
            class_name = RANK_CLASS_MAP.get(rank, str(rank))
            m += f'  {B}{class_name:<9}{RE} {len(keys)}\n'
        m += f'{G}saved objects per class (this session):{RE}\n'
        for class_name, count in self.save_counter.items():
            m += f'  {B}{class_name:<9}{RE} {count}\n'
        m += f'{G}fully cached classes:{RE} '
        x = [name for name, loaded in self._classes_loaded.items() if loaded]
        m += f'  {", ".join(x)}\n'
        return m

    def register(self, cls):
        '''Register a class so the store can load and save its instances.
        Initializes per-class load and save counters.
        Must be called for every domain class (Audio, Phrase, Word, Syllable,
        Phone, Speaker) before using the store.
        '''
        self.CLASS_MAP[cls.__name__] = cls
        if cls.__name__ not in self.save_counter:
            self.save_counter[cls.__name__] = 0
        if cls.__name__ not in self.load_counter:
            self.load_counter[cls.__name__] = 0

    def register_all(self, *classes):
        '''Register several classes and (re)attach query roots in one call.'''
        for cls in classes:
            self.register(cls)
        self.attach_query_roots()

    def _register_default_classes(self):
        '''Register the domain classes listed in CLASS_RANK_MAP and attach
        query roots.'''
        classes = [getattr(models, name) for name in CLASS_RANK_MAP]
        self.register_all(*classes)

    def attach_query_roots(self):
        '''Attach a store-scoped query root for each registered class and
        build relations_to_class_map (plural attr name -> class).
        Creates self.audios, self.phrases, etc. as Query objects bound to this
        store. Called by register_all and by refresh_query_roots when the db
        changes.
        '''
        self.relations_to_class_map = {}
        self._query_roots = {}
        for class_name, cls in self.CLASS_MAP.items():
            attr = class_name.lower() + 's'  # Audio->audios, Phrase->phrases
            root = query.get_class_object(cls, self)
            setattr(self, attr, root)
            self.relations_to_class_map[attr] = cls
            self._query_roots[cls] = root

    def query_for_class(self, cls):
        '''Return the store-scoped Query object for the given class.
        Equivalent to accessing self.audios, self.phrases, etc. directly,
        but accepts a class reference instead of a fixed attribute name.
        Used by model methods that need to look up instances by class at
        runtime (e.g. get_or_none lookups in Audio, Phrase, Word, etc.).
        '''
        return self._query_roots[cls]

    def prepare_queries(self):
        '''Load the key lists of all classes now (once), so queries do not
        wait for the key scan.'''
        self.rank_to_keys_dict()

    def refresh_query_roots(self):
        '''Invalidate the cached rank-to-keys dict and re-attach query roots.
        This is the explicit boundary between a write/build phase and a
        read/query phase. Saves and deletes intentionally do not update query
        roots live.
        '''
        self.rank_to_keys_dict(update=True)
        self.attach_query_roots()

    def create(self, cls, **kwargs):
        '''Create an instance of cls bound to this store.
        e.g. store.create(Audio, filename='x.wav')
        '''
        kwargs.setdefault('store', self)
        return cls(**kwargs)

    def attach(self, obj, force=False):
        '''Bind an object to this store.
        force:  allow rebinding an object from a different store
        '''
        existing = getattr(obj, '_store', None)
        if existing is not None and existing is not self and not force:
            message = 'object is already bound to a different Store'
            raise ValueError(message)
        obj._store = self
        return obj

    def _bind(self, obj):
        return self.attach(obj)

    def _validate_for_save(self, obj):
        validate = getattr(obj, '_validate_for_save', None)
        if validate is not None: validate()

    def save(self, obj, overwrite = False, fail_gracefully = False):
        '''save an object to LMDB.
        overwrite: if True, overwrite existing object with same key.
                   if False, raise KeyError if key exists and not 
                        fail_gracefully.
        fail_gracefully : if True, print a message and skip saving if object
                          exists in database
        '''
        self._ensure_open()
        self._validate_for_save(obj)
        self._bind(obj)
        key = key_helper.instance_to_key(obj)
        value = struct_value.pack_instance(obj)
        fail_message = f"Object with key {key} already exists. "
        fail_message += "Skipping save."
        try:
            if overwrite: self._overwrite_rows([obj], [key], [value])
            else: self.DB.write(key = key, value = value)
        except KeyError as e:
            if fail_gracefully:
                print(fail_message)
                return
            else: raise e
        self._finalize_batch([obj], [key])
        if not overwrite: self._handle_label_links([obj])

    def save_many(self, objs, overwrite = False, fail_gracefully = False):
        self._ensure_open()
        start = time.time()
        objs = list(objs)
        if not objs: return
        keys, values = self._prepare_batch(objs)
        try:
            if overwrite: self._overwrite_rows(objs, keys, values)
            else: self.DB.write_many(keys, values)
        except KeyError as e:

            print('failed', time.time() - start)
            if fail_gracefully:
                print(e)
                return
            else: raise e

        self._finalize_batch(objs, keys)
        if not overwrite: self._handle_label_links(objs)

    def _overwrite_rows(self, objs, keys, values, delete_keys=()):
        '''Write rows over whatever is stored under their keys, in one
        transaction with their label-index entries; the entries of the
        replaced rows (and of delete_keys) go too, so a changed label
        leaves no stale entry pointing at this row.'''
        delete_keys = list(delete_keys)
        label_keys = items_to_label_index_keys(objs)
        old = self._stored_label_index_keys(keys + delete_keys)
        keep = set(label_keys)
        stale = [label_key for label_key in old if label_key not in keep]
        self.DB.replace_many(delete_keys, stale, keys, values, label_keys)

    def _stored_label_index_keys(self, keys):
        '''Label-index keys of the segment rows stored under keys, read
        from disk (not the cache); Audio and Speaker keys and keys
        without a stored row are skipped.'''
        indexed = [k for k in keys if len(k) == key_helper.SEGMENT_LEN]
        label_keys = []
        for key, raw in zip(indexed, self.DB.load_many(indexed)):
            if raw is None: continue
            object_type = key_helper.key_to_object_type(key)
            fields = struct_value.unpack_instance(object_type, raw)
            label_keys.append(key_helper.label_to_label_index_key(
                fields['label'], object_type, key))
        return label_keys

    def _prepare_batch(self, objs):
        '''Validate, bind and pack a batch; nothing is written.'''
        for obj in objs:
            self._validate_for_save(obj)
        for obj in objs:
            self._bind(obj)
        keys = [key_helper.instance_to_key(obj) for obj in objs]
        save_validation.check_intra_batch_keys(objs, keys)
        values = [struct_value.pack_instance(obj) for obj in objs]
        return keys, values

    def _finalize_batch(self, objs, keys):
        '''Post-write bookkeeping: remember persisted keys, cache the
        objects, count the saves.'''
        for obj, key in zip(objs, keys):
            stamp_persisted_identity(obj, key)
        cache = self._cache
        replaced = [cache[key] for key in keys if key in cache]
        _release_evicted(replaced, keep=objs)
        cache.update(zip(keys, objs))
        for obj, key in zip(objs, keys):
            self.save_counter[obj.object_type] += 1
            if key not in self.save_key_counter:
                self.save_key_counter[key] = 1
            else: self.save_key_counter[key] += 1

    def save_phrase_trees(self, phrases, overwrite = False):
        '''Persist staged phrase trees (each phrase and its descendants).

        phrases:    Phrase objects with staged, linked descendants
        overwrite:  if True, each phrase's persisted tree is REPLACED
                    by its staged tree: every persisted row of the
                    phrase (and its label-index entry) is deleted in
                    the same transaction that writes the staged rows,
                    so stale descendant layers cannot survive a
                    rebuild.

        Every tree is validated via Phrase.validate_tree (one speaker
        across the whole tree, no persisted segment changing its
        audio), no two phrases in the batch may share the same
        (audio_id, speaker_id, start) identity, and no phrase may
        overlap a same-speaker phrase, in the batch or already
        persisted on the same audio (a phrase's own persisted row is
        exempt, so overwrite re-saves pass). The trees are flattened
        via Phrase.items; without overwrite they are written through
        save_many, which raises if any key already exists. Nothing is
        written when any validation fails.
        '''
        phrases = list(phrases)
        if not phrases: return
        save_validation.validate_phrase_trees(self, phrases)
        segments = []
        for phrase in phrases:
            segments.extend(phrase.items)
        if not overwrite:
            self.save_many(segments)
            return
        self._replace_phrase_trees(phrases, segments)

    def _replace_phrase_trees(self, phrases, segments):
        '''overwrite=True: persisted trees become exactly the staged
        trees. Collect every persisted row of each phrase (disk truth,
        not the staged view), then delete old rows and write staged
        rows in one transaction — crash-safe by atomicity, not
        ordering: the store holds the old trees or the new ones, never
        neither.'''
        self._ensure_open()
        keys, values = self._prepare_batch(segments)
        old_rows = []
        for phrase in phrases:
            rows = save_validation.persisted_tree_rows(self, phrase)
            old_rows.extend(rows)
        old_keys = [key for key, _ in old_rows]
        old_label_keys = [label_key for _, label_key in old_rows]
        label_keys = items_to_label_index_keys(segments)
        self.DB.replace_many(old_keys, old_label_keys, keys, values,
            label_keys)
        written = set(keys)
        removed = [key for key in old_keys if key not in written]
        self._evict(removed, keep=segments)
        self._finalize_batch(segments, keys)

    def _handle_label_links(self, objs):
        '''after saving objects, write label index links for all objects with
        label_index_key attributes (e.g., Phrase, Word)'''
        label_index_keys = items_to_label_index_keys(objs)
        if label_index_keys:
            self.DB.write_many_label_index_links(label_index_keys)

    def _evict(self, keys, keep=()):
        '''Remove keys from the cache. While objects are frozen, first
        remove the cached relation lists of the evicted objects: frozen
        reference cycles are never collected (see close). Objects in keep
        stay in use (cached again under another key) and keep their links.
        '''
        cache = self._cache
        evicted = [cache.pop(key) for key in keys if key in cache]
        _release_evicted(evicted, keep)

    def clear_cache(self):
        '''Empty the cache (see _evict); loaded objects are reloaded from
        the database on next use.'''
        _release_evicted(list(self._cache.values()))
        self._cache.clear()

    def get_cached(self, key):
        '''Return the already-loaded object for key, or None.
        Never reads the database.
        '''
        return self._cache.get(key)

    def load(self, key):
        '''load an object from LMDB by key.
        key: to load the object from the database.
        '''
        self._ensure_open()
        try: return self._bind(self._cache[key])
        except KeyError: pass
        value = self.DB.load(key = key)
        if value is None: raise missing_keys_error([key])
        obj = value_key_to_instance(self, value, key)
        self._bind(obj)
        self._cache[key] = obj
        self.load_counter[obj.object_type] += 1
        return obj

    def load_many(self, keys):
        '''load many objects from LMDB by keys in bulk.
        keys: list of str or bytes to load the objects from the database.
        
        bulk loading is much faster than loading one by one because it
        minimizes LMDB hits.
        garbage collection is disabled if loading more than 100,000 objects
        to speed up loading further; afterwards all objects are frozen
        (gc.freeze) so later collections skip them. close() unfreezes them.
        '''
        self._ensure_open()
        if len(keys) <= _GC_PAUSE_MIN: return self._load_many(keys)
        with _gc_paused(): return self._load_many(keys)

    def _load_many(self, keys):
        '''load_many without the garbage collection handling.'''
        if len(keys) == 0: return []
        if len(keys) == 1: return [self.load(keys[0])]
        start = time.time()
        cache = self._cache
        # a key may be requested more than once; load it once
        unique = list(dict.fromkeys(keys))
        for key in unique:
            if key in cache: self._bind(cache[key])
        if self.verbose: print(time.time() - start, 'cache checked')
        self._cache_uncached(unique)
        if self.verbose: print(time.time() - start, 'objs created')
        return [cache[key] for key in keys]

    def _cache_uncached(self, keys):
        '''Load and cache the objects of unique keys not yet cached
        (used by _load_many and preload_class_instances).
        '''
        cache = self._cache
        keys = [key for key in keys if key not in cache]
        if not keys: return
        values = self.DB.load_many(keys = keys)
        missing = [key for key, value in zip(keys, values) if value is None]
        if missing: raise missing_keys_error(missing)
        counter = self.load_counter
        for key, value in zip(keys, values):
            obj = value_key_to_instance(self, value, key)
            obj._store = self
            cache[key] = obj
            counter[obj.object_type] += 1

    def label_to_instances(self, label, object_type):
        '''Return all instances of object_type whose label matches label.
        label:       the surface form to look up (e.g. "the")
        object_type: class name string (e.g. "Word", "Phrase")
        Uses the label index written during save, so no full scan is needed.
        Example: store.label_to_instances("the", "Word")
        '''
        self._ensure_open()
        keys = list(self.DB.label_to_segment_keys(label, object_type))
        instances = self.load_many(keys)
        return instances

    def delete(self, key):
        '''Delete one object and its label-index entry.'''
        self.delete_many([key])

    def delete_many(self, keys):
        '''Delete objects and their label-index entries.
        Label entries are deleted before the rows. If interrupted
        between the two steps, rows meant for deletion remain in the
        database but label_to_instances cannot find them.'''
        self._ensure_open()
        keys = list(keys)
        label_keys = self._stored_label_index_keys(keys)
        self.DB.delete_many_label_index_links(label_keys)
        self.DB.delete_many(keys)
        self._evict(keys)

    def update(self, old_key, obj):
        '''Replace the row at old_key with obj, which may have a new key,
        in one transaction; the old row's label-index entry goes too.'''
        self._ensure_open()
        self._validate_for_save(obj)
        self._bind(obj)
        key = key_helper.instance_to_key(obj)
        value = struct_value.pack_instance(obj)
        delete_keys = [old_key] if old_key != key else []
        self._overwrite_rows([obj], [key], [value], delete_keys)
        self._evict([old_key], keep=[obj])
        self._finalize_batch([obj], [key])
            
    def rank_to_keys_dict(self, update = False):
        '''return a dict mapping object_type (class name) to list of keys'''
        if not update:
            if hasattr(self, '_rank_to_keys_dict'):
                return self._rank_to_keys_dict
        self._ensure_open()
        d = self.DB.rank_to_keys_dict()
        self._rank_to_keys_dict = d
        self._rank_to_keys_transaction_id = self.DB.env.info()['last_txnid']
        return self._rank_to_keys_dict

    def all_keys(self):
        self._ensure_open()
        return self.DB.all_keys()

    def all_links(self):
        self._ensure_open()
        return self.DB.all_links()

    def preload_class_instances(self,cls = None, class_name = None):
        if cls is None and class_name is None:
            raise ValueError('Either cls or class_name must be provided.')
        if cls is None:
            cls = self.CLASS_MAP[class_name]
        class_name = cls.__name__
        rank = key_helper.CLASS_RANK_MAP[class_name]
        start = time.time()
        class_name = cls.__name__
        if class_name in self._classes_loaded: return
        keys = self.rank_to_keys_dict().get(rank, [])
        self._ensure_open()
        if len(keys) <= _GC_PAUSE_MIN: self._cache_uncached(keys)
        else:
            with _gc_paused(): self._cache_uncached(keys)
        duration = time.time() - start
        m = f'Loaded all objects of class: {cls.__name__}'
        m += f', in {duration:.2f} seconds.'
        if self.verbose: print(m) 
        self._classes_loaded[class_name] = True

    def open(self):
        '''(Re)open the underlying LMDB environment.
        Use after close() to make the store usable again.
        '''
        if not self.closed: return
        _check_not_open(self._path_key)
        self.DB.open()
        _OPEN_STORES[self._path_key] = self
        self.closed = False
        self.attach_query_roots()

    def close(self):
        '''Close the underlying LMDB environment and clear the cache, for
        every user of this store. After closing, the store can no longer
        load or save objects; Store(path) opens it again.
        Afterwards the registry no longer keeps it alive.
        When no store is left open, objects frozen by large loads become
        collectable again. While other stores stay open, frozen objects are
        never collected, so close first removes the cached lists of related
        objects (children, phrases, ...) of this store's loaded objects,
        which breaks their reference cycles; they are then freed by
        reference counting once nothing else refers to them.
        '''
        if self.closed: return
        unlink = len(_OPEN_STORES) > 1 and gc.get_freeze_count() > 0
        if unlink: _unlink_objects(self._cache.values())
        self._close()
        if not _OPEN_STORES: gc.unfreeze()

    def _close(self):
        '''Close the LMDB environment, leave the registry of open stores and
        drop what the store holds: cache, key lists and query roots (which
        hold key lists and loaded objects).'''
        self.DB.close()
        self._cache.clear()
        self.closed = True
        if _OPEN_STORES.get(self._path_key) is self:
            del _OPEN_STORES[self._path_key]
        self.__dict__.pop('_rank_to_keys_dict', None)
        self.__dict__.pop('_rank_to_keys_transaction_id', None)
        self._classes_loaded = {}
        # query roots refer back to the store; that cycle would keep a
        # frozen store alive. open() attaches them again
        for attr in getattr(self, 'relations_to_class_map', {}):
            self.__dict__.pop(attr, None)
        self.__dict__.pop('_query_roots', None)

    def is_open(self):
        '''return True if the store's LMDB env is open'''
        return not self.closed

    def _ensure_open(self):
        '''raise ClosedStoreError if the store has been closed'''
        if self.closed:
            raise ClosedStoreError(
                'Store is closed. Call Store(path) to reopen it.')

    def __del__(self):
        '''Close the LMDB environment when the store is garbage collected;
        no gc.unfreeze here, as this can run during a collection.'''
        try: self._close()
        except Exception: pass
            
            



def value_key_to_instance(store, value, key):
    '''convert value, key loaded from LMDB to an instance of cls
    this speeds up loading by avoiding __init__ calls
    '''
    if len(key) == key_helper.SEGMENT_LEN:
        o = key_helper.SEGMENT_STRUCT.unpack(key)
        audio_rank, audio_id, class_rank, start, identifier = o
        if audio_rank != _AUDIO_RANK:
            raise ValueError('Invalid segment key (audio_rank must be 0)')
        object_type = RANK_CLASS_MAP[class_rank]
        cls = store.CLASS_MAP[object_type]
        loader = _SEGMENT_LOADERS.get(cls)
        if loader is None:
            loader = _make_loader(cls, object_type, _SEGMENT_KEY_NAMES)
            _SEGMENT_LOADERS[cls] = loader
        return loader(value, key, object_type, audio_id, start, identifier)
    info = key_helper.key_to_info(key)
    object_type = info['object_type']
    key_names = tuple(info)
    cls = store.CLASS_MAP[object_type]
    loader = _LOADERS.get((cls, key_names))
    if loader is None:
        loader = _make_loader(cls, object_type, key_names)
        _LOADERS[(cls, key_names)] = loader
    return loader(value, key, *info.values())


_AUDIO_RANK = CLASS_RANK_MAP['Audio']
_SEGMENT_KEY_NAMES = ('object_type', 'audio_id', 'start', 'identifier')
_SEGMENT_LOADERS = {}
_LOADERS = {}


def _make_loader(cls, object_type, key_names):
    '''Return a function loader(value, key, *key_values) that decodes a
    stored record and builds a stamped instance of cls (unbound).
    Fields are set in the order record fields then key fields, the order
    of the former __dict__.update. The generated function decodes the
    record inline with the checks of struct_value.unpack_values and sets
    the fields with plain attribute stores. Falls back to a __dict__
    update when an attribute store would run class code (data descriptor
    or __setattr__) or a name is not a plain identifier.
    '''
    fixed_struct, fixed_fields, var_fields = struct_value.record_layout(
        object_type)
    names = fixed_fields + tuple(name for name, _ in var_fields) + key_names
    if not _plain_attribute_names(cls, names):
        return _dict_loader(cls, object_type, names)
    name = object_type.lower()
    args = ', '.join(f'k{i}' for i in range(len(key_names)))
    lines = [f'def load(value, key, {args}):', '    size = len(value)']
    lines.append(f'    if size < {fixed_struct.size}:')
    m = f'{name}: value too short for fixed header'
    lines.append(f'        raise ValueError({m!r})')
    values = [f'v{i}' for i in range(len(fixed_fields))]
    lines.append(f'    {", ".join(values)}, = unpack_fixed(value)')
    lines.append(f'    pos = {fixed_struct.size}')
    for bits in (bits for _, bits in var_fields):
        values.append(f'v{len(values)}')
        lines.extend(_string_decode_lines(values[-1], bits))
    m = f'{name}: trailing bytes not described by layout'
    lines.append('    if pos != size:')
    lines.append(f'        raise ValueError({m!r})')
    lines.append('    obj = new(cls)')
    values += [f'k{i}' for i in range(len(key_names))]
    for field, value in zip(names, values):
        lines.append(f'    obj.{field} = {value}')
    lines.append('    obj._key = key')
    lines.extend(_speaker_stamp_lines(names, values))
    lines.append('    return obj')
    namespace = {'unpack_fixed': fixed_struct.unpack_from, 'cls': cls,
        'new': cls.__new__, 'stamp_speaker': _stamp_speaker}
    exec('\n'.join(lines) + '\n', namespace)
    return namespace['load']


def _plain_attribute_names(cls, names):
    '''True when every name can be set with a plain attribute store.'''
    if len(set(names)) != len(names): return False
    if cls.__setattr__ is not object.__setattr__: return False
    for name in names:
        if not name.isidentifier() or keyword.iskeyword(name): return False
        attr = inspect.getattr_static(cls, name, None)
        attr_type = type(attr)
        if hasattr(attr_type, '__set__') or hasattr(attr_type, '__delete__'):
            return False
    return True


def _string_decode_lines(target, bits):
    '''Generated lines decoding one length-prefixed UTF-8 string at pos,
    with the checks and messages of struct_value._unpack_str.'''
    width = bits // 8
    if bits == 8: length = 'value[pos]'
    else: length = '(value[pos] << 8) | value[pos + 1]'
    return [f'    if pos + {width} > size:',
        f'        raise ValueError({f"truncated u{bits} length prefix"!r})',
        f'    end = pos + {width} + ({length})',
        '    if end > size:',
        '        raise ValueError(\'truncated string payload\')',
        f'    {target} = value[pos + {width}:end].decode(\'utf-8\')',
        '    pos = end']


def _speaker_stamp_lines(names, values):
    '''Generated lines for the speaker part of stamp_persisted_identity.'''
    if 'speaker_id' not in names:
        return ['    stamp_speaker(obj)']
    value = values[names.index('speaker_id')]
    return [f'    if {value} is not None:',
        f'        obj._persisted_speaker_id = {value}']


def _dict_loader(cls, object_type, names):
    '''Fallback loader: write the fields straight into __dict__.'''
    def load(value, key, *key_values):
        values = struct_value.unpack_values(object_type, value)
        obj = cls.__new__(cls)
        obj.__dict__.update(zip(names, values + key_values))
        stamp_persisted_identity(obj, key)
        return obj
    return load


def _release_evicted(objs, keep=()):
    '''Unlink objects dropped from a cache while objects are frozen, so
    their reference cycles free by reference counting (see Store._evict).'''
    if not objs or not gc.get_freeze_count(): return
    keep = set(map(id, keep))
    _unlink_objects([obj for obj in objs if id(obj) not in keep])


def _unlink_objects(objs):
    '''Remove the cached lists of related objects (CACHED_RELATION_LISTS,
    e.g. phrase._children), which breaks every reference cycle between
    loaded objects: the links back up (word._parent, phrase._audio) form
    no cycle on their own. Phones hold no lists and are skipped by class.
    Does not touch obj.__dict__: that would build a dict for every object
    (attributes are stored inline).'''
    for obj in objs:
        for name in getattr(type(obj), 'CACHED_RELATION_LISTS', ()):
            if hasattr(obj, name): delattr(obj, name)


def _check_not_open(path_key):
    '''Raise if this process already has a store open for path_key.'''
    if path_key not in _OPEN_STORES: return
    m = f'another store is open for {path_key} in this process; '
    m += 'use Store(path) to get it'
    raise ValueError(m)


@contextlib.contextmanager
def _gc_paused():
    '''Pause garbage collection for a large load, then freeze all objects
    so later collections skip them; restore the previous gc state.
    Collects first, so garbage that exists before the load (also from
    other libraries) is not frozen with it; frozen objects are skipped,
    so this only scans what was allocated since the last freeze.
    Unfrozen again when the last open store closes (Store.close).'''
    gc.collect()
    gc_was_enabled = gc.isenabled()
    gc.disable()
    try: yield
    finally:
        gc.freeze()
        if gc_was_enabled: gc.enable()


def missing_keys_error(keys, limit=5):
    '''KeyError naming keys that have no stored row (first few shown).'''
    shown = ', '.join(key.hex() for key in keys[:limit])
    m = f'no stored row for {len(keys)} key(s): {shown}'
    if len(keys) > limit: m += ', ...'
    return KeyError(m)


def stamp_persisted_identity(obj, key):
    '''Remember the persisted identity snapshot on load and save:
    _key carries the audio_id; speaker_id is value-only, so it gets
    its own stamp. Segment._validate_for_save compares both on later
    saves.'''
    obj._key = key
    _stamp_speaker(obj)


def _stamp_speaker(obj):
    '''The speaker part of stamp_persisted_identity.'''
    speaker_id = getattr(obj, 'speaker_id', None)
    if speaker_id is not None:
        obj._persisted_speaker_id = speaker_id


    



    


def collect_attribute_keys(objs, attr_name):
    '''Given a list of objects, return a flat list of the specified attribute keys
    e.g., 'audio_key', 'speaker_key'.
    '''
    keys = []
    append = keys.append  # local binding for speed
    for obj in objs:
        key = getattr(obj, attr_name, None)
        if key is not None:
            append(key)
    return keys

def load_phrase_descendants(store, phrases):
    '''Bulk load the persisted descendants the given phrases own.
    Candidates come from time-range scans and are loaded in one call;
    other speakers' overlapping segments are filtered out.

    phrases:  list of persisted phrases
    Returns a dict [class_name] = {'keys': keys, 'instances': objects}.
    '''
    class_names = ('Word', 'Syllable', 'Phone')
    keys = []
    for class_name in class_names:
        keys.extend(_phrase_child_keys(store, phrases, class_name))
    owner_ids = {phrase.identifier for phrase in phrases}
    owned = keep_owned_descendants(store.load_many(keys), owner_ids)
    results = {name: {'keys': [], 'instances': []} for name in class_names}
    for instance in owned:
        result = results[instance.object_type]
        result['keys'].append(instance.key)
        result['instances'].append(instance)
    return results


def _phrase_child_keys(store, phrases, class_name):
    '''Unique candidate keys of class_name in the phrases' time ranges.'''
    keys = []
    for phrase in phrases:
        keys.extend(store.DB.instance_to_child_keys(phrase, class_name))
    return list(dict.fromkeys(keys))


def load_linked_audio_and_speakers(store, objs):
    '''based on a list of objects with audio_key and speaker_key attributes,
    load all linked audio and speaker objects in bulk.
    '''
    audio_keys   = collect_attribute_keys(objs, 'audio_key')
    speaker_keys = collect_attribute_keys(objs, 'speaker_key')

    # dedupe (optional)
    audio_keys   = list(set(audio_keys))
    speaker_keys = list(set(speaker_keys))

    audios   = store.load_many(audio_keys)
    speakers = store.load_many(speaker_keys)
    d = {}
    d['Audio']   = {'keys': audio_keys,   'instances': audios}
    d['Speaker'] = {'keys': speaker_keys, 'instances': speakers}
    return d


def load_hierarchy_from_phrases(store, phrases):
    '''load words, syllables, phones, audios, and speakers linked to 
    the list of phrases in bulk per class
    this avoids repeated LMDB hits when loading linked objects per phrase
    '''
    instances_dict =  load_phrase_descendants(store, phrases)
    audio_speaker_dict = load_linked_audio_and_speakers(store, phrases)
    instances_dict.update(audio_speaker_dict)
    return instances_dict

def items_to_label_index_keys(items):
    label_index_keys = []
    for item in items:
        try: label_index_keys.append(item.label_index_key)
        except AttributeError: pass
    return label_index_keys
