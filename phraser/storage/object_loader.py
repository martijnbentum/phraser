'''Build model instances from stored LMDB rows (record bytes and key).'''

import inspect
import keyword

from . import key_helper
from . import struct_value
from .struct_helper import CLASS_RANK_MAP, RANK_CLASS_MAP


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


def stamp_persisted_identity(obj, key):
    '''Remember the persisted identity snapshot on load and save:
    _key carries the audio_id; speaker_id is value-only, so it gets
    its own stamp. Segment._validate_for_save compares both on later
    saves.'''
    obj._key = key
    _stamp_speaker(obj)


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


def _stamp_speaker(obj):
    '''The speaker part of stamp_persisted_identity.'''
    speaker_id = getattr(obj, 'speaker_id', None)
    if speaker_id is not None:
        obj._persisted_speaker_id = speaker_id
