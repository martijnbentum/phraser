import struct 

VERSION = 1

_U8 = struct.Struct('>B')
_U16 = struct.Struct('>H')
_PREPARED = {}

# ---- class-specific wrappers ----

def pack_instance(instance):
    f = PACKERS.get(instance.object_type.lower())
    if f is None:
        raise ValueError(f'Unsupported object type: {instance.object_type}')
    return f(instance)

def unpack_instance(object_type, value_bytes):
    f = UNPACKERS.get(object_type.lower())
    if f is None:
        raise ValueError(f'Unsupported object type: {object_type}')
    return f(value_bytes)

def pack_audio(instance):
    '''Pack Audio value bytes from dict.
    layout: layout dict for audio
    instance: Audio instance with fields matching audio layout
    '''

    layout = LAYOUTS['audio']
    flags = getattr(instance, 'flags', 0)
    fixed = {
        'version': VERSION,
        'flags': flags,
        'n_channels': instance.n_channels,
        'duration': instance.duration,
        'sample_rate': instance.sample_rate,
    }
    var = {
        'filename': instance.filename,
        'dialect': instance.dialect,
        'language': instance.language,
        'dataset': instance.dataset,
    }
    return _pack_with_layout(layout, fixed, var, 'audio')


def unpack_audio(value_bytes):
    '''Unpack Audio value bytes to dict.
    layout: layout dict for audio
    value_bytes: bytes stored in LMDB
    '''
    layout = LAYOUTS['audio']
    return _unpack_with_layout(layout, value_bytes, 'audio')

def pack_marker(instance):
    '''Pack a marker's timing, speaker and phrase links, and label.'''
    flags = getattr(instance, 'flags', 0)
    fixed = {'version': VERSION, 'flags': flags, 'end': instance.end,
        'speaker_id': instance.speaker_id, 'phrase_id': instance.phrase_id,
        'phrase_start': instance.phrase_start}
    var = {'label': instance.label}
    return _pack_with_layout(LAYOUTS['marker'], fixed, var, 'marker')


def unpack_marker(value_bytes):
    '''Decode a marker value; audio, start, and identifier live in its key.'''
    return _unpack_with_layout(LAYOUTS['marker'], value_bytes, 'marker')


def pack_phrase(instance):
    '''Pack Phrase value bytes from dict.
    layout: layout dict for phrase
    instance: Phrase instance with fields matching phrase layout
    '''
    layout = LAYOUTS['phrase']
    flags = getattr(instance, 'flags', 0)
    fixed = {
        'version': VERSION,
        'flags': flags,
        'end': instance.end,
        'speaker_id': instance.speaker_id,
        'overlap_code': instance.overlap_code,
    }
    var = {'label': instance.label,
        'filename': instance.filename,
    }
    return _pack_with_layout(layout, fixed, var, 'phrase')


def unpack_phrase(value_bytes):
    '''Unpack Phrase value bytes to dict.
    layout: layout dict for phrase
    value_bytes: bytes stored in LMDB
    '''
    layout = LAYOUTS['phrase']
    return _unpack_with_layout(layout, value_bytes, 'phrase')


def pack_word(instance):
    '''Pack Word value bytes from dict.
    layout: layout dict for word
    instance: Word instance with fields matching word layout
    '''
    layout = LAYOUTS['word']
    flags = getattr(instance, 'flags', 0)
    fixed = {
        'version': VERSION,
        'flags': flags,
        'end': instance.end,
        'speaker_id': instance.speaker_id,
        'parent_id': instance.parent_id,
        'parent_start': instance.parent_start,
        'overlap_code': instance.overlap_code,
    }
    var = {
        'label': instance.label,
        'ipa': instance.ipa,
    }
    return _pack_with_layout(layout, fixed, var, 'word')


def unpack_word(value_bytes):
    '''Unpack Word value bytes to dict.
    layout: layout dict for word
    value_bytes: bytes stored in LMDB
    '''
    layout = LAYOUTS['word']
    return _unpack_with_layout(layout, value_bytes, 'word')


def pack_syllable(instance):
    '''Pack Syllable value bytes from dict.
    layout: layout dict for syllable
    instance: Syllable instance with fields matching syllable layout
    '''
    layout = LAYOUTS['syllable']
    flags = getattr(instance, 'flags', 0)
    fixed = {
        'version': VERSION,
        'flags': flags,
        'stress_code': instance.stress_code,
        'end': instance.end,
        'speaker_id': instance.speaker_id,
        'parent_id': instance.parent_id,
        'parent_start': instance.parent_start,
        'phrase_id': instance.phrase_id,
        'phrase_start': instance.phrase_start,
        'overlap_code': instance.overlap_code,
    }
    var = {'label': instance.label}
    return _pack_with_layout(layout, fixed, var, 'syllable')


def unpack_syllable(value_bytes):
    '''Unpack Syllable value bytes to dict.
    layout: layout dict for syllable
    value_bytes: bytes stored in LMDB
    '''
    layout = LAYOUTS['syllable']
    return _unpack_with_layout(layout, value_bytes, 'syllable')


def pack_phone(instance):
    '''Pack Phone value bytes from dict.
    layout: layout dict for phone
    instance: Phone instance with fields matching phone layout
    '''
    layout = LAYOUTS['phone']
    flags = getattr(instance, 'flags', 0)
    fixed = {
        'version': VERSION,
        'flags': flags,
        'position_code': instance.position_code,
        'end': instance.end,
        'speaker_id': instance.speaker_id,
        'parent_id': instance.parent_id,
        'parent_start': instance.parent_start,
        'phrase_id': instance.phrase_id,
        'phrase_start': instance.phrase_start,
        'overlap_code': instance.overlap_code,
    }
    var = {'label': instance.label}
    return _pack_with_layout(layout, fixed, var, 'phone')


def unpack_phone(value_bytes):
    '''Unpack Phone value bytes to dict.
    layout: layout dict for phone
    value_bytes: bytes stored in LMDB
    '''
    layout = LAYOUTS['phone']
    return _unpack_with_layout(layout, value_bytes, 'phone')


def pack_speaker(instance):
    '''Pack Speaker value bytes from dict.
    layout: layout dict for speaker
    instance: Speaker instance with fields matching speaker layout
    '''
    layout = LAYOUTS['speaker']
    flags = getattr(instance, 'flags', 0)
    fixed = {
        'version': VERSION,
        'flags': flags,
        'gender_code': instance.gender_code,
        'age': instance.age,
    }
    var = {
        'name': instance.name,
        'dataset': instance.dataset,
        'dialect': instance.dialect,
        'region': instance.region,
        'language': instance.language,
    }
    return _pack_with_layout(layout, fixed, var, 'speaker')


def unpack_speaker(value_bytes):
    '''Unpack Speaker value bytes to dict.
    layout: layout dict for speaker
    value_bytes: bytes stored in LMDB
    '''
    layout = LAYOUTS['speaker']
    return _unpack_with_layout(layout, value_bytes, 'speaker')

# --- internal helper functions for packing/unpacking with layouts ---

def _pack_str(text, bits):
    '''Pack a UTF-8 string with u8/u16 length prefix.
    text: string (None becomes '')
    bits: length prefix size (8 or 16)
    '''
    if text is None:
        text = ''
    b = text.encode('utf-8')

    if bits == 8:
        if len(b) > 0xFF:
            raise ValueError('string too long for u8 length prefix')
        return _U8.pack(len(b)) + b

    if bits == 16:
        if len(b) > 0xFFFF:
            raise ValueError('string too long for u16 length prefix')
        return _U16.pack(len(b)) + b

    raise ValueError('bits must be 8 or 16')


def _unpack_str(buf, pos, bits):
    '''Unpack a UTF-8 string with u8/u16 length prefix.
    buf: bytes
    pos: current offset in buf
    bits: length prefix size (8 or 16)
    '''
    if bits == 8:
        if pos + 1 > len(buf):
            raise ValueError('truncated u8 length prefix')
        n = buf[pos]
        pos += 1

    elif bits == 16:
        if pos + 2 > len(buf):
            raise ValueError('truncated u16 length prefix')
        (n,) = _U16.unpack_from(buf, pos)
        pos += 2

    else:
        raise ValueError('bits must be 8 or 16')

    end = pos + n
    if end > len(buf):
        raise ValueError('truncated string payload')

    return buf[pos:end].decode('utf-8'), end


def _prepared(layout, obj_name):
    '''Return the prepared (Struct, fixed fields, var fields, all field
    names) of a layout.
    Prepared once per layout object; the cache entry keeps the layout
    alive so its id cannot be reused.
    '''
    entry = _PREPARED.get(id(layout))
    if entry is not None and entry[0] is layout: return entry[1]
    var_fields = tuple(_parse_var_fields(layout['fields'], obj_name))
    fixed_fields = tuple(layout['fixed_fields'])
    names = fixed_fields + tuple(name for name, _ in var_fields)
    prepared = (struct.Struct(layout['fixed_fmt']), fixed_fields,
        var_fields, names)
    _PREPARED[id(layout)] = (layout, prepared)
    return prepared


def _parse_var_fields(fields, obj):
    '''Convert layout var field tokens to (name, bits) list.
    fields: list of tokens like 'u16str:label'
    obj: class name for errors
    '''
    out = []
    for token in fields:
        if token.startswith('u8str:'):
            out.append((token.split(':', 1)[1], 8))
        elif token.startswith('u16str:'):
            out.append((token.split(':', 1)[1], 16))
        else:
            raise ValueError(f'{obj}: unsupported token {token}')
    return out


def _pack_with_layout(layout, fixed, var, obj_name):
    '''Pack bytes for one record according to layout dict.
    layout: dict with fixed_fmt, fixed_fields, fields
    fixed: dict of fixed field values in fixed_fields order
    var: dict of variable string values
    obj_name: string used in error messages
    '''
    fixed_struct, fixed_fields, var_fields, _ = _prepared(layout, obj_name)

    values = []
    for name in fixed_fields:
        if name not in fixed:
            raise KeyError(f'{obj_name}: missing fixed field {name}')
        values.append(fixed[name])

    out = fixed_struct.pack(*values)

    for name, bits in var_fields:
        out += _pack_str(var.get(name, ''), bits)

    return out


def _unpack_with_layout(layout, value_bytes, obj_name):
    '''Unpack bytes for one record according to layout dict.
    layout: dict with fixed_fmt, fixed_fields, fields
    value_bytes: bytes stored in LMDB
    obj_name: string used in error messages
    '''
    names = _prepared(layout, obj_name)[3]
    values = _unpack_values(layout, value_bytes, obj_name)
    return dict(zip(names, values))


def _unpack_values(layout, value_bytes, obj_name):
    '''Unpack one record to a tuple: fixed fields, then variable
    fields.
    '''
    fixed_struct, fixed_fields, var_fields, _ = _prepared(layout, obj_name)

    fixed_len = fixed_struct.size
    if len(value_bytes) < fixed_len:
        raise ValueError(f'{obj_name}: value too short for fixed header')

    values = fixed_struct.unpack_from(value_bytes)
    pos = fixed_len
    var_values = []
    for name, bits in var_fields:
        text, pos = _unpack_str(value_bytes, pos, bits)
        var_values.append(text)

    if pos != len(value_bytes):
        raise ValueError(f'{obj_name}: trailing bytes not described by layout')

    return values + tuple(var_values)


def record_layout(object_type):
    '''Prepared (Struct of the fixed part, fixed field names, variable
    (name, bits) fields) of an object type's record.'''
    name = object_type.lower()
    layout = LAYOUTS.get(name)
    if layout is None:
        raise ValueError(f'Unsupported object type: {object_type}')
    return _prepared(layout, name)[:3]


def unpack_values(object_type, value_bytes):
    '''Unpack value bytes to a tuple: fixed fields, then variable fields.
    Same checks as unpack_instance, without building a dict.
    '''
    name = object_type.lower()
    layout = LAYOUTS.get(name)
    if layout is None:
        raise ValueError(f'Unsupported object type: {object_type}')
    return _unpack_values(layout, value_bytes, name)



# --- layout definitions for each class ---

def speaker_layout():
    fixed_specs = []
    for name in 'version flags gender_code age'.split():
        fixed_specs.append({'name': name, 'kind': 'int', 'bits': 8})
    variable_specs = []
    for name in 'name dataset dialect region language'.split():
        variable_specs.append({'name': name, 'kind': 'str', 'bits': 16})
    return build_layout(fixed_specs=fixed_specs, variable_specs=variable_specs)

def audio_layout():
    fixed_specs = []
    for name in 'version flags n_channels'.split():
        fixed_specs.append({'name': name, 'kind': 'int', 'bits': 8})
    for name in 'duration sample_rate'.split():
        fixed_specs.append({'name': name, 'kind': 'int', 'bits': 32})
    variable_specs = []
    for name in 'filename dialect language dataset'.split():
        variable_specs.append({'name': name, 'kind': 'str', 'bits': 16})
    return build_layout(fixed_specs=fixed_specs, variable_specs=variable_specs)

def marker_layout():
    fixed_specs = []
    for name in ('version', 'flags'):
        fixed_specs.append({'name': name, 'kind': 'int', 'bits': 8})
    fixed_specs.append({'name': 'end', 'kind': 'int', 'bits': 32})
    fixed_specs.append({'name': 'speaker_id', 'kind': 'bytes', 'n_bytes': 8})
    fixed_specs.append({'name': 'phrase_id', 'kind': 'bytes', 'n_bytes': 8})
    fixed_specs.append({'name': 'phrase_start', 'kind': 'int', 'bits': 32})
    variable_specs = [{'name': 'label', 'kind': 'str', 'bits': 16}]
    return build_layout(fixed_specs=fixed_specs, variable_specs=variable_specs)


def phrase_layout():
    fixed_specs = []
    for name in 'version flags overlap_code'.split():
        fixed_specs.append({'name': name, 'kind': 'int', 'bits': 8})
    fixed_specs.append({'name': 'end', 'kind': 'int', 'bits': 32})
    fixed_specs.append({'name': 'speaker_id', 'kind': 'bytes', 'n_bytes': 8})
    variable_specs = []
    variable_specs.append({'name': 'label', 'kind': 'str', 'bits': 16})
    variable_specs.append({'name': 'filename', 'kind': 'str', 'bits': 16})
    return build_layout(fixed_specs=fixed_specs, variable_specs=variable_specs)

def word_layout():
    fixed_specs = []
    for name in 'version flags overlap_code'.split():
        fixed_specs.append({'name': name, 'kind': 'int', 'bits': 8})
    fixed_specs.append({'name': 'end', 'kind': 'int', 'bits': 32})
    fixed_specs.append({'name': 'parent_start', 'kind': 'int', 'bits': 32})
    for name in 'speaker_id parent_id'.split():
        fixed_specs.append({'name': name, 'kind': 'bytes', 'n_bytes': 8})
    variable_specs = []
    for name in 'label ipa'.split():
        variable_specs.append({'name': name, 'kind': 'str', 'bits': 16})
    return build_layout(fixed_specs=fixed_specs, variable_specs=variable_specs)

def syllable_layout():
    fixed_specs = []
    for name in 'version flags stress_code overlap_code'.split():
        fixed_specs.append({'name': name, 'kind': 'int', 'bits': 8})
    fixed_specs.append({'name': 'end', 'kind': 'int', 'bits': 32})
    fixed_specs.append({'name': 'parent_start', 'kind': 'int', 'bits': 32})
    fixed_specs.append({'name': 'phrase_start', 'kind': 'int', 'bits': 32})
    for name in 'speaker_id parent_id phrase_id'.split():
        fixed_specs.append({'name': name, 'kind': 'bytes', 'n_bytes': 8})
    variable_specs = []
    variable_specs.append({'name': 'label', 'kind': 'str', 'bits': 16})
    return build_layout(fixed_specs=fixed_specs, variable_specs=variable_specs)

def phone_layout():
    fixed_specs = []
    for name in 'version flags position_code overlap_code'.split():
        fixed_specs.append({'name': name, 'kind': 'int', 'bits': 8})
    fixed_specs.append({'name': 'end', 'kind': 'int', 'bits': 32})
    fixed_specs.append({'name': 'parent_start', 'kind': 'int', 'bits': 32})
    fixed_specs.append({'name': 'phrase_start', 'kind': 'int', 'bits': 32})
    for name in 'speaker_id parent_id phrase_id'.split():
        fixed_specs.append({'name': name, 'kind': 'bytes', 'n_bytes': 8})
    variable_specs = []
    variable_specs.append({'name': 'label', 'kind': 'str', 'bits': 8})
    return build_layout(fixed_specs=fixed_specs, variable_specs=variable_specs)


def field_token(name, kind, bits=16, variable=False, signed=False, n_bytes=8):
    '''Build a fixed fmt token or a variable field token for a field.
    name: field name (e.g. 'age_years', 'label', 'speaker_uuid')
    kind: 'int', 'str', or 'bytes'
    bits: integer size in bits for int/str length (8, 16, 32, 64)
    variable: if True, return a variable token like 'u16str:label'
    signed: if True, use signed int for fixed ints (ignored for variable tokens)
    n_bytes: size for fixed bytes fields (e.g. 8 for UUID)
    '''
    if variable:
        if kind == 'str':
            if bits not in (8, 16, 32):
                raise ValueError('str bits must be 8, 16, or 32')
            return f'u{bits}str:{name}'
        if kind == 'bytes':
            if bits not in (8, 16, 32):
                raise ValueError('bytes bits must be 8, 16, or 32')
            return f'u{bits}bytes:{name}'
        raise ValueError('variable tokens support kind=str or kind=bytes')

    if kind == 'int':
        if bits == 8:
            return 'b' if signed else 'B'
        if bits == 16:
            return 'h' if signed else 'H'
        if bits == 32:
            return 'i' if signed else 'I'
        if bits == 64:
            return 'q' if signed else 'Q'
        raise ValueError('int bits must be 8, 16, 32, or 64')

    if kind == 'bytes':
        if n_bytes <= 0:
            raise ValueError('n_bytes must be > 0')
        return f'{n_bytes}s'

    raise ValueError('kind must be int, str, or bytes')

def build_layout(byte_order='>', fixed_specs=None, variable_specs=None):
    '''Build a layout dict from fixed and variable field specs.
    byte_order: endianness prefix for struct fmt (e.g. '>')
    fixed_specs: list of field spec dicts for fixed header
    variable_specs: list of field spec dicts for variable fields
    '''
    if fixed_specs is None:
        fixed_specs = []
    if variable_specs is None:
        variable_specs = []

    fixed_tokens = [byte_order]
    fixed_fields = []
    for spec in fixed_specs:
        name = spec['name']
        kind = spec['kind']
        bits = spec.get('bits', 16)
        signed = spec.get('signed', False)
        n_bytes = spec.get('n_bytes', 8)
        token = field_token(name, kind, bits=bits, variable=False,
                            signed=signed, n_bytes=n_bytes)
        fixed_tokens.append(token)
        fixed_fields.append(name)

    fields = []
    for spec in variable_specs:
        name = spec['name']
        kind = spec['kind']
        bits = spec.get('bits', 16)
        token = field_token(name, kind, bits=bits, variable=True)
        fields.append(token)

    return {
        'fixed_fmt': ''.join(fixed_tokens),
        'fixed_fields': fixed_fields,
        'fields': fields,
    }



LAYOUTS = {
    'audio': audio_layout(),
    'marker': marker_layout(),
    'speaker': speaker_layout(),
    'phrase': phrase_layout(),
    'word': word_layout(),
    'syllable': syllable_layout(),
    'phone': phone_layout(),
}

PACKERS = {'audio': pack_audio, 'marker': pack_marker,
    'speaker': pack_speaker, 'phrase': pack_phrase, 'word': pack_word,
    'syllable': pack_syllable, 'phone': pack_phone}

UNPACKERS = {'audio': unpack_audio, 'marker': unpack_marker,
    'speaker': unpack_speaker, 'phrase': unpack_phrase, 'word': unpack_word,
    'syllable': unpack_syllable, 'phone': unpack_phone}
