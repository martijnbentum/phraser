import hashlib
import os
import struct

from . import struct_helper
from .struct_helper import CLASS_RANK_MAP, RANK_CLASS_MAP

SPEAKER_FMT = struct_helper.make_key_fmt_for_class('speaker')  # '>B8sBB'
AUDIO_FMT   = struct_helper.make_key_fmt_for_class('audio')    # '>B8sB'
SEGMENT_FMT = struct_helper.make_key_fmt_for_class('segment')  # '>B8sBI8s'
TIME_SCAN_FMT = struct_helper.make_key_fmt_for_time_scan()     # '>B8sBI'
SPEAKER_AUDIO_FMT = struct_helper.make_key_fmt_for_class('speaker_audio')#'>8s8s'

LABEL_HASH_LEN = 16  
LABEL_INDEX_LEN =  39

SPEAKER_LEN = struct.calcsize(SPEAKER_FMT)  # 11
AUDIO_LEN   = struct.calcsize(AUDIO_FMT)    # 10
SPEAKER_AUDIO_LEN = struct.calcsize(SPEAKER_AUDIO_FMT)  # 16
SEGMENT_KEY_LENGTH = struct.calcsize(SEGMENT_FMT)  # 22
SEGMENT_LEN = SEGMENT_KEY_LENGTH
TIME_SCAN_LEN = struct.calcsize(TIME_SCAN_FMT)  # 17

SPEAKER_STRUCT = struct.Struct(SPEAKER_FMT)
AUDIO_STRUCT = struct.Struct(AUDIO_FMT)
SEGMENT_STRUCT = struct.Struct(SEGMENT_FMT)
TIME_SCAN_STRUCT = struct.Struct(TIME_SCAN_FMT)
SPEAKER_AUDIO_STRUCT = struct.Struct(SPEAKER_AUDIO_FMT)
_U32 = struct.Struct('>I')

    
EMPTY_ID = b'\x00\x00\x00\x00\x00\x00\x00\x00'


def make_identifier():
    return os.urandom(8)

def instance_to_rank(instance):
    '''Map an object to its single-letter type code.
    Supports: Audio, Phrase, Word, Syllable, Phone.
    '''
    object_type = instance.__class__.__name__
    return CLASS_RANK_MAP[object_type]

def key_to_object_type(key):
    '''Get object type string from LMDB key.
    '''
    rank = key_to_rank(key)
    return RANK_CLASS_MAP[rank]

def key_to_info(key):
    return unpack_key(key)

def key_to_identifier(key):
    '''Get identifier (UUID) from LMDB key.
    '''
    if len(key) == AUDIO_LEN: return key[1:9]
    if len(key) == SPEAKER_LEN: return None
    return key[-8:]
    
def key_to_audio_identifier(key):
    if len(key) == SPEAKER_LEN: return None
    return key[1:9]

def key_to_rank(key):
    '''Get rank (single-letter code) from LMDB key.
    '''
    return key[9]

def key_to_start(key):
    '''Get start time (offset) from a segment LMDB key.
    '''
    return _U32.unpack_from(key, 10)[0]





# -------- pack --------
def instance_to_key(obj):
    uuid = obj.identifier
    if obj.object_type == 'Audio': return pack_audio_key(uuid)
    if obj.object_type == 'Speaker': return pack_speaker_key(uuid)
    rank = CLASS_RANK_MAP[obj.object_type]
    offset = obj.start 
    audio_uuid = obj.audio_id
    return pack_segment_key(audio_uuid, rank, offset, uuid)


def make_time_scan_prefix(audio_uuid, child_class_name, time):
    '''Make key prefix for time scan of segments in an audio.
    audio_uuid: audio UUID
    child_class_name: Word, Syllable, Phone
    time: integer offset in milliseconds
    '''
    child_class_rank = CLASS_RANK_MAP[child_class_name]
    audio_rank = CLASS_RANK_MAP['Audio']
    return TIME_SCAN_STRUCT.pack(audio_rank, 
         audio_uuid, child_class_rank, time)

def make_speaker_scan_prefix(speaker_uuid):
    '''Make key prefix for scan of speaker-audio pairs for a speaker.
    speaker_uuid: speaker UUID
    '''
    return struct.pack('>8s', speaker_uuid)


def speaker_id_to_key(speaker_id):
    '''Make LMDB key for a speaker.
    speaker_id:  speaker UUID
    '''
    return pack_speaker_key(speaker_id)

def pack_speaker_key(speaker_uuid):
    rank = CLASS_RANK_MAP['Speaker']
    return SPEAKER_STRUCT.pack(rank, speaker_uuid, rank, rank)

def speaker_audio_link(speaker, audio):
    return pack_speaker_audio_key(speaker.identifier, audio.identifier)

def pack_speaker_audio_key(speaker_uuid, audio_uuid):
    return SPEAKER_AUDIO_STRUCT.pack(speaker_uuid, audio_uuid)

def audio_id_to_key(audio_id):
    '''Make LMDB key for an audio.
    audio_id:  audio UUID
    '''
    return pack_audio_key(audio_id)

def pack_audio_key(audio_uuid):
    rank = CLASS_RANK_MAP['Audio']
    return AUDIO_STRUCT.pack(rank, audio_uuid, rank)

def pack_audio_scan_prefix(audio_uuid, child_class_name):
    child_class_rank = CLASS_RANK_MAP[child_class_name]
    audio_rank = CLASS_RANK_MAP['Audio']
    return AUDIO_STRUCT.pack(audio_rank, audio_uuid, child_class_rank)


def audio_id_segment_id_class_to_key(audio_id, segment_id, object_type, 
    offset_ms):
    '''Make LMDB key for a segment.
    audio_id:  audio UUID
    segment_id:  segment UUID
    object_type: one of Audio, Phrase, Word, Syllable, Phone
    offset: integer offset in milliseconds
    '''
    rank = CLASS_RANK_MAP[object_type]
    return pack_segment_key(audio_id, rank, offset_ms, segment_id)

def pack_segment_key(audio_uuid, class_rank, offset, segment_uuid):
    if not (0 <= offset <= 0xFFFFFFFF):
        raise ValueError('offset must fit in uint32')

    audio_rank = CLASS_RANK_MAP['Audio']

    return SEGMENT_STRUCT.pack(audio_rank, audio_uuid, 
        class_rank, offset, segment_uuid)
        


# -------- unpack --------
def unpack_prefix(prefix_bytes):
    return struct.unpack(prefix_bytes)

def unpack_key(key_bytes):
    '''Dispatch by length and (for speaker) first byte != AUDIO_RANK.'''
    AUDIO_RANK= CLASS_RANK_MAP['Audio']
    SPEAKER_RANK= CLASS_RANK_MAP['Speaker']
    if not key_bytes:
        raise ValueError('Empty key')

    n = len(key_bytes)

    if n == AUDIO_LEN:
        audio_rank, audio_uuid, rank = AUDIO_STRUCT.unpack(key_bytes)
        if not (audio_rank == AUDIO_RANK == rank):
            raise ValueError('Invalid audio key')
        return {
            'object_type': 'Audio',
            'identifier': audio_uuid,
        }

    if n == SEGMENT_LEN:
        o = SEGMENT_STRUCT.unpack(key_bytes)
        audio_rank, audio_uuid, class_rank, start, segment_uuid = o
        if audio_rank != AUDIO_RANK:
            raise ValueError('Invalid segment key (audio_rank must be 0)')
        return {
            'object_type': RANK_CLASS_MAP[class_rank],
            'audio_id': audio_uuid,
            'start': start,
            'identifier': segment_uuid,
        }

    if n == SPEAKER_LEN:
        speaker_rank, speaker_uuid, _, _ = SPEAKER_STRUCT.unpack(key_bytes)
        if speaker_rank != SPEAKER_RANK:
            m = f'Invalid speaker key (rank must be {struct_helper.SPEAKER_RANK})'
            raise ValueError(m)
        return {
            'object_type': 'Speaker',
            'identifier': speaker_uuid,
        }

    if n == SPEAKER_AUDIO_LEN:
        speaker_uuid, audio_uuid = SPEAKER_AUDIO_STRUCT.unpack(key_bytes)
        return {
            'speaker_id': speaker_uuid,
            'audio_id': audio_uuid,
        }

    if n == TIME_SCAN_LEN:
        o = TIME_SCAN_STRUCT.unpack(key_bytes)
        audio_rank, audio_uuid, child_class_rank, start = o
        object_type = RANK_CLASS_MAP[child_class_rank]
        if audio_rank != AUDIO_RANK:
            raise ValueError('Invalid time scan key (audio_rank must be 0)')
        return {
            'child_object_type': object_type, 
            'start': start,
            'audio_id': audio_uuid,
        }

    if n == LABEL_INDEX_LEN:
        rank = key_bytes[0]
        if rank not in RANK_CLASS_MAP:
            m = f'Invalid label index key (rank {rank} not recognized)'
            raise ValueError(m)
        return {
            'object_type': RANK_CLASS_MAP[rank],
            'label_hash': key_bytes[1:1+LABEL_HASH_LEN],
            'instance_key': key_bytes[1+LABEL_HASH_LEN:],
        }

    raise ValueError(f'Unknown key length: {n}')



def hash_label(label):
    # blake2b is fast and stable
    b = label.encode('utf-8')
    return hashlib.blake2b(b, digest_size=LABEL_HASH_LEN).digest()

def instance_to_label_index_key(instance):
    key = instance_to_key(instance)
    return label_to_label_index_key(instance.label, instance.object_type,
        key)

def label_to_label_index_key(label, object_type, key):
    '''Label-index key from raw row parts (label, type, instance key);
    instance_to_label_index_key for rows not loaded as instances.'''
    rank = CLASS_RANK_MAP[object_type]
    return bytes([rank]) + hash_label(label) + key

def label_to_label_index_prefix(label, object_type):
    rank = CLASS_RANK_MAP[object_type]
    return bytes([rank]) + hash_label(label)

def label_index_key_to_instance_key(key):
    return key[1+LABEL_HASH_LEN:]
    
def label_index_key_to_rank(key):
    return key[0]
