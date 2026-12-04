from functools import lru_cache

import phone_mapper

from . import phone_features


OTHER_PHONE_LABELS = ('', '(..)')


def load_phone_types(language=None):
    '''Return {label: 'vowel'|'consonant'|'other'} for a language: its
    phone_mapper phones (diphthongs are vowels, non-speech labels other;
    English: the phones of all varieties), the frozen table for hun and
    pol, plus the placeholder labels as other. '' or None means Dutch.'''
    return dict(get_phone_types(language))


def get_phone_types(language=None):
    '''Cached {label: type} mapping for a language; do not mutate it.'''
    return _phone_types(phone_features.resolve_language(language))


@lru_cache(maxsize=None)
def _phone_types(language):
    if language in phone_features.FROZEN_LANGUAGES:
        phone_types = dict(phone_features.load_frozen_types(language))
    else:
        phone_types = {}
        ids = (phone_features.ENGLISH_VARIETIES if language == 'eng'
            else (language,))
        for id in ids:
            for label, phone in phone_mapper.language(id).phones.items():
                phone_types[label] = phone_features.CATEGORY_TYPES[
                    phone.category]
    for label in OTHER_PHONE_LABELS:
        phone_types[label] = 'other'
    return phone_types


# Dutch table, kept for callers that only handle Dutch (CGN, syllabify).
PHONE_TYPES = get_phone_types(phone_features.DEFAULT_LANGUAGE)
