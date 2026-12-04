'''Phone lookups in phone_mapper: the phone, its type and its features.

phone_mapper owns the phones, their distinctive features and the feature
order (phone_mapper docs/design.md); phraser only looks them up. A phone
is found by its label and its phone_mapper language: the audio's language
(ISO 639-3, Dutch when empty), for English the variety in Audio.dialect
(eng-US, eng-GB, eng-AU, eng-NZ, eng-SC).

Hungarian and Polish are not in phone_mapper 0.2 yet. Until they are,
phraser keeps their frozen tables (data/ipa_features_<iso>.json) for the
phone type only (vowel or consonant, used for syllable positions); their
phones have no phone_mapper phone and no feature vector. Remove the
tables when phone_mapper covers both languages.
'''
import json
from functools import lru_cache
from importlib import resources

import phone_mapper
from phone_mapper.features import FEATURE_ORDER

DATA_PACKAGE = 'phraser.phonology.data'
DEFAULT_LANGUAGE = 'nld'
PHONE_MAPPER_LANGUAGES = ('nld', 'deu', 'eng', 'fra', 'ita', 'spa')
ENGLISH_VARIETIES = ('eng-US', 'eng-GB', 'eng-AU', 'eng-NZ', 'eng-SC')
FROZEN_LANGUAGES = ('hun', 'pol')
LANGUAGES = PHONE_MAPPER_LANGUAGES + FROZEN_LANGUAGES
# phone_mapper category -> phraser phone type
CATEGORY_TYPES = {'vowel': 'vowel', 'diphthong': 'vowel',
    'consonant': 'consonant', 'non-speech': 'other'}


def resolve_language(language=None):
    '''Return the ISO code of a language: '' or None -> Dutch.
    Raises ValueError for a language phraser has no phones for.'''
    if not language: return DEFAULT_LANGUAGE
    if language in LANGUAGES: return language
    m = f'no phones for language {language!r}; known: {", ".join(LANGUAGES)}'
    raise ValueError(m)


def phone_mapper_id(language=None, dialect=''):
    '''Return the phone_mapper language for an audio's language and
    dialect, or None for a language with a frozen table (hun, pol).
    English needs its variety in dialect.'''
    language = resolve_language(language)
    if language in FROZEN_LANGUAGES: return None
    if language != 'eng': return language
    if dialect in ENGLISH_VARIETIES: return dialect
    m = f'English needs a variety in dialect ({", ".join(ENGLISH_VARIETIES)})'
    raise ValueError(f'{m}, got {dialect!r}')


def get_phone(label, id):
    '''Return the phone_mapper Phone for a label in a phone_mapper
    language, or None for an unknown label or id None.'''
    if id is None: return None
    return phone_mapper.language(id).phones.get(label)


def get_feature_vector(label, language=None, dialect=''):
    '''Return the phone's features as a tuple of +1/-1/0 in FEATURE_ORDER,
    or None for an unknown or non-speech label.'''
    return _feature_vector(label, phone_mapper_id(language, dialect))


@lru_cache(maxsize=None)
def _feature_vector(label, id):
    phone = get_phone(label, id)
    if phone is None or phone.features is None: return None
    return tuple(phone.features.vector())


@lru_cache(maxsize=None)
def load_frozen_types(language):
    '''Return {label: 'vowel'|'consonant'} from a frozen table (hun, pol).'''
    name = f'ipa_features_{language}.json'
    source = resources.files(DATA_PACKAGE).joinpath(name)
    with source.open(encoding='utf-8') as f:
        return {label: info['type'] for label, info in json.load(f).items()}
