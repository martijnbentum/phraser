import types
import unittest

import phone_mapper
import syllabifier

from phraser.corpora.cgn.build_cgn_awd_textgrid_db import cgn_to_ipa
from phraser.models import Phone
from phraser.phonology import phone_features
from phraser.phonology.phone_types import (OTHER_PHONE_LABELS, PHONE_TYPES,
    get_phone_types)


def make_phone(label, language='nld', dialect=''):
    '''A stand-in phone whose audio has a language and dialect.'''
    audio = types.SimpleNamespace(language=language, dialect=dialect)
    phone = types.SimpleNamespace(label=label, audio=audio)
    phone.language = Phone.language.fget(phone)
    phone.phone_mapper_language = Phone.phone_mapper_language.fget(phone)
    phone.ipa_phone = Phone.ipa_phone.fget(phone)
    phone.linguistic_features = Phone.linguistic_features.fget(phone)
    return phone


class TestPhoneMapperId(unittest.TestCase):
    def test_language_is_its_own_id(self):
        for language in ('nld', 'deu', 'fra', 'ita', 'spa'):
            self.assertEqual(phone_features.phone_mapper_id(language),
                language)

    def test_empty_language_is_dutch(self):
        self.assertEqual(phone_features.phone_mapper_id(''), 'nld')
        self.assertEqual(phone_features.phone_mapper_id(None), 'nld')

    def test_dutch_dialect_ignored(self):
        self.assertEqual(phone_features.phone_mapper_id('nld', 'nl-BE'),
            'nld')

    def test_english_uses_variety(self):
        self.assertEqual(phone_features.phone_mapper_id('eng', 'eng-GB'),
            'eng-GB')

    def test_english_without_variety_raises(self):
        with self.assertRaises(ValueError):
            phone_features.phone_mapper_id('eng', '')

    def test_frozen_languages_have_no_id(self):
        self.assertIsNone(phone_features.phone_mapper_id('hun'))
        self.assertIsNone(phone_features.phone_mapper_id('pol'))

    def test_unknown_language_raises(self):
        with self.assertRaises(ValueError):
            phone_features.phone_mapper_id('tur')


class TestFeatureVector(unittest.TestCase):
    def test_vector_is_phone_mapper_features(self):
        phone = phone_mapper.language('nld').phones['p']
        self.assertEqual(phone_features.get_feature_vector('p'),
            tuple(phone.features.vector()))
        self.assertEqual(len(phone_features.get_feature_vector('p')),
            len(phone_features.FEATURE_ORDER))

    def test_feature_order_is_phone_mapper_order(self):
        self.assertIs(phone_features.FEATURE_ORDER,
            phone_mapper.features.FEATURE_ORDER)

    def test_unknown_or_non_speech_label_returns_none(self):
        for label in ('', '(..)', 'nope'):
            self.assertIsNone(phone_features.get_feature_vector(label))

    def test_english_vector_depends_on_variety(self):
        us = phone_features.get_feature_vector('ɛ', 'eng', 'eng-US')
        au = phone_features.get_feature_vector('ɛ', 'eng', 'eng-AU')
        self.assertNotEqual(us, au)

    def test_frozen_language_has_no_vector(self):
        self.assertIsNone(phone_features.get_feature_vector('ɕ', 'pol'))


class TestPhoneTypes(unittest.TestCase):
    def test_types_follow_phone_mapper_categories(self):
        for language in ('nld', 'deu', 'fra', 'ita', 'spa'):
            types_ = get_phone_types(language)
            for label, phone in phone_mapper.language(language).phones.items():
                expected = phone_features.CATEGORY_TYPES[phone.category]
                self.assertEqual(types_[label], expected, (language, label))

    def test_diphthong_is_vowel(self):
        self.assertEqual(PHONE_TYPES['ɛi'], 'vowel')

    def test_english_covers_every_variety(self):
        types_ = get_phone_types('eng')
        for id in phone_features.ENGLISH_VARIETIES:
            for label in phone_mapper.language(id).phones:
                self.assertIn(label, types_, (id, label))

    def test_frozen_tables_load(self):
        for language in phone_features.FROZEN_LANGUAGES:
            types_ = get_phone_types(language)
            self.assertEqual(types_['s'], 'consonant')
            for label in OTHER_PHONE_LABELS:
                self.assertEqual(types_[label], 'other')

    def test_placeholders_are_other(self):
        for label in OTHER_PHONE_LABELS:
            self.assertEqual(PHONE_TYPES[label], 'other')

    def test_dutch_table_is_default(self):
        self.assertIs(PHONE_TYPES, get_phone_types('nld'))
        self.assertIs(PHONE_TYPES, get_phone_types(None))

    def test_cgn_to_ipa_values_are_dutch_phones(self):
        for label in set(cgn_to_ipa.values()):
            self.assertIn(PHONE_TYPES.get(label), ('vowel', 'consonant'),
                label)

    def test_cgn_to_ipa_values_known_to_the_syllabifier(self):
        for label in set(cgn_to_ipa.values()):
            if PHONE_TYPES[label] != 'vowel': continue
            groups = syllabifier.resyllabify_phones([label], 'nl')
            self.assertEqual(groups, [[label]], label)
        consonants = [l for l in set(cgn_to_ipa.values())
            if PHONE_TYPES[l] == 'consonant']
        for label in consonants:
            groups = syllabifier.resyllabify_phones([label, 'ɑ'], 'nl')
            self.assertEqual(sum(len(g) for g in groups), 2, label)


class TestPhoneProperties(unittest.TestCase):
    def test_features_not_persisted_metadata(self):
        for name in ('ipa_phone', 'linguistic_features'):
            self.assertNotIn(name, Phone.METADATA_FIELDS)

    def test_ipa_phone_is_phone_mapper_phone(self):
        phone = make_phone('aː')
        self.assertIs(phone.ipa_phone,
            phone_mapper.language('nld').phones['aː'])

    def test_ipa_phone_english_variety(self):
        phone = make_phone('ɛ', 'eng', 'eng-AU')
        self.assertEqual(phone.ipa_phone.language, 'eng-AU')

    def test_ipa_phone_none_for_unknown_label_and_frozen_language(self):
        self.assertIsNone(make_phone('nope').ipa_phone)
        self.assertIsNone(make_phone('ɕ', 'pol').ipa_phone)

    def test_no_audio_is_dutch(self):
        phone = types.SimpleNamespace(audio=None)
        self.assertEqual(Phone.language.fget(phone), 'nld')
        self.assertEqual(Phone.phone_mapper_language.fget(phone), 'nld')

    def test_linguistic_features(self):
        features = make_phone('p').linguistic_features
        self.assertEqual(features['voice'], '-')
        self.assertIsNone(make_phone('(..)').linguistic_features)

    def test_linguistic_features_vector(self):
        phone = make_phone('p')
        self.assertEqual(Phone.linguistic_features_vector.fget(phone),
            phone_features.get_feature_vector('p'))
        self.assertIsNone(Phone.linguistic_features_vector.fget(
            make_phone('nope')))

    def test_linguistic_features_names(self):
        self.assertIs(Phone.linguistic_features_names.fget(make_phone('p')),
            phone_features.FEATURE_ORDER)

    def test_type(self):
        self.assertEqual(Phone.type.fget(make_phone('p')), 'consonant')
        self.assertEqual(Phone.type.fget(make_phone('ɛi')), 'vowel')
        self.assertEqual(Phone.type.fget(make_phone('')), 'other')
        self.assertIsNone(Phone.type.fget(make_phone('nope')))
        self.assertEqual(Phone.type.fget(make_phone('ɕ', 'pol')),
            'consonant')


if __name__ == '__main__':
    unittest.main()
