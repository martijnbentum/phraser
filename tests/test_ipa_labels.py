import json
import unittest
from importlib import resources

import phone_mapper

from phraser.phonology.ipa_labels import normalize_ipa_label
from phraser.phonology.ipa_labels import normalize_ipa_sequence
from phraser.phonology.phone_features import ENGLISH_VARIETIES


class TestNormalizeIpaLabel(unittest.TestCase):
    def test_affricates_get_tie_bar(self):
        cases = {'tʃ': 't͡ʃ', 'dʒ': 'd͡ʒ', 'ts': 't͡s', 'dz': 'd͡z',
            'tsʲ': 't͡sʲ', 'dzʲ': 'd͡zʲ'}
        for label, expected in cases.items():
            self.assertEqual(normalize_ipa_label(label), expected)

    def test_geminate_affricate_length_moves_to_end(self):
        self.assertEqual(normalize_ipa_label('tːʃ'), 't͡ʃː')
        self.assertEqual(normalize_ipa_label('dːz'), 'd͡zː')

    def test_palatalisation_before_length(self):
        self.assertEqual(normalize_ipa_label('tːʲ'), 'tʲː')

    def test_nfc(self):
        self.assertEqual(normalize_ipa_label('ã'), 'ã')
        self.assertEqual(normalize_ipa_label('ç'), 'ç')

    def test_perispomeni_becomes_tilde(self):
        self.assertEqual(normalize_ipa_label('ə͂'), 'ə̃')

    def test_plain_labels_unchanged(self):
        for label in ('t', 's', 'ʃː', 'aɪ', '(...)', ''):
            self.assertEqual(normalize_ipa_label(label), label)

    def test_sequence(self):
        self.assertEqual(normalize_ipa_sequence('tʃ a'), 't͡ʃ a')

    def test_phone_mapper_phone_labels_normalised(self):
        for id in ('nld', 'deu', 'fra', 'ita', 'spa') + ENGLISH_VARIETIES:
            labels = phone_mapper.language(id).phones
            changed = [k for k in labels if normalize_ipa_label(k) != k]
            self.assertEqual(changed, [], id)

    def test_frozen_table_keys_normalised(self):
        source = resources.files('phraser.phonology.data')
        for path in source.iterdir():
            if not path.name.startswith('ipa_features_'): continue
            keys = json.loads(path.read_text(encoding='utf-8'))
            changed = [k for k in keys if normalize_ipa_label(k) != k]
            self.assertEqual(changed, [], path.name)

    def test_common_voice_maus_labels_normalised(self):
        '''Every table the Common Voice loader uses: the 0.2 WebMAUS
        alphabet per model, the 0.1 table for hun and pol.'''
        from phraser.corpora.common_voice import load_common_voice_to_db
        from phraser.corpora.common_voice import maus_varieties
        from phraser.corpora.common_voice import prepare_common_voice_import
        models = {maus_varieties.maus_variety(iso, '')
            for iso in prepare_common_voice_import.LANGUAGES if iso != 'eng'}
        models |= set(maus_varieties.ENGLISH_ACCENT_TO_MAUS.values())
        for model in sorted(models):
            table = load_common_voice_to_db.maus_mapping(model)
            changed = [v for v in table.values()
                if v is not None and normalize_ipa_label(v) != v]
            self.assertEqual(changed, [], model)

    def test_cgn_labels_normalised(self):
        from phraser.corpora.cgn.build_cgn_awd_textgrid_db import cgn_to_ipa
        changed = [v for v in cgn_to_ipa.values()
            if normalize_ipa_label(v) != v]
        self.assertEqual(changed, [])


if __name__ == '__main__':
    unittest.main()
