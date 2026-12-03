import unittest

from phone_mapper import language

from phraser.corpora.common_voice import maus_varieties as m


class TestMausVariety(unittest.TestCase):
    def test_other_languages_are_their_own_model(self):
        for iso in ('nld', 'deu', 'fra', 'ita', 'spa', 'hun', 'pol'):
            self.assertEqual(m.maus_variety(iso, 'anything'), iso)

    def test_english(self):
        self.assertEqual(m.maus_variety('eng', ''), 'eng-US')
        self.assertEqual(m.maus_variety('eng', 'indian'), 'eng-GB')
        self.assertEqual(m.maus_variety('eng', 'newzealand'), 'eng-NZ')

    def test_unknown_accent_raises(self):
        with self.assertRaises(ValueError):
            m.maus_variety('eng', 'England English')

    def test_every_variety_has_a_webmaus_alphabet(self):
        for variety in set(m.ENGLISH_ACCENT_TO_MAUS.values()):
            self.assertTrue(language(variety).webmaus_sampa.labels())


if __name__ == '__main__':
    unittest.main()
