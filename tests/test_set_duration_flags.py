from contextlib import redirect_stdout
import io
import json
from pathlib import Path

from test_audit import AuditCase

from phraser import Store
from phraser.storage import struct_value
from scripts.set_duration_flags import set_duration_flags


class TestSetDurationFlags(AuditCase):
    def population(self):
        phones = []
        for index in range(6):
            start = index * 1000
            end = start + (900 if index == 5 else 50)
            _, _, _, children = self.make_tree(start=start,
                phone_spans=[(start, end)])
            phones.extend(children)
        return phones

    def run_flags(self):
        self.store.close()
        output = Path(self.directory.name) / 'flags'
        with redirect_stdout(io.StringIO()):
            result = set_duration_flags(self.path, output, min_count=3)
        return result, output

    def stored_phones(self, phones):
        store = Store(self.path, prepare_queries=False)
        self.addCleanup(store.close)
        return [store.load(phone.key) for phone in phones]

    def test_writes_judgments_and_verifies_them(self):
        phones = self.population()
        result, output = self.run_flags()
        self.assertEqual(result['status'], 'verified')
        saved = json.loads((output / 'result.json').read_text())
        self.assertEqual(saved['rows_changed'], result['rows_changed'])
        stored = self.stored_phones(phones)
        states = [phone.duration_outlier for phone in stored]
        self.assertEqual(states[-1], 'long')
        self.assertEqual(states[:-1], ['within_range'] * 5)
        self.assertEqual(result['stored']['phone']['long'], 1)

    def test_timing_uncertain_stays_unset_and_other_bits_stay(self):
        phones = self.population()
        phones[0].timing_uncertain = True
        phones[0].shared_phone = True
        self.store.DB.write(phones[0].key, struct_value.pack_instance(
            phones[0]), overwrite=True)
        result, _ = self.run_flags()
        first = self.stored_phones(phones)[0]
        self.assertEqual(first.duration_outlier, 'unset')
        self.assertTrue(first.timing_uncertain and first.shared_phone)
        self.assertEqual(result['judged']['phone']['timing_uncertain'], 1)

    def test_existing_output_directory_is_refused(self):
        self.population()
        output = Path(self.directory.name) / 'flags'
        output.mkdir()
        self.store.close()
        with self.assertRaises(FileExistsError):
            set_duration_flags(self.path, output, min_count=3)
