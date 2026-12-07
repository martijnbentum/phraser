import tempfile
import unittest
import wave
from pathlib import Path

import soundfile

from phraser.audio import audio_info


def write_wav(path, n_frames, sample_rate=16000):
    with wave.open(str(path), 'wb') as wav:
        wav.setnchannels(1)
        wav.setsampwidth(2)
        wav.setframerate(sample_rate)
        wav.writeframes(bytes(2 * n_frames))


class TestAudioInfo(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.root = Path(self.directory.name)

    def tearDown(self):
        self.directory.cleanup()

    def test_duration_is_rounded_up_to_a_whole_millisecond(self):
        path = self.root / 'short.wav'
        write_wav(path, 8001)
        self.assertEqual(audio_info(path)['duration'], 501)
        write_wav(path, 8000)
        self.assertEqual(audio_info(path)['duration'], 500)

    def test_metadata(self):
        path = self.root / 'short.wav'
        write_wav(path, 8000)
        filename = str(path)
        info = audio_info(path)
        expected = dict(filename=filename, n_channels=1, sample_rate=16000,
            duration=500)
        self.assertEqual(info, expected)

    def test_reads_a_law_telephone_audio(self):
        path = self.root / 'alaw.wav'
        filename = str(path)
        soundfile.write(filename, [0.0] * 4000, 8000, subtype='ALAW')
        self.assertEqual(audio_info(path)['duration'], 500)


if __name__ == '__main__':
    unittest.main()
