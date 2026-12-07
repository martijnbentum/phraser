'''Audio loading, sample selection, and file metadata helpers.'''

import math

import librosa
import soundfile


def time_to_samples(time, sr):
    '''Convert seconds to a sample index.'''
    return int(time * sr)


def select_samples(signal, sr, start, end):
    start = time_to_samples(start, sr)
    end = time_to_samples(end, sr)
    return signal[start:end]


def item_to_samples(item, signal, sr):
    return select_samples(signal, sr, item.start_time, item.end_time)


def load_audio_file(file_path, sample_rate=16000, start=0.0, end=None):
    '''Load an audio file and return its mono signal and sample rate.'''
    if end: duration = end - start
    else: duration = None
    signal, sr = librosa.load(
        file_path, sr=sample_rate, offset=start, duration=duration)
    return signal, sr


def load_audio(audio, start=0.0, end=None):
    '''Load an Audio object's file and return its signal and sample rate.'''
    return load_audio_file(
        audio.filename, audio.sample_rate, start=start, end=end)


def load_audio_samples(file_path, start_sample=None, stop_sample=None):
    '''Load an exact mono sample range without resampling.

    file_path:       path to the audio file
    start_sample:    inclusive sample index; the recording start when None
    stop_sample:     exclusive sample index; the recording end when None
    '''
    signal, sample_rate = soundfile.read(
        file_path, start=start_sample, stop=stop_sample, dtype='float32')
    if signal.ndim > 1: signal = signal.mean(axis=1)
    return signal, sample_rate


def audio_info(filename):
    '''Return filename, n_channels, sample_rate and duration (ms) of a file.
    The duration is the frame count over the sample rate, rounded up to a
    whole millisecond, so it covers the last sample.
    '''
    filename = str(filename)
    info = soundfile.info(filename)
    duration = math.ceil(info.frames * 1000 / info.samplerate)
    return dict(filename=filename, n_channels=info.channels,
        sample_rate=info.samplerate, duration=duration)
