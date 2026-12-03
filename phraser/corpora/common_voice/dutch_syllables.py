'''Check MAUS syllables of Dutch Common Voice words; correct invalid ones.

MAUS's syllable tier (MAS) mostly agrees with syllabifier, but some
syllables have an onset Dutch does not allow (s p r ɔ . ŋ ə, m ɔ . p j ə).
For each word, every MAUS syllable is judged with syllabifier; only
when one is invalid is the word's MAS replaced by the syllabifier's
maximal-onset grouping of its phones. Valid words keep MAUS's syllables,
which split compounds better than maximal onset (n ə s . x ɪ p, not
n ə . s x ɪ p).

Works on an in-memory TextGrid whose labels are already IPA (after
relabel_textgrid), before the segments are built. Returns a Counter of
outcomes per word:

valid                   all MAUS syllables legal, kept
corrected               an invalid syllable; MAS replaced
kept: <reason>          an invalid syllable the syllabifier cannot regroup
                        (no vowel, unknown phone); MAUS syllables kept
'''
from collections import Counter
from types import SimpleNamespace

from syllabifier import analyse_syllable, resyllabify_phones
from textgrid import Interval

from phraser.phonology.syllabify import DUTCH_METHOD

MAS_PAUSE = '<p:>'
MAU_PAUSE = '(...)'
EPSILON = 1e-6


def check_and_correct(tg):
    '''Correct invalid MAUS syllables word by word, in place; return a
    Counter of outcomes.'''
    tiers = dict(zip(tg.getNames(), tg.tiers))
    mas, mau = tiers['MAS'], tiers['MAU']
    counts = Counter()
    for word in tiers['ORT-MAU']:
        if not word.mark: continue
        indices = [i for i, s in enumerate(mas.intervals)
            if _inside(s, word) and s.mark != MAS_PAUSE]
        if not indices: continue
        phones = [p for p in mau.intervals
            if _inside(p, word) and p.mark != MAU_PAUSE]
        syllables = [mas.intervals[i] for i in indices]
        if all(_is_valid(s, phones) for s in syllables):
            counts['valid'] += 1
            continue
        try: groups = _regroup(phones)
        except ValueError as e:
            counts[f'kept: {e}'] += 1
            continue
        if not _contiguous(indices):
            counts['kept: syllables not contiguous'] += 1
            continue
        mas.intervals[indices[0]:indices[-1] + 1] = [_interval(group)
            for group in groups]
        counts['corrected'] += 1
    return counts


def _inside(interval, word):
    return (interval.minTime >= word.minTime - EPSILON
        and interval.maxTime <= word.maxTime + EPSILON)


def _is_valid(syllable, phones):
    labels = [p.mark for p in phones if _inside(p, syllable)]
    phone_objects = [SimpleNamespace(label=label) for label in labels]
    return analyse_syllable(SimpleNamespace(phones=phone_objects), 'nl',
        DUTCH_METHOD).ok


def _regroup(phones):
    '''Group MAU intervals into syllables; raises ValueError when the
    syllabifier cannot (no vowel, unknown phone).'''
    wrapped = [SimpleNamespace(label=p.mark, interval=p) for p in phones]
    return [[w.interval for w in group]
        for group in resyllabify_phones(wrapped, 'nl', DUTCH_METHOD)]


def _contiguous(indices):
    return indices == list(range(indices[0], indices[-1] + 1))


def _interval(group):
    label = ' '.join(p.mark for p in group)
    return Interval(group[0].minTime, group[-1].maxTime, label)
