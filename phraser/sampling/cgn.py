'''Select CGN recordings using the comp-X/nl-or-vl directory layout, and
test CGN AWD word labels for lexicon building (see build_word_lexicon's
exclude argument).
'''

from pathlib import Path

from dutch_text_clean import clean

from . import _selection as selection


def _recording_metadata(filename):
    '''Validate the CGN component and variant in a recording path.'''
    path = Path(filename)
    component = path.parent.parent.name
    variant = path.parent.name
    if (not component.startswith('comp-') or len(component) != 6
        or component[-1] not in 'abcdefghijklmno'
        or variant not in ('nl', 'vl')):
        raise ValueError(f'unrecognized CGN recording path: {filename}')
    return component[-1], variant


def select_audios(audios=None, store=None, components=None, variant=None):
    '''Return CGN recordings matching component and variant restrictions.
    audios:      source recordings; None loads all audios from store
    store:       open Store, required when audios is None
    components:  included component letters, e.g. 'befg'; None allows all
    variant:     nl or vl; None allows both

    Validate every input path against comp-X/{nl,vl}/filename. Return all
    matches in key order; pass them to a sampling function or material copy.
    This uses paths rather than Audio.language, which is normally nld.
    '''
    if components is not None:
        components = set(components)
        if not components or not components <= set('abcdefghijklmno'):
            raise ValueError('components must contain CGN letters a through o')
    if variant is not None and variant not in ('nl', 'vl'):
        raise ValueError('variant must be nl, vl, or None')
    selected = []
    for audio in selection.get_audios(audios, store):
        component, recording_variant = _recording_metadata(audio.filename)
        if components is not None and component not in components: continue
        if variant is not None and recording_variant != variant: continue
        selected.append(audio)
    return sorted(selected, key=lambda audio: audio.key)


MARKERS = ('xxx', 'ggg')
UNRELIABLE_STAR_CODES = ('*x', '*a')


def is_unusable_label(label):
    '''Whether a CGN AWD word label is not a usable word token: unreliable
    segmentation (! prefix), a star code, several words, the shared plosive
    segment _, a marker (xxx, ggg in any case) or an unfinished word (dash).
    '''
    if label.startswith('!') or '*' in label or ' ' in label: return True
    if label == '_' or label.lower() in MARKERS: return True
    return clean.is_partial(label)


def is_non_lexical_label(label):
    '''Whether a label holds only filled pauses, backchannels or markers.'''
    return clean.is_non_lexical(label.lower())


def is_unreliable_label(label):
    '''Whether a label marks speech whose alignment or identity is unreliable:
    ! prefix, xxx or ggg, or star code *x (uncertain) or *a (interrupted).
    '''
    if label.startswith('!'): return True
    if label.lower() in MARKERS: return True
    return any(code in label for code in UNRELIABLE_STAR_CODES)


def unusable_word(word, previous, next_word):
    '''Exclude condition: the word label is unusable.'''
    return is_unusable_label(word.label)


def non_lexical_word(word, previous, next_word):
    '''Exclude condition: the word label is non-lexical.'''
    return is_non_lexical_label(word.label)


def touches_unreliable_word(word, previous, next_word):
    '''Exclude condition: an adjacent word with an unreliable label ends
    where the word starts or starts where it ends.
    '''
    if previous is not None and previous.end == word.start:
        if is_unreliable_label(previous.label): return True
    if next_word is not None and next_word.start == word.end:
        if is_unreliable_label(next_word.label): return True
    return False


def word_exclusions():
    '''Return the CGN word exclude conditions with their stage names.'''
    return {'Unusable label': unusable_word,
        'Non-lexical label': non_lexical_word,
        'Touches an unreliable word': touches_unreliable_word}
