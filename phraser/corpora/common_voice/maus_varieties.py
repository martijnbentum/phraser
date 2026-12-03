'''The WebMAUS model (phone_mapper language) behind a Common Voice clip.

The labels of a Common Voice TextGrid are in the alphabet of the WebMAUS
model that aligned the clip. For English the model was chosen per clip from
the accent column of validated.tsv; it is not stored with the alignments.
The table below is the reconstruction documented in phone_mapper
(docs/languages/eng.md, "Common Voice English"): each accent group's labels
fit one model only. The other languages have one model each.
'''

ENGLISH_ACCENT_TO_MAUS = {
    '': 'eng-US', 'us': 'eng-US', 'canada': 'eng-US', 'other': 'eng-US',
    'philippines': 'eng-US', 'malaysia': 'eng-US', 'bermuda': 'eng-US',
    'singapore': 'eng-US', 'southatlandtic': 'eng-US',
    'england': 'eng-GB', 'indian': 'eng-GB', 'african': 'eng-GB',
    'ireland': 'eng-GB', 'hongkong': 'eng-GB', 'wales': 'eng-GB',
    'australia': 'eng-AU',
    'newzealand': 'eng-NZ',
    'scotland': 'eng-SC',
}


def maus_variety(iso, accent):
    '''Return the phone_mapper language of the WebMAUS model for a clip:
    the English variety for eng (from the clip's accent), iso otherwise.
    An English accent not in the table raises ValueError.'''
    if iso != 'eng': return iso
    if accent in ENGLISH_ACCENT_TO_MAUS: return ENGLISH_ACCENT_TO_MAUS[accent]
    raise ValueError(f'no WebMAUS model known for English accent {accent!r}')
