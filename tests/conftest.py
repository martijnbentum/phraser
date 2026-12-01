'''Shared test setup: stores a test opens do not stay open after it.'''

import pytest

from phraser import close_stores
from phraser.storage import store as store_module


@pytest.fixture(autouse=True)
def _close_stores_opened_by_test():
    '''Close stores a test left open (the registry keeps them alive);
    stores opened before the test (e.g. in setUpClass) stay open.'''
    before = set(map(id, store_module._OPEN_STORES.values()))
    yield
    for store in list(store_module._OPEN_STORES.values()):
        if id(store) not in before: store.close()


@pytest.fixture(autouse=True, scope='session')
def _close_all_stores_at_end():
    yield
    close_stores()
