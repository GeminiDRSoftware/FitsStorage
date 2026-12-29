import pytest

from fits_storage.config import get_config
from fits_storage_tests.code_tests.helpers import get_test_config

# Verify we're getting a singleton object
def test_singleton():
    get_test_config()

    a = get_config()
    b = get_config()

    assert a is b

# Test that it actually reloads and returns a different instance
def test_reload():
    get_test_config()

    a = get_config()
    b = get_config(reload=True)

    assert a is not b

# Test boolean return
def test_bool():
    get_test_config()

    a = get_config()
    b = a.using_sqlite

    assert type(b) is bool

# Test int return
def test_int():
    get_test_config()

    a = get_config()
    b = a.postgres_database_pool_size

    assert type(b) is int

# Test float return
def test_float():
    get_test_config()

    a = get_config()
    b = a.reduce_calcache_gbs

    assert type(b) is float

# Test list return
def test_list():
    get_test_config()

    a = get_config()
    b = a.blocked_urls

    assert type(b) is list
    assert len(b) == 0

# Test dict return
def test_dict():
    configtext = """
    [DEFAULT]
    user_query_topup = {2: 10, 3: None}
    user_query_max =
    """
    a = get_config(configstring=configtext, builtinonly=True, reload=True)

    b = a.user_query_topup
    assert type(b) is dict
    assert b == {2: 10, 3: None}

    # A blank value gives an empty dict
    b = a.user_query_max
    assert type(b) is dict
    assert len(b) == 0

# Test that a dict item with a value that is not a dict raises an error
def test_dict_not_a_dict():
    configtext = """
    [DEFAULT]
    user_query_topup = [1, 2]
    """
    a = get_config(configstring=configtext, builtinonly=True, reload=True)

    with pytest.raises(ValueError):
        a.user_query_topup

# Test got correct default
def test_default_dburl():
    get_test_config()

    a = get_config(reload=True, configfile='')
    assert a.database_url == 'sqlite:///:memory:'


configtext = """
    [DEFAULT]
    database_url: arbitary string
    """
# Test configstring and setting a value
def test_configstring():
    a = get_config(reload=True, configstring=configtext)

    assert a.database_url == 'arbitary string'

import tempfile
def test_configfile():
    with tempfile.NamedTemporaryFile(mode='w') as tf:
        tf.write(configtext)
        tf.flush()
        a = get_config(configfile=tf.name, reload=True)
        assert a.database_url == 'arbitary string'

def test_configused():
    with tempfile.NamedTemporaryFile(mode='w') as tf:
        tf.write(configtext)
        tf.flush()
        a = get_config(configfile=tf.name, reload=True)
        # Should use the builtin config file and the supplied one only
        assert len(a.configfiles_used) == 2 and \
               a.configfiles_used[1] == tf.name

def test_using_fitsverify():
    get_test_config()

    a = get_config()
    assert a.using_fitsverify is True

    configtext = """
    [DEFAULT]
    is_server = False
    """
    a = get_config(configstring=configtext, reload=True)
    assert a.using_fitsverify is False

def test_get():
    fsc = get_test_config()

    assert fsc.get('using_fitsverify') is True
    assert fsc.get('non existent item') is None