import pytest

from fits_storage_tests.code_tests.helpers import make_empty_pg_testing_db

from fits_storage.config import get_config

from fits_storage.server.orm.ipprefix import IPPrefix

# In order to actually run this, you need to swap the comment and active lines
# below, and set your local configuration to use a postgres DB, not sqlite
#fsc = get_config(builtinonly=True, reload=True)
fsc = get_config()

@pytest.mark.skipif(fsc.using_sqlite is True,
                    reason='Cannot test IPPrefix functionality using sqlite')
def test_ipprefix_sanity():
    ipp = IPPrefix()
    assert ipp.deny is False
    assert ipp.allow is False
    assert ipp.badness == 0

    ipp.prefix = '1.2.0.0/16'
    assert ipp.prefix is not None


@pytest.mark.skipif(fsc.using_sqlite is True,
                    reason='Cannot test IPPrefix functionality using sqlite')
def test_ipprefix():
    session = make_empty_pg_testing_db()
    ipp1 = IPPrefix()
    ipp1.prefix = '1.1.0.0/16'
    ipp1.name = 'FitsStorage code test 1.1.0.0/16'
    session.add(ipp1)
    ipp2 = IPPrefix()
    ipp2.prefix = '1.2.0.0/16'
    ipp2.name = 'FitsStorage code test 1.2.0.0/16'
    session.add(ipp2)
    session.commit()

    ip = '1.1.1.1'
    t = session.query(IPPrefix).filter(IPPrefix.prefix.op('>>')(ip)).all()
    assert len(t) == 1
    assert t[0].id == ipp1.id

    ip = '1.2.1.1'
    t = session.query(IPPrefix).filter(IPPrefix.prefix.op('>>')(ip)).all()
    assert len(t) == 1
    assert t[0].id == ipp2.id

    ip = '1.3.1.1'
    t = session.query(IPPrefix).filter(IPPrefix.prefix.op('>>')(ip)).all()
    assert len(t) == 0

    # Don't leave a transaction open, as that stops the next test from dropping
    # the tables
    session.close()


@pytest.mark.skipif(fsc.using_sqlite is True,
                    reason='Cannot test IPPrefix functionality using sqlite')
def test_ipprefix_block_request():
    # Check blocking requests by IPPrefix, using a real lookup in the database.
    # The other blocking tests, which don't need postgres, are in
    # test_block_request.py. These imports reload the configuration, so they
    # can't be done until after the using_sqlite checks above.
    from fits_storage_tests.code_tests.test_web_login import WebResponse, \
        TEMPLATE_ROOT
    from fits_storage.db.createtables import drop_tables
    from fits_storage.server.prefix_helpers import get_ipprefix_from_db
    from fits_storage.server.wsgi import context

    session = make_empty_pg_testing_db()
    testfsc = get_config()
    testfsc['is_archive'] = 'True'
    testfsc['deny_by_ipprefix'] = 'True'
    testfsc['allow_user_agent_strings'] = ''
    testfsc['block_user_agent_substrings'] = ''
    testfsc['template_root'] = TEMPLATE_ROOT
    # This only gets imported if is_archive was set at import time.
    context.get_ipprefix_from_db = get_ipprefix_from_db

    try:
        ipp = IPPrefix()
        ipp.prefix = '1.1.0.0/16'
        ipp.deny = True
        session.add(ipp)
        session.commit()

        assert WebResponse('/user_list', ip='1.1.1.1').status.startswith('403')
        assert WebResponse('/login', ip='1.1.1.1').status.startswith('200')
        assert WebResponse('/user_list', ip='1.2.1.1').status.startswith('200')
    finally:
        # Importing the WSGI application adds more tables. Clean up, as tests
        # that don't import it wouldn't know to drop those.
        session.close()
        drop_tables(session)
