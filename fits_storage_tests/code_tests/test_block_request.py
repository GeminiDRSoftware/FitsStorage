from fits_storage_tests.code_tests.helpers import get_test_config
get_test_config()

import datetime

from fits_storage_tests.code_tests.test_web_login import WebResponse, \
    make_web_testing_db

from fits_storage import utcnow
from fits_storage.config import get_config

from fits_storage.server.orm.ipprefix import IPPrefix
from fits_storage.server.orm.usagelog import UsageLog
from fits_storage.server.orm.user import User, ACCESS_LEVEL_NONE, \
    ACCESS_LEVEL_ANON
from fits_storage.server.orm.usersession import UserSession
from fits_storage.server.wsgi import context as context_module
from fits_storage.server.wsgi.context import Context
from fits_storage.server.wsgi.request import Request

# These tests check which requests get blocked, and why, by making requests to
# the WSGI application configured as an archive server. Blocking is only done
# on archive servers.

DENIED_IP = '9.9.9.9'
ALLOWED_IP = '8.8.8.8'

# A page that doesn't get any special treatment by the blocking code
PAGE = '/user_list'

# URLs that are allowed without a session or any credit. This is configurable,
# so set our own values here rather than relying on those for a real server.
NOTBLOCKED_URLS = ['/login', '/logout', '/whoami', '/request_account',
                   '/request_password_reset', '/sitemap.xml']

USERAGENT = 'Blocked - User agent deny'
IPPREFIX = 'Blocked - IPPrefix'
ACCESS_LEVEL = 'Blocked - Access Level None'
NO_QUERY_CREDIT = 'Blocked - Out of Query Credit'
NO_DOWNLOAD_CREDIT = 'Blocked - Out of Download Credit'


def get_test_ipprefix(session, ip):
    # Stands in for get_ipprefix_from_db(), as that needs postgres. There is a
    # test using the real one in test_ipprefix.py
    if ip not in (DENIED_IP, ALLOWED_IP):
        return None
    ipp = IPPrefix()
    ipp.prefix = ip + '/32'
    ipp.deny = ip == DENIED_IP
    ipp.allow = ip == ALLOWED_IP
    return ipp


def make_archive_testing_db(tmp_path, **config):
    """
    Make a testing database containing one user, and configure as an archive
    server, along with any other configuration values passed.
    """
    session = make_web_testing_db(tmp_path)

    # Configuration values have to be strings, as if read from a file.
    fsc = get_config()
    fsc['is_archive'] = 'True'
    fsc['allow_user_agent_strings'] = "['GoodBot']"
    fsc['block_user_agent_substrings'] = "['BadBot', 'WorseBot']"
    fsc['notblocked_url_prefixes'] = str(NOTBLOCKED_URLS)
    for key, value in config.items():
        fsc[key] = str(value)

    # This only gets imported if is_archive was set at import time.
    context_module.get_ipprefix_from_db = get_test_ipprefix

    return session


def log_in(session, query_credit=10, download_credit=10):
    """
    Log in the test user, set their credit, and return the session cookie
    """
    user = session.query(User).one()
    user.query_credit = query_credit
    user.download_credit = download_credit
    cookie = user.log_in()
    session.commit()
    return cookie


def add_anonymous(session, query_credit=10, download_credit=10):
    """
    Add an anonymous session, and return the session cookie
    """
    usersession = UserSession()
    usersession.query_credit = query_credit
    usersession.download_credit = download_credit
    session.add(usersession)
    session.commit()
    return usersession.cookie


def request(session, path, **kwargs):
    """
    Make a request. Return the response, and the usagelog entry for it
    """
    response = WebResponse(path, **kwargs)
    # End any transaction in our database session, to see the new entry
    session.rollback()
    return response, \
        session.query(UsageLog).order_by(UsageLog.id.desc()).first()


def check_blocked(session, reason, path, **kwargs):
    response, usagelog = request(session, path, **kwargs)
    assert usagelog.notes == reason
    assert usagelog.status == 403
    assert response.status.startswith('403')


def check_allowed(session, path, **kwargs):
    response, usagelog = request(session, path, **kwargs)
    assert usagelog.notes is None
    assert response.status.startswith('200')


def test_uri_starts_with():
    ctx = Context()

    def starts_with(uri, this, qs=''):
        ctx.req = Request(None, {'PATH_INFO': uri, 'QUERY_STRING': qs})
        return ctx.uri_starts_with(this)

    # Passing a string
    assert starts_with('/login', '/login') is True
    assert starts_with('/login', 'login') is True
    assert starts_with('/login/foo', '/login') is True
    assert starts_with('/login', '/login', qs='a=b') is True
    assert starts_with('/logout', '/login') is False
    assert starts_with('/foo/login', '/login') is False
    # This would match if the string got split into characters
    assert starts_with('/notification', '/login') is False

    # Passing several. Each of them should work, whatever the order.
    prefixes = ('/login', 'orcid', '/logout')
    for this in (prefixes, list(prefixes)):
        assert starts_with('/login', this) is True
        assert starts_with('/orcid', this) is True
        assert starts_with('/logout', this) is True
        assert starts_with('/file', this) is False


def test_block_config_types():
    # In particular, setting these to False needs to turn them off
    fsc = get_test_config()
    for item in ('use_access_levels', 'allow_by_ipprefix', 'deny_by_ipprefix'):
        fsc[item] = 'False'
        assert fsc.get(item) is False
        fsc[item] = 'True'
        assert fsc.get(item) is True


def test_block_not_archive(tmp_path):
    session = make_archive_testing_db(tmp_path, is_archive=False,
                                      deny_by_ipprefix=True,
                                      use_access_levels=True)
    check_allowed(session, PAGE)
    check_allowed(session, PAGE, user_agent='BadBot')
    check_allowed(session, PAGE, ip=DENIED_IP)


def test_block_all_disabled(tmp_path):
    session = make_archive_testing_db(tmp_path, allow_by_ipprefix=False,
                                      deny_by_ipprefix=False,
                                      use_access_levels=False)
    check_allowed(session, PAGE)
    check_allowed(session, PAGE, ip=DENIED_IP)
    check_allowed(session, PAGE, cookie=log_in(session, query_credit=0))


def test_block_user_agent(tmp_path):
    session = make_archive_testing_db(tmp_path)

    check_allowed(session, PAGE, user_agent='Mozilla/5.0')

    # These match anywhere in the user agent
    check_blocked(session, USERAGENT, PAGE, user_agent='BadBot')
    check_blocked(session, USERAGENT, PAGE, user_agent='The WorseBot/1.0')
    # Even the login page is blocked
    check_blocked(session, USERAGENT, '/login', user_agent='BadBot')
    # and being logged in makes no difference
    check_blocked(session, USERAGENT, PAGE, user_agent='BadBot',
                  cookie=log_in(session))


def test_block_no_user_agent(tmp_path):
    # Clients don't have to send a user agent
    session = make_archive_testing_db(tmp_path)
    check_allowed(session, PAGE, user_agent=None)


def test_block_user_agent_allow(tmp_path):
    # Allowed user agents are not subject to the other blocking criteria
    session = make_archive_testing_db(tmp_path, deny_by_ipprefix=True,
                                      use_access_levels=True)
    check_allowed(session, PAGE, user_agent='GoodBot/2.0', ip=DENIED_IP)
    # It has to be at the start
    check_blocked(session, IPPREFIX, PAGE, user_agent='Not GoodBot',
                  ip=DENIED_IP)
    # and deny takes precedence over allow
    check_blocked(session, USERAGENT, PAGE, user_agent='GoodBot BadBot')


def test_block_ipprefix_deny(tmp_path):
    session = make_archive_testing_db(tmp_path, deny_by_ipprefix=True)

    check_allowed(session, PAGE)
    check_blocked(session, IPPREFIX, PAGE, ip=DENIED_IP)
    check_blocked(session, IPPREFIX, PAGE, ip=DENIED_IP,
                  cookie=add_anonymous(session))

    # You can still log in, and then you are not blocked
    check_allowed(session, '/login', ip=DENIED_IP)
    check_allowed(session, '/logout', ip=DENIED_IP)
    check_allowed(session, PAGE, ip=DENIED_IP, cookie=log_in(session))


def test_block_ipprefix_allow(tmp_path):
    # Allowed prefixes are not subject to access levels
    session = make_archive_testing_db(tmp_path, allow_by_ipprefix=True,
                                      use_access_levels=True)
    cookie = log_in(session, query_credit=0)
    check_allowed(session, PAGE, ip=ALLOWED_IP, cookie=cookie)
    check_blocked(session, NO_QUERY_CREDIT, PAGE, cookie=cookie)

    # The prefix makes no difference if we're not allowing by prefix
    get_config()['allow_by_ipprefix'] = 'False'
    check_blocked(session, NO_QUERY_CREDIT, PAGE, ip=ALLOWED_IP, cookie=cookie)


def test_block_magic_cookie(tmp_path):
    session = make_archive_testing_db(tmp_path, deny_by_ipprefix=True,
                                      magic_download_cookie='abracadabra')
    check_allowed(session, PAGE, ip=DENIED_IP, magic='abracadabra')
    check_blocked(session, IPPREFIX, PAGE, ip=DENIED_IP, magic='wrong')
    check_blocked(session, IPPREFIX, PAGE, ip=DENIED_IP, magic='')


def test_block_magic_cookie_disabled(tmp_path):
    # A blank value in the configuration disables the magic cookie. It should
    # not match an empty cookie.
    session = make_archive_testing_db(tmp_path, deny_by_ipprefix=True,
                                      magic_download_cookie='')
    check_blocked(session, IPPREFIX, PAGE, ip=DENIED_IP, magic='')


def test_block_access_level_none(tmp_path):
    session = make_archive_testing_db(tmp_path, use_access_levels=True)

    check_blocked(session, ACCESS_LEVEL, PAGE)
    check_blocked(session, ACCESS_LEVEL, PAGE, cookie='bad_cookie')
    check_blocked(session, ACCESS_LEVEL, '/file/foo.fits')
    check_blocked(session, ACCESS_LEVEL, '/searchform/GMOS-N')

    check_allowed(session, PAGE, cookie=add_anonymous(session))
    cookie = log_in(session)
    check_allowed(session, PAGE, cookie=cookie)

    # A user can be explicitly given no access
    session.query(User).one().access_level = ACCESS_LEVEL_NONE
    session.commit()
    check_blocked(session, ACCESS_LEVEL, PAGE, cookie=cookie)


def test_block_access_level_none_allowed_urls(tmp_path):
    session = make_archive_testing_db(tmp_path, use_access_levels=True)

    for path in NOTBLOCKED_URLS:
        check_allowed(session, path)

    # The home page redirects to the searchform
    response, usagelog = request(session, '/')
    assert usagelog.notes is None
    assert response.status.startswith('302')


def test_block_notblocked_url_prefixes(tmp_path):
    # Check that the configured values are what gets used, both with no session
    # and with no credit
    session = make_archive_testing_db(tmp_path, use_access_levels=True)
    cookie = log_in(session, query_credit=0)

    get_config()['notblocked_url_prefixes'] = str([PAGE])
    check_allowed(session, PAGE)
    check_allowed(session, PAGE, cookie=cookie)
    check_blocked(session, ACCESS_LEVEL, '/whoami')
    check_blocked(session, NO_QUERY_CREDIT, '/whoami', cookie=cookie)

    # Blank means that there aren't any
    get_config()['notblocked_url_prefixes'] = ''
    check_blocked(session, ACCESS_LEVEL, PAGE)
    check_blocked(session, NO_QUERY_CREDIT, PAGE, cookie=cookie)


def test_block_query_credit(tmp_path):
    session = make_archive_testing_db(tmp_path, use_access_levels=True)

    # None means unlimited
    for credit in (1, None):
        check_allowed(session, PAGE,
                      cookie=log_in(session, query_credit=credit))

    # Can go negative, as we don't know what a request will cost beforehand
    for credit in (0, -1):
        cookie = log_in(session, query_credit=credit)
        check_blocked(session, NO_QUERY_CREDIT, PAGE, cookie=cookie)
        # This is separate from download credit
        response, usagelog = request(session, '/download/x', cookie=cookie)
        assert usagelog.notes != NO_DOWNLOAD_CREDIT
        assert usagelog.notes != NO_QUERY_CREDIT
        # Should always be able to do these
        for path in ('/login', '/whoami', '/request_password_reset'):
            check_allowed(session, path, cookie=cookie)
    check_allowed(session, '/logout', cookie=cookie)

    check_blocked(session, NO_QUERY_CREDIT, PAGE,
                  cookie=add_anonymous(session, query_credit=0))


def test_block_download_credit(tmp_path):
    session = make_archive_testing_db(tmp_path, use_access_levels=True)

    for credit in (0, -1):
        cookie = log_in(session, download_credit=credit)
        check_blocked(session, NO_DOWNLOAD_CREDIT, '/file/foo.fits',
                      cookie=cookie)
        check_blocked(session, NO_DOWNLOAD_CREDIT, '/download/x',
                      cookie=cookie)
        # This is separate from query credit
        check_allowed(session, PAGE, cookie=cookie)
        # This is a query, not a download, despite the similar name
        response, usagelog = request(session, '/downloadlog', cookie=cookie)
        assert usagelog.notes != NO_DOWNLOAD_CREDIT

    check_blocked(session, NO_DOWNLOAD_CREDIT, '/download/x',
                  cookie=add_anonymous(session, download_credit=0))


def test_block_anonymous_session(tmp_path):
    # Requesting the searchform without a session gives you an anonymous one
    session = make_archive_testing_db(tmp_path, use_access_levels=True)

    response, usagelog = request(session, '/searchform')
    assert response.status == '200 OK'
    assert usagelog.notes is None
    assert usagelog.access_level == ACCESS_LEVEL_ANON
    cookie = response.cookie
    assert cookie

    usersession = session.query(UserSession).one()
    assert usersession.cookie == cookie
    assert usersession.anonymous is True
    assert usersession.valid is True

    # That then gets us access, without being given another session
    check_allowed(session, PAGE, cookie=cookie)
    response, usagelog = request(session, '/searchform', cookie=cookie)
    assert response.status == '200 OK'
    assert response.cookie is None
    assert session.query(UserSession).count() == 1

    # Once it expires, we need a new one
    usersession = session.query(UserSession).one()
    usersession.expires = utcnow() - datetime.timedelta(seconds=1)
    session.commit()
    check_blocked(session, ACCESS_LEVEL, PAGE, cookie=cookie)
    response, usagelog = request(session, '/searchform', cookie=cookie)
    assert response.cookie
    assert response.cookie != cookie


def test_block_anonymous_session_not_given(tmp_path):
    session = make_archive_testing_db(tmp_path, deny_by_ipprefix=True,
                                      use_access_levels=True)

    # Only the plain searchform gives out sessions
    for path in ('/searchform/GMOS-N', PAGE, '/login'):
        response, usagelog = request(session, path)
        assert response.cookie is None

    # and not to anyone who is blocked for another reason
    for kwargs in ({'ip': DENIED_IP}, {'user_agent': 'BadBot'}):
        response, usagelog = request(session, '/searchform', **kwargs)
        assert response.status.startswith('403')
        assert response.cookie is None

    assert session.query(UserSession).count() == 0


def test_block_anonymous_session_user_no_access(tmp_path):
    # A user who has been given no access shouldn't be able to get around that
    # by being given an anonymous session.
    session = make_archive_testing_db(tmp_path, use_access_levels=True)
    cookie = log_in(session)
    session.query(User).one().access_level = ACCESS_LEVEL_NONE
    session.commit()

    response, usagelog = request(session, '/searchform', cookie=cookie)
    assert usagelog.notes == ACCESS_LEVEL
    assert response.status.startswith('403')
    assert response.cookie is None
