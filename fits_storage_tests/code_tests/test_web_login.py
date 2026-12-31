from fits_storage_tests.code_tests.helpers import get_test_config
get_test_config()

import datetime
import http.cookies
import io
import os
import urllib.parse
from wsgiref.util import setup_testing_defaults

from sqlalchemy import event

from fits_storage_tests.code_tests.test_user_usersession import \
    make_user_testing_db

from fits_storage import utcnow
from fits_storage.config import get_config

from fits_storage.server.orm.usagelog import UsageLog
from fits_storage.server.orm.user import User, ACCESS_LEVEL_NONE, \
    ACCESS_LEVEL_ANON, ACCESS_LEVEL_INTERMEDIATE
from fits_storage.server.orm.usersession import UserSession
from fits_storage.server.wsgi.wsgiapp import application

# These tests log in and out by calling the WSGI application directly, so they
# exercise the context, routing, cookie handling and templates, but do not need
# a web server.

COOKIE_NAME = 'gemini_archive_session'
MAGIC_COOKIE_NAME = 'gemini_fits_authorization'
TEMPLATE_ROOT = os.path.abspath(os.path.join(
    os.path.dirname(__file__), '..', '..', 'data', 'templates'))


class WebResponse(object):
    """
    Make a request to the WSGI application, and hold the response.
    cookie and magic are the values of the session and magic download cookies.
    If formdata (a dict) is given, it is sent as a POST.
    """
    def __init__(self, path, cookie=None, formdata=None, magic=None,
                 user_agent='code_tests', ip='127.0.0.1'):
        environ = {'PATH_INFO': path,
                   'QUERY_STRING': '',
                   'REMOTE_ADDR': ip}
        if user_agent is not None:
            environ['HTTP_USER_AGENT'] = user_agent
        cookies = http.cookies.SimpleCookie()
        if cookie is not None:
            cookies[COOKIE_NAME] = cookie
        if magic is not None:
            cookies[MAGIC_COOKIE_NAME] = magic
        if cookies:
            environ['HTTP_COOKIE'] = cookies.output(header='', sep=';').strip()
        if formdata is not None:
            body = urllib.parse.urlencode(formdata).encode('utf-8')
            environ['REQUEST_METHOD'] = 'POST'
            environ['CONTENT_TYPE'] = 'application/x-www-form-urlencoded'
            environ['CONTENT_LENGTH'] = str(len(body))
            environ['wsgi.input'] = io.BytesIO(body)
        setup_testing_defaults(environ)

        self.status = None
        self.cookies = http.cookies.SimpleCookie()

        result = application(environ, self._start_response)
        try:
            self.body = b''.join(result).decode('utf-8')
        finally:
            result.close()

    def _start_response(self, status, headers, exc_info=None):
        self.status = status
        for name, value in headers:
            if name.lower() == 'set-cookie':
                self.cookies.load(value)

    @property
    def cookie(self):
        """
        The value of the session cookie that was set by this response.
        None if the response did not set it. An empty string if the response
        told the client to expire it.
        """
        if COOKIE_NAME not in self.cookies:
            return None
        return self.cookies[COOKIE_NAME].value


def make_web_testing_db(tmp_path):
    """
    Make a testing database containing one user, who has a password.
    """
    session = make_user_testing_db(tmp_path)
    get_config()['template_root'] = TEMPLATE_ROOT

    user = User('testuser')
    user.change_password('secret')
    session.add(user)
    session.commit()
    return session


def web_login(password='secret'):
    return WebResponse('/login', formdata={'username': 'testuser',
                                           'password': password})


def is_logged_in(cookie):
    response = WebResponse('/whoami', cookie=cookie)
    assert response.status == '200 OK'
    return 'testuser' in response.body


def count_usersessions(session):
    # The WSGI application uses its own database session. End any transaction
    # in ours to be sure that we see the current values.
    session.rollback()
    return session.query(UserSession).count()


def check_logout(cookie):
    # However we log out, it should work and expire the cookie in the client.
    response = WebResponse('/logout', cookie=cookie)
    assert response.status == '200 OK'
    assert response.cookie == ''


def test_web_login(tmp_path):
    session = make_web_testing_db(tmp_path)

    response = web_login()
    assert response.status == '200 OK'
    assert response.cookie

    usersession = session.query(UserSession).one()
    assert usersession.cookie == response.cookie
    assert usersession.user.username == 'testuser'
    assert usersession.user.last_login_by == 'local_account'

    # The login page shows the cookie value, for use in scripts
    assert response.cookie in response.body
    assert response.cookie in \
        WebResponse('/login', cookie=response.cookie).body

    assert is_logged_in(response.cookie) is True


def test_web_login_bad_password(tmp_path):
    session = make_web_testing_db(tmp_path)

    response = web_login(password='wrong')
    assert response.status == '200 OK'
    assert response.cookie is None
    assert count_usersessions(session) == 0


def test_web_not_logged_in(tmp_path):
    session = make_web_testing_db(tmp_path)
    anonymous = UserSession()
    session.add(anonymous)
    session.commit()

    assert is_logged_in(None) is False
    assert is_logged_in('bad_cookie') is False
    assert is_logged_in(anonymous.cookie) is False


def test_web_logout(tmp_path):
    session = make_web_testing_db(tmp_path)
    cookie = web_login().cookie
    assert is_logged_in(cookie) is True

    check_logout(cookie)
    assert count_usersessions(session) == 0
    assert is_logged_in(cookie) is False

    # Logging out again with the same, now old, cookie
    check_logout(cookie)


def test_web_expired_usersession(tmp_path):
    session = make_web_testing_db(tmp_path)
    cookie = web_login().cookie

    usersession = session.query(UserSession).one()
    usersession.expires = utcnow() - datetime.timedelta(seconds=1)
    session.commit()

    assert is_logged_in(cookie) is False
    check_logout(cookie)

    # Can log in again after the session expired
    assert is_logged_in(web_login().cookie) is True


def test_web_logout_not_logged_in(tmp_path):
    session = make_web_testing_db(tmp_path)
    anonymous = UserSession()
    session.add(anonymous)
    session.commit()

    check_logout(None)
    check_logout('bad_cookie')
    check_logout(anonymous.cookie)


def check_usagelog(session, cookie, user_id, access_level):
    # Make a request, and check what got recorded in the usagelog for it
    assert WebResponse('/whoami', cookie=cookie).status == '200 OK'

    # End any transaction in our database session, to see the new entry
    session.rollback()
    usagelog = session.query(UsageLog).order_by(UsageLog.id.desc()).first()
    assert usagelog.uri == '/whoami'
    assert usagelog.status == 200
    assert usagelog.user_id == user_id
    assert usagelog.access_level == access_level


def test_web_usagelog_user_and_access_level(tmp_path):
    session = make_web_testing_db(tmp_path)

    # Use an access level that is not the default for new users
    user = session.query(User).one()
    user.access_level = ACCESS_LEVEL_INTERMEDIATE
    anonymous = UserSession()
    session.add(anonymous)
    session.commit()
    user_id = user.id
    anonymous_cookie = anonymous.cookie
    user_cookie = web_login().cookie

    check_usagelog(session, user_cookie, user_id, ACCESS_LEVEL_INTERMEDIATE)
    check_usagelog(session, anonymous_cookie, None, ACCESS_LEVEL_ANON)
    check_usagelog(session, 'bad_cookie', None, ACCESS_LEVEL_NONE)
    check_usagelog(session, None, None, ACCESS_LEVEL_NONE)

    # Once logged out, the old cookie no longer gives any access
    check_logout(user_cookie)
    check_usagelog(session, user_cookie, None, ACCESS_LEVEL_NONE)


def test_web_usersession_lookups(tmp_path):
    # The context should only look up the usersession once per request, even
    # if there isn't a valid one to find.
    session = make_web_testing_db(tmp_path)
    cookie = web_login().cookie

    lookups = []

    def record_lookups(conn, cursor, statement, params, context, executemany):
        if 'FROM usersession' in statement:
            lookups.append(statement)

    engine = session.get_bind()
    event.listen(engine, 'before_cursor_execute', record_lookups)
    try:
        assert is_logged_in(cookie) is True
        assert len(lookups) == 1

        lookups.clear()
        assert is_logged_in('bad_cookie') is False
        assert len(lookups) == 1

        lookups.clear()
        assert is_logged_in(None) is False
        assert len(lookups) == 0
    finally:
        event.remove(engine, 'before_cursor_execute', record_lookups)
