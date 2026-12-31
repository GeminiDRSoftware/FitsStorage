from fits_storage_tests.code_tests.helpers import get_test_config
get_test_config()

import datetime

from fits_storage_tests.code_tests.helpers import make_empty_testing_db_env

from fits_storage import utcnow
from fits_storage.config import get_config

from fits_storage.server.orm import user as user_module
from fits_storage.server.orm import usersession as usersession_module
from fits_storage.server.orm.user import User, ACCESS_LEVEL_NONE, \
    ACCESS_LEVEL_BASIC, ACCESS_LEVEL_INTERMEDIATE, ACCESS_LEVEL_ADVANCED
from fits_storage.server.orm.usersession import UserSession

# Note, test_code.py does an "import *" from all the code_tests modules, so
# the test function names here need to be unique across all of those.


def set_user_test_config():
    """
    Configure the credit and session values used by these tests:

    * BASIC has topups and maximums. The download values are deliberately too
      large for a 32 bit integer.
    * INTERMEDIATE has topups, but None (ie no limit) for the maximums.
    * ADVANCED has None (ie unlimited) for the topups.
    * NONE is deliberately not listed at all.
    """
    configstring = """
        [DEFAULT]
        is_server = True
        anonymous_session_hours = 2
        anonymous_session_query_credit = 5
        anonymous_session_download_credit = 4000000000
        user_session_hours = 1000
        user_topup_days = {2: 7, 3: 7, 4: 7}
        user_query_topup = {2: 10, 3: 20, 4: None}
        user_query_max = {2: 25, 3: None, 4: None}
        user_download_topup = {2: 3000000000, 3: 6000000000, 4: None}
        user_download_max = {2: 7000000000, 3: None, 4: None}
        """
    fsc = get_config(configstring=configstring, builtinonly=True, reload=True)

    # The user and usersession modules call get_config() when they are
    # imported, so they do not see the reloaded configuration unless we point
    # them at it explicitly.
    user_module.fsc = fsc
    usersession_module.fsc = fsc

    return fsc


def make_user_testing_db(tmp_path):
    """
    Make an empty testing database, and set the configuration for these tests.
    make_empty_testing_db_env() loads its own configuration, so ours has to be
    set after calling that.
    """
    session = make_empty_testing_db_env(tmp_path)
    set_user_test_config()
    return session


def add_user(session, username='testuser'):
    """
    Add a user to the database, and return a User instance that has been
    loaded from the database, rather than the one that we instantiated. These
    differ in that __init__() is not called when loading from the database.
    """
    session.add(User(username))
    session.commit()
    session.expunge_all()
    return session.query(User).filter(User.username == username).one()


def add_usersession(session, user_id=None):
    usersession = UserSession(user_id)
    session.add(usersession)
    session.commit()
    return usersession


def check_expires(usersession, hours, before):
    """
    Check that the usersession expiry was set to the given number of hours
    from the time it was set, which was between before and now.
    """
    lifetime = datetime.timedelta(hours=hours)
    assert before + lifetime <= usersession.expires <= utcnow() + lifetime


def make_topup_due(user):
    user.last_credit_topup = utcnow() - datetime.timedelta(days=8)


# Configuration

def test_user_config_types():
    fsc = set_user_test_config()

    assert fsc.anonymous_session_hours == 2
    assert fsc.anonymous_session_query_credit == 5
    assert fsc.anonymous_session_download_credit == 4000000000
    assert fsc.user_query_topup == {2: 10, 3: 20, 4: None}


# User - creation and credit

def test_user_init():
    set_user_test_config()
    before = utcnow()
    user = User('testuser')

    assert user.username == 'testuser'
    assert user.gemini_staff is False
    assert user.misc_upload is False
    assert user.user_admin is False
    assert user.superuser is False
    assert user.has_password is False
    assert user.reset_requested is False
    assert user.access_level == ACCESS_LEVEL_BASIC
    assert before <= user.account_created <= utcnow()
    assert before <= user.last_credit_topup <= utcnow()


def test_user_initial_query_credit():
    set_user_test_config()
    assert User('testuser').query_credit == 10


def test_user_initial_download_credit():
    set_user_test_config()
    assert User('testuser').download_credit == 3000000000


def test_user_credit_topup_not_due():
    set_user_test_config()
    user = User('testuser')
    user.query_credit = 1
    user.download_credit = 2
    last_topup = utcnow() - datetime.timedelta(days=6)
    user.last_credit_topup = last_topup

    user.refresh_credit()

    assert user.query_credit == 1
    assert user.download_credit == 2
    assert user.last_credit_topup == last_topup


def test_user_credit_topup_due_by_date():
    # A topup is due 7 days later by date, even if it's not quite 7*24 hours
    set_user_test_config()
    user = User('testuser')
    user.query_credit = 1
    user.last_credit_topup = datetime.datetime.combine(
        utcnow().date() - datetime.timedelta(days=7),
        datetime.time(23, 59, 59))

    user.refresh_credit()
    assert user.query_credit == 11


def test_user_query_credit_topup():
    set_user_test_config()
    user = User('testuser')
    user.query_credit = 3
    make_topup_due(user)

    before = utcnow()
    user.refresh_credit()
    assert user.query_credit == 13
    assert user.last_credit_topup >= before

    # That reset the topup time, so another one is not due yet
    user.refresh_credit()
    assert user.query_credit == 13


def test_user_download_credit_topup():
    set_user_test_config()
    user = User('testuser')
    # Make these very different, to check that they are handled independently
    user.query_credit = 3
    user.download_credit = 1000000000
    make_topup_due(user)

    user.refresh_credit()
    assert user.download_credit == 4000000000


def test_user_query_credit_max():
    set_user_test_config()
    user = User('testuser')
    user.query_credit = 20
    make_topup_due(user)

    user.refresh_credit()
    assert user.query_credit == 25


def test_user_download_credit_max():
    set_user_test_config()
    user = User('testuser')
    user.query_credit = 0
    user.download_credit = 6000000000
    make_topup_due(user)

    user.refresh_credit()
    assert user.download_credit == 7000000000
    # Hitting the download maximum should not affect the query credit
    assert user.query_credit == 10


def test_user_credit_no_max():
    set_user_test_config()
    user = User('testuser')
    user.access_level = ACCESS_LEVEL_INTERMEDIATE
    user.query_credit = 1000
    make_topup_due(user)

    user.refresh_credit()
    assert user.query_credit == 1020


def test_user_credit_unlimited():
    set_user_test_config()
    user = User('testuser')
    user.access_level = ACCESS_LEVEL_ADVANCED
    make_topup_due(user)

    user.refresh_credit()
    assert user.query_credit is None
    assert user.download_credit is None


def test_user_query_credit_unlimited_to_limited():
    set_user_test_config()
    user = User('testuser')
    user.query_credit = None
    user.download_credit = None
    make_topup_due(user)

    user.refresh_credit()
    assert user.query_credit == 10


def test_user_download_credit_unlimited_to_limited():
    set_user_test_config()
    user = User('testuser')
    user.query_credit = None
    user.download_credit = None
    make_topup_due(user)

    user.refresh_credit()
    assert user.download_credit == 3000000000


def test_user_credit_level_not_configured():
    # An access level that is missing from the configuration must not get
    # unlimited credit
    set_user_test_config()
    user = User('testuser')
    user.access_level = ACCESS_LEVEL_NONE
    make_topup_due(user)

    # The second time covers there being no topup_days for this level
    for i in range(2):
        user.refresh_credit()
        assert user.query_credit == 0
        assert user.download_credit == 0


# User - passwords and reset tokens

def test_user_password():
    set_user_test_config()
    user = User('testuser')

    # No password set yet
    assert user.validate_password('') is False
    assert user.validate_password('secret') is False

    user.change_password('secret')
    assert user.has_password is True
    assert user.password != 'secret'
    assert user.password_changed is not None
    assert user.validate_password('secret') is True
    assert user.validate_password('Secret') is False
    assert user.validate_password('') is False

    # The same password should get a different salt and hash each time
    salt, password = user.salt, user.password
    user.change_password('secret')
    assert user.salt != salt
    assert user.password != password
    assert user.validate_password('secret') is True


def test_user_reset_token():
    set_user_test_config()
    user = User('testuser')
    assert user.validate_reset_token(None) is False
    assert user.reset_requested is False
    assert user.reset_active is False

    token = user.generate_reset_token()
    assert user.reset_requested is True
    assert user.reset_active is True

    # A failed attempt does not void the token
    assert user.validate_reset_token(None) is False
    assert user.validate_reset_token('wrong') is False
    assert user.reset_active is True

    # The token is only good for one use
    assert user.validate_reset_token(token) is True
    assert user.reset_requested is False
    assert user.validate_reset_token(token) is False


def test_user_reset_token_expired():
    set_user_test_config()
    user = User('testuser')
    token = user.generate_reset_token()
    user.reset_token_expires = utcnow() - datetime.timedelta(seconds=1)

    assert user.reset_requested is True
    assert user.reset_active is False
    assert user.validate_reset_token(token) is False


def test_user_reset_password_voids_token():
    set_user_test_config()
    user = User('testuser')
    token = user.generate_reset_token()

    user.reset_password('newpassword')
    assert user.validate_password('newpassword') is True
    assert user.reset_requested is False
    assert user.validate_reset_token(token) is False


# UserSession

def test_usersession_anonymous():
    set_user_test_config()
    before = utcnow()
    usersession = UserSession()

    assert usersession.anonymous is True
    assert before <= usersession.created <= utcnow()
    check_expires(usersession, 2, before)
    assert usersession.valid is True
    assert usersession.query_credit == 5
    assert usersession.download_credit == 4000000000


def test_usersession_user():
    set_user_test_config()
    before = utcnow()
    usersession = UserSession(123)

    assert usersession.anonymous is False
    assert usersession.user_id == 123
    check_expires(usersession, 1000, before)
    assert usersession.valid is True
    # For user sessions, the credit is in the user table.
    assert usersession.query_credit is None
    assert usersession.download_credit is None


def test_usersession_expired():
    set_user_test_config()
    usersession = UserSession()

    usersession.expires = utcnow() - datetime.timedelta(seconds=1)
    assert usersession.valid is False

    usersession.expires = utcnow() + datetime.timedelta(minutes=1)
    assert usersession.valid is True


def test_usersession_cookies_differ():
    set_user_test_config()
    cookies = [UserSession().cookie, UserSession().cookie,
               UserSession(1).cookie, UserSession(1).cookie]
    assert all(cookies)
    assert len(set(cookies)) == 4


def test_usersession_anonymous_credit():
    set_user_test_config()
    usersession = UserSession()

    assert usersession.has_query_credit() is True
    assert usersession.has_query_credit(5) is True
    assert usersession.has_query_credit(6) is False
    usersession.decrement_query_credit()
    assert usersession.query_credit == 4
    usersession.decrement_query_credit(4)
    assert usersession.query_credit == 0
    assert usersession.has_query_credit() is False

    assert usersession.has_download_credit(4000000000) is True
    assert usersession.has_download_credit(4000000001) is False
    usersession.decrement_download_credit(3999999999)
    assert usersession.download_credit == 1
    assert usersession.has_download_credit() is True
    assert usersession.has_download_credit(2) is False


def test_usersession_user_credit(tmp_path):
    session = make_user_testing_db(tmp_path)
    user = add_user(session)
    user.query_credit = 10
    user.download_credit = 3000000000
    usersession = add_usersession(session, user.id)
    assert usersession.user is user
    assert user.usersession is usersession

    assert usersession.has_query_credit(10) is True
    assert usersession.has_query_credit(11) is False
    assert usersession.has_download_credit(3000000000) is True
    assert usersession.has_download_credit(3000000001) is False

    # Repeat decrements without a commit in between should all count
    usersession.decrement_query_credit()
    usersession.decrement_query_credit(2)
    usersession.decrement_download_credit(1000000000)
    session.commit()

    assert user.query_credit == 7
    assert user.download_credit == 2000000000

    assert usersession.has_query_credit(7) is True
    assert usersession.has_query_credit(8) is False
    assert usersession.has_download_credit(2000000001) is False

    # The credit is not stored in the session
    assert usersession.query_credit is None
    assert usersession.download_credit is None


def test_usersession_user_credit_unlimited(tmp_path):
    session = make_user_testing_db(tmp_path)
    user = add_user(session)
    user.query_credit = None
    user.download_credit = None
    usersession = add_usersession(session, user.id)

    assert usersession.has_query_credit(1000000) is True
    assert usersession.has_download_credit(10**15) is True

    usersession.decrement_query_credit()
    usersession.decrement_download_credit(10**9)
    session.commit()
    assert user.query_credit is None
    assert user.download_credit is None


def test_usersession_db_lookup_by_cookie(tmp_path):
    session = make_user_testing_db(tmp_path)
    user = add_user(session)
    user_id = user.id
    user_cookie = add_usersession(session, user_id).cookie
    anon_cookie = add_usersession(session).cookie
    session.expunge_all()

    query = session.query(UserSession)

    usersession = query.filter(UserSession.cookie == user_cookie).one()
    assert usersession.anonymous is False
    assert usersession.valid is True
    assert usersession.user.id == user_id
    assert usersession.user.username == 'testuser'

    usersession = query.filter(UserSession.cookie == anon_cookie).one()
    assert usersession.anonymous is True
    assert usersession.valid is True
    assert usersession.user is None
    assert usersession.query_credit == 5
    assert usersession.download_credit == 4000000000

    assert query.filter(UserSession.cookie == 'bad').one_or_none() is None


# Logging in and out

def test_user_log_in_records_login(tmp_path):
    session = make_user_testing_db(tmp_path)
    user = add_user(session)
    user.generate_reset_token()

    before = utcnow()
    assert user.log_in(by='local_account')
    assert before <= user.last_login <= utcnow()
    assert user.last_login_by == 'local_account'
    # Logging in voids any outstanding password reset
    assert user.reset_requested is False


def test_user_log_in_creates_usersession(tmp_path):
    session = make_user_testing_db(tmp_path)
    user = add_user(session)

    cookie = user.log_in(by='local_account')
    session.commit()

    usersession = session.query(UserSession)\
        .filter(UserSession.cookie == cookie).one()
    assert usersession.user_id == user.id
    assert usersession.valid is True


def test_user_log_in_keeps_valid_usersession(tmp_path):
    # Logging in from a second machine must not end the existing session
    session = make_user_testing_db(tmp_path)
    user = add_user(session)

    cookie = user.log_in(by='local_account')
    session.commit()
    assert user.log_in(by='orcid') == cookie
    session.commit()
    assert session.query(UserSession).count() == 1


def test_user_log_in_renews_expired_usersession(tmp_path):
    session = make_user_testing_db(tmp_path)
    user = add_user(session)

    old_cookie = user.log_in(by='local_account')
    user.usersession.expires = utcnow() - datetime.timedelta(seconds=1)
    session.commit()

    new_cookie = user.log_in(by='local_account')
    session.commit()
    assert new_cookie == old_cookie
    assert user.usersession.cookie == new_cookie
    assert user.usersession.valid is True


def test_user_log_in_after_log_out_all(tmp_path):
    session = make_user_testing_db(tmp_path)
    user = add_user(session)

    old_cookie = user.log_in(by='local_account')
    session.commit()
    user.log_out_all()
    session.commit()

    new_cookie = user.log_in(by='local_account')
    session.commit()
    assert new_cookie
    assert new_cookie != old_cookie
    assert user.usersession.valid is True


def revocation_helper(session, revoke):
    # Check that calling revoke(user) ends that user's session, but not those
    # of other users or anonymous sessions. This doesn't care whether the
    # session gets deleted or expired.
    user = add_user(session, 'testuser')
    other = add_user(session, 'otheruser')
    user = session.merge(user)
    for user_id in (user.id, other.id, None):
        add_usersession(session, user_id)

    revoke(user)
    session.commit()

    valid = [us.user_id for us in session.query(UserSession) if us.valid]
    assert user.id not in valid
    assert other.id in valid
    assert None in valid


def test_user_log_out_all_ends_usersession(tmp_path):
    session = make_user_testing_db(tmp_path)
    revocation_helper(session, lambda user: user.log_out_all())


def test_user_reset_password_ends_usersession(tmp_path):
    session = make_user_testing_db(tmp_path)
    revocation_helper(session, lambda user: user.reset_password('newpassword'))
