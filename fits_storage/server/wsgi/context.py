"""
The context object is a useful concept carried over from the old mod_python
days. It contains various useful items representing the context of the web
request we are processing.
"""

from threading import local

from .cookies import Cookies

from fits_storage.server.orm.usersession import UserSession
from fits_storage.server.orm.user import ACCESS_LEVEL_ANON, ACCESS_LEVEL_NONE

from fits_storage.config import get_config


# The context storage is a threading local-variable container. Each thread
# will see a different value
__ContextStorage__ = local()


def get_context(initialize=False):
    """
    This is a factory function that will return an initialized :any:`Context`
    object. Using this factory ensures that each thread in a multi-thread
    environment gets its own Context object, to avoid overlap.

    Calling ``get_context()`` within a thread of execution will return always
    the same object.

    The user shouldn't invoke ``get_context(initialize=True)``, which is
    meant only to create a fresh ``Context`` at the beginning of processing a
    new query.
    """

    if initialize:
        __ContextStorage__.ctx = Context()

    return __ContextStorage__.ctx


def invalidate_context():
    __ContextStorage__.ctx = None


class Context(object):
    """
    Main interface class. It exposes the request and response objects,
    the cookies, and any other environment variables.

    In addition, as shorthand, if one tries to access to an attribute that
    doesn't exist in ``Context``, it will return the equivalent attribute in
    the :any:`Request` object.

    Eg: ``ctx.session`` is the same as ``ctx.req.session``
    """
    def __init__(self):
        self.req = None
        self.resp = None
        self._cookies = None
        self.session = None

        # We store usersession and user in the context to avoid multiple
        # database lookups when they are needed. Since None is a valid value
        # that we do want to avoid re-determining each time, we use 0 to mean
        # undetermined.
        self._usersession = 0
        self._user = 0

    def set_content(self, req, resp, session):
        """
        Sets the request/response objects, and initializes the cookies. Not
        meant to be used by user applications.
        """
        self.req = req
        self.resp = resp
        req.ctx = self
        resp.ctx = self
        self._cookies = Cookies(req, resp)
        self.session = session

    def __getattr__(self, attr):
        # TODO: Eventually, catch the AttributeErrors and raise them separately
        return getattr(self.req, attr)

    @property
    def cookies(self):
        """
        A :any:`Cookies` object, which exposes the cookies sent by the client
        along with the query, and allows to set new cookies to be sent with
        the response.
        """
        return self._cookies

    @property
    def got_magic(self):
        """
        It will be ``True`` if the client has the magic FITS authorization
        cookie, ``False`` otherwise.
        """

        fsc = get_config()
        if fsc.magic_download_cookie is None:
            return False

        try:
            return self.cookies['gemini_fits_authorization'] == \
                fsc.magic_download_cookie
        except KeyError:
            return False

    @property
    def usersession(self):
        """
        Returns the UserSession orm instance (if any - otherwise None)
        for this web context. This looks for a 'gemini_archive_session' cookie
        """

        # Have we looked this up already? See comment in __init__ about the 0.
        if self._usersession != 0:
            return self._usersession

        # Do we have a session cookie?
        try:
            cookie = self.ctx.cookies['gemini_archive_session']
        except KeyError:
            # No session cookie
            self._usersession = None
            return self._usersession

        # Look for an usersession with a matching cookie
        usersession = self.session.query(UserSession) \
            .filter(UserSession.cookie == cookie).one_or_none()

        # Did we get an invalid session?
        if usersession is None or not usersession.valid:
            self._usersession = None
            return self._usersession

        self._usersession = usersession
        return self._usersession


    @property
    def user(self):
        """
        Returns the :any:`User` object corresponding to the current logged
        user, taken from the session cookie information; or ``None`` if the
        user is not logged in.
        """

        # Have we looked this up already? See comment in __init__ about the 0.
        if self._user != 0:
            return self._user

        # Do we have an usersession?
        if self.usersession is None:
            self._user = None
            return self._user

        # If this is an anonymous user session, usersession.user will be None
        self._user = self.usersession.user
        return self._user


    @property
    def access_level(self):
        """
        Determine the access level for this context
        """

        # If we are logged in, get the access level from the user record
        if self.user:
            return self.user.access_level

        # We're not logged in. If we have a user session, it's an anonymous one
        if self.usersession:
            return ACCESS_LEVEL_ANON

        # We're not logged in and have no usersession,
        return ACCESS_LEVEL_NONE
