"""
The context object is a useful concept carried over from the old mod_python
days. It contains various useful items representing the context of the web
request we are processing.
"""

import datetime
from threading import local

from .cookies import Cookies

from fits_storage import utcnow
from fits_storage.server.orm.usersession import UserSession
from fits_storage.server.orm.user import ACCESS_LEVEL_ANON, ACCESS_LEVEL_NONE

from fits_storage.config import get_config
if get_config().is_archive:
    from fits_storage.server.prefix_helpers import get_ipprefix_from_db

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

    We also pull a fits storage config into the object as fsc.
    """
    def __init__(self):
        self.req = None
        self.resp = None
        self._cookies = None
        self.session = None
        self.fsc = get_config()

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

    def uri_starts_with(self, this):
        """
        Convenience call to test if the URI starts with this string. If this
        doesn't start with a /, we add one as URIs always start with a /.

        'this' can also be a list in which case we return True if the URI starts
        with any item on the list.
        """
        if isinstance(this, str):
            this = (this,)

        prefixes = tuple(i if i.startswith('/') else '/' + i for i in this)
        return self.req.env.unparsed_uri.startswith(prefixes)

    @property
    def got_magic(self):
        """
        It will be ``True`` if the client has the magic FITS authorization
        cookie, ``False`` otherwise.
        """

        if not self.fsc.magic_download_cookie:
            return False

        try:
            return self.cookies['gemini_fits_authorization'] == \
                self.fsc.magic_download_cookie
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

    @property
    def user_agent(self):
        return self.req.env.user_agent

    @property
    def user_agent_allow(self):
        """
        Checks if the user agent matches an explicitly allowed user agent
        """
        # Need to handle the case where user_agent is None
        ua = self.user_agent or ''

        # The allow user agent strings are prefixes to accept.
        for auas in self.fsc.allow_user_agent_strings:
            if ua.startswith(auas):
                return True

        return False

    @property
    def user_agent_deny(self):
        """
        Checks if the user agent matches an explicitly denied user agent
        """
        ua = self.user_agent or ''

        # The block user agent substrings are substrings.
        for buas in self.fsc.block_user_agent_substrings:
            if buas in ua:
                return True

        return False

    # The blocking code was previously directly in middleware.
    # This returns 0 for requests that should be serviced, or a non-zero reason.
    BLOCKED_USERAGENT = 1
    BLOCKED_IPPREFIX = 2
    BLOCKED_ACCESS_LEVEL_NONE = 3
    BLOCKED_NO_QUERY_CREDIT = 4
    BLOCKED_NO_DOWNLOAD_CREDIT = 5

    @property
    def block_request(self):
        """
        Determines whether to block a request or not. 0 if not, or a BLOCKED_*
        number defined above if so.
        """
        # We don't currently block requests on non-archive systems.
        if self.fsc.is_archive is False:
            return 0

        # Is this a blocked user agent?
        if self.user_agent_deny:
            return self.BLOCKED_USERAGENT

        # Requests from allowed user agents are accepted irrespective of other
        # blocking criteria, for now.
        if self.user_agent_allow:
            return 0

        # Does the request have a valid magic cookie?
        if self.got_magic:
            return 0

        # If we use the ipp, store it to avoid duplicate lookups
        ipp = None
        if self.fsc.get('allow_by_ipprefix') or self.fsc.get('deny_by_ipprefix'):
            ipp = get_ipprefix_from_db(self.session, self.req.env.remote_ip)

        # Are we allowing by IP Prefix?
        if self.fsc.get('allow_by_ipprefix'):
            if ipp and ipp.allow:
                return 0

        # Are we blocking by IP Prefix?
        if self.fsc.get('deny_by_ipprefix') and self.user is None:
            # Some URLs should be allowed through an IPPrefix block:
            # We don't allow request_account or reset_password etc. here.
            # They would need to use another ISP or et ORCID.
            allowed_url_prefixes = ('/login', '/orcid', '/noirlabsso', '/logout')
            allowed_url = False
            if self.uri_starts_with(allowed_url_prefixes):
                allowed_url = True

            if ipp and ipp.deny and not allowed_url:
                return self.BLOCKED_IPPREFIX

        # Are we using access levels?
        if self.fsc.get('use_access_levels'):
            if self.access_level == ACCESS_LEVEL_NONE:
                # Allowed with no session cookie. These should generally not be
                # human-oriented URLs, other than the login URLS.
                # Include here APIs that we want people to  be able to hit
                # without a session cookie, from any non-blocked user agent.
                # searchform is handled specifically later.
                # Whether to have 'file' here is non-obvious. I think we don't.
                # It would be allowed by user_agent in some cases.
                allowed_url_prefixes = (
                    '/jsonfilelist', '/jsonfilenames', '/jsonsummary',
                    '/jsonqastate', '/jsoncalmgr',
                    '/login', '/orcid', '/noirlabsso', '/logout', '/whoami',
                    '/request_account', '/request_password_reset', '/password_reset',
                    '/sitemap.xml', '/static', '/help'
                )
                # Need to check '/' explicitly here, can't be a prefix
                if self.req.env.uri == '/' or \
                        self.uri_starts_with(allowed_url_prefixes):
                    return 0

                # Very specific URL to request an anonymous session
                if self.usersession is None and \
                        self.ctx.req.env.unparsed_uri == '/searchform':
                    allowed = self.request_anonymous_session()
                    if allowed:
                        return 0

                return self.BLOCKED_ACCESS_LEVEL_NONE

            else:
                # We have a non-zero access level - check quotas. The quota
                # check is simplistic in that we don't attempt to figure out
                # how much data they are requesting. If they have any quota left
                # we allow the query, and then we deduct actual usage in the
                # handler code under .web
                allowed_url_prefixes = (
                    '/jsonfilelist', '/jsonfilenames', '/jsonsummary',
                    '/jsonqastate', '/jsoncalmgr',
                    '/login', '/orcid', '/noirlabsso', '/logout', '/whoami',
                    '/request_account', '/request_password_reset', '/password_reset',
                    '/sitemap.xml', '/static', '/help'
                )
                if self.uri_starts_with(allowed_url_prefixes):
                    return 0

                if self.uri_starts_with(('/file', '/download/')):
                    if not self.usersession.has_download_credit():
                        return self.BLOCKED_NO_DOWNLOAD_CREDIT
                else:
                    if not self.usersession.has_query_credit():
                        return self.BLOCKED_NO_QUERY_CREDIT
        return 0

    def request_anonymous_session(self):
        """
        We call this when a request has no usersession but hits the searchform
        with no selection defined.

        We could do things like call a captcha server here if needed.

        Returns True if granting an anonymous session, False otherwise
        """

        # Create an usersession and add it to the DB. We don't pass a user_id so
        # this will be an anonymous session.
        self._usersession = UserSession()
        self.session.add(self._usersession)
        self.session.commit()

        # Send them the cookie for subsequent requests
        # Cookie expires in 1 year. The session will expire sooner.
        exp = utcnow() + datetime.timedelta(seconds=31536000)
        self.cookies.set('gemini_archive_session', self._usersession.cookie,
                         expires=exp, path="/")

        # And update the access_level in the usagelog entry for this request
        self.usagelog.access_level = ACCESS_LEVEL_ANON
        return True
