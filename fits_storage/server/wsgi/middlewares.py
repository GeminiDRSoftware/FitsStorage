"""
This module contains the various middleware layers in our WSGI stack.

ArchiveContextMiddleware

StaticServer serves static files (such as CSS files, help pages etc.). We
include this here so that the site is fully function if run through a purely
WSGI system such as the wsgiref.simple_server. In real-world deployments, the
web server would ideally be taking care of serving static pages directly
without passing them on to the WSGI layer.
"""
import os
import traceback
import mimetypes

from fits_storage.db import sessionfactory
from fits_storage.server.orm.usagelog import UsageLog

from .context import get_context, invalidate_context
from .returnobj import Return
from .request import Request
from .response import Response

from fits_storage.config import get_config

fsc = get_config()



ipprefix_blocked_msg = """
Login Required. Please visit https://archive.gemini.edu/login

Unfortunately, and like many on line data repositories, the Gemini Observatory
Archive has been subject to a massive increase in excessive and/or malicious
requests, often associated with AI training robots and associated malware. 
Your IP address range or ISP has been the source of excessive or malicious 
requests to this server and anonymous access has been denied. If you are a 
genuine Gemini Observatory Archive user, we apologize for the inconvenience. 

To get access to the archive, simply log in at https://archive.gemini.edu/login.
If you do not already have an account, we recommend using the login via ORCID 
option. If you do not already have an ORCID ID, register for free at 
https://orcid.org/register
"""

user_agent_blocked_msg = """
Unfortunately, and like many on line data repositories, the Gemini Observatory
Archive has been subject to a massive increase in excessive and/or malicious
requests, often associated with AI training robots and associated malware. 

This requests has been blocked. If you feel this is in error, please file a 
ticket on the Gemini Helpdesk. Please include the date and time this happened 
and the IP address you are attempting to connect from.
"""

access_level_none_blocked_msg = """
Unfortunately, and like many on line data repositories, the Gemini Observatory
Archive has been subject to a massive increase in excessive and/or malicious
requests, often associated with AI training robots and associated malware,
and we have been forced to place limits on anonymous access. 

To get access to the archive, simply log in at https://archive.gemini.edu/login.
If you do not already have an account, we recommend using the login via ORCID 
option. If you do not already have an ORCID ID, register for free at 
https://orcid.org/register
"""

out_of_quota_blocked_msg = """
Unfortunately, and like many on line data repositories, the Gemini Observatory
Archive has been subject to a massive increase in excessive and/or malicious
requests, often associated with AI training robots and associated malware,
and we have been forced to put usage quotas in place.

If you are logged in, your account has exceeded those quotas, sorry. 
Please file a helpdesk request at https://www.gemini.edu/observing/helpdesk/submit-general-helpdesk-request
with a sentence or two describing the work you are doing and we are generally 
happy to assign increased quotas on request.

If you are not logged in, you have used up the smaller quota we apply to anonymous 
users; to continue using to the archive, log in at https://archive.gemini.edu/login.
If you do not already have an account, we recommend using the login via ORCID 
option. If you do not already have an ORCID ID, register for free at 
https://orcid.org/register
"""

class ContextResponseIterator(object):
    def __init__(self, response, context_closer):
        self._resp = response
        self._context_closer = context_closer
        self._ctx = get_context()
        self._closed = False

    def __iter__(self):
        try:
            for chunk in self._ctx.resp:
                yield chunk
        except Exception as e:
            self._ctx.usagelog.add_note(traceback.format_exc())
            self.close()
            raise

    def close(self):
        if not self._closed:
            try:
                self._ctx.session.commit()
                self._ctx.usagelog.set_finals(self._ctx)
                self._ctx.session.commit()
                self._ctx.session.close()
            finally:
                self._context_closer()
                self._closed = True


class ArchiveContextMiddleware(object):
    """
    Takes care of:
    - providing the 'context', containing useful things like a database session,
    - looking up user privileges based on any session cookie in the request
    - adding an entry to the usagelog for each request that comes in.
    - denying anonymous requests from "blocked" IPPrefixes for the archive
    """

    def __init__(self, application):
        self.ctx = None
        self.application = application
        self.bytes_sent = 0
        fsc = get_config()

    def __call__(self, environ, start_response):
        self.ctx = get_context(initialize=True)
        # Set up the session and basics of the context
        try:
            session = sessionfactory()

            request = Request(session, environ)
            response = Response(session, environ, start_response)
            self.ctx.set_content(request, response, session)
        except Exception as e:
            self.close()
            raise

        # Basics of the context are done, let's continue by creating an entry
        # in the usagelog, and populate it from the context.
        try:
            usagelog = UsageLog(self.ctx)
            self.ctx.usagelog = usagelog

            session.add(usagelog)
            session.commit()
        except Exception as e:
            try:
                traceback.print_exc()
                session.commit()
                session.close()
                raise
            finally:
                self.close()

        # Request blocking. To block the request, return out of this code with
        # a blocked response. If we get to the end of this block, the request
        # will be fulfilled.

        blocked = self.ctx.block_request

        if blocked == self.ctx.BLOCKED_USERAGENT:
            usagelog.add_note(f"Blocked - User agent deny")
            self.ctx.resp.content_type = 'text/plain'
            self.ctx.resp.status = Return.HTTP_FORBIDDEN
            usagelog.status = self.ctx.resp.status
            session.commit()
            return self.ctx.resp.append(user_agent_blocked_msg).respond()

        if blocked == self.ctx.BLOCKED_IPPREFIX:
            usagelog.add_note(f"Blocked - IPPrefix")
            self.ctx.resp.content_type = 'text/plain'
            self.ctx.resp.status = Return.HTTP_FORBIDDEN
            usagelog.status = self.ctx.resp.status
            session.commit()
            return self.ctx.resp.append(ipprefix_blocked_msg).respond()

        if blocked == self.ctx.BLOCKED_ACCESS_LEVEL_NONE:
            usagelog.add_note(f"Blocked - Access Level None")
            self.ctx.resp.content_type = 'text/plain'
            self.ctx.resp.status = Return.HTTP_FORBIDDEN
            usagelog.status = self.ctx.resp.status
            session.commit()
            return self.ctx.resp.append(access_level_none_blocked_msg).respond()

        if blocked == self.ctx.BLOCKED_NO_QUERY_CREDIT:
            usagelog.add_note(f"Blocked - Out of Query Credit")
            self.ctx.resp.content_type = 'text/plain'
            self.ctx.resp.status = Return.HTTP_FORBIDDEN
            usagelog.status = self.ctx.resp.status
            session.commit()
            return self.ctx.resp.append(out_of_quota_blocked_msg).respond()

        if blocked == self.ctx.BLOCKED_NO_DOWNLOAD_CREDIT:
            usagelog.add_note(f"Blocked - Out of Download Credit")
            self.ctx.resp.content_type = 'text/plain'
            self.ctx.resp.status = Return.HTTP_FORBIDDEN
            usagelog.status = self.ctx.resp.status
            session.commit()
            return self.ctx.resp.append(out_of_quota_blocked_msg).respond()

        # Actually handle the request
        try:
            result = self.application(environ, start_response)
            return ContextResponseIterator(result, self.close)
        except Exception as e:
            try:
                traceback.print_exc()
                session.commit()
                # If response status is OK this means we got an error that
                # hasn't been captured down the line
                usagelog.add_note(traceback.format_exc())
                if self.ctx.resp.status == Return.HTTP_OK:
                    self.ctx.resp.status = Return.HTTP_INTERNAL_SERVER_ERROR
                usagelog.set_finals(self.ctx)
                session.commit()
                session.close()
                raise
            finally:
                self.close()

    def close(self):
        invalidate_context()


class StaticServer(object):
    """
    Middleware class. An instance of StaticServer will intercept /static
    queries and return the static file (relative to certain root directory).

    Ideally, /static will be dealt with at a higher level. In that case,
    this doesn't introduce a significant overhead.
    """
    def __init__(self, application):
        fsc = get_config()
        self.app = application
        self.root = fsc.htmldocroot

    def __call__(self, environ, start_response):
        fsc = get_config()
        ctx = get_context()

        uri = list(filter(len, ctx.req.env.uri.split('/')))
        if len(uri) > 1 and uri[0] == 'static':
            mtype, enc = mimetypes.guess_type(uri[-1])
            try:
                path = os.path.join(fsc.htmldocroot, '/'.join(uri[1:]))
                if mtype is not None:
                    ctx.resp.content_type = mtype
                return ctx.resp.append(open(path, 'rb').read()).respond()
            except IOError:
                ctx.resp.client_error(Return.HTTP_FORBIDDEN)
        if len(uri) > 1 and uri[0] == 'help':
            mtype, enc = mimetypes.guess_type(uri[-1])
            try:
                path = os.path.join(fsc.htmldocroot, '/'.join(uri))
                if mtype is not None:
                    ctx.resp.content_type = mtype
                return ctx.resp.append(open(path, 'rb').read()).respond()
            except IOError:
                ctx.resp.client_error(Return.HTTP_FORBIDDEN)
        return self.app(environ, start_response)
