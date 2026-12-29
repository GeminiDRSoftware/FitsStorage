import datetime

from sqlalchemy import Column, ForeignKey, BigInteger
from sqlalchemy.orm import relationship
from sqlalchemy import Integer, Text, DateTime

from fits_storage.core.orm import Base
from fits_storage import utcnow

from os import urandom
from base64 import standard_b64encode

from fits_storage.config import get_config
fsc = get_config()

class UserSession(Base):
    """
    This is the ORM class for archive sessions.
    These were previously part of the user table but were broken out to allow
    more flexible (eg anonymous) session handling.

    """
    __tablename__ = 'usersession'

    id = Column(Integer, primary_key=True)
    user_id = Column(Integer, ForeignKey('users.id'), nullable=True,
                     unique=True, index=True)

    cookie = Column(Text, nullable=False, index=True)
    query_credit = Column(Integer)
    download_credit = Column(BigInteger)
    created = Column(DateTime)
    expires = Column(DateTime)


    user = relationship('User', back_populates='usersession')


    def __init__(self, user_id=None):
        """
        Create a session record for the given user. user_id == None denotes
        an anonymous session.

        Parameters
        ----------
        user_id : int or None
            user table id for this user.
        """
        self.user_id = user_id
        self.created = utcnow()
        self.set_expires()
        self.set_cookie()
        self.set_credit()

    @property
    def anonymous(self):
        return self.user_id is None

    @property
    def valid(self):
        if self.expires is None:
            return True
        return utcnow() <= self.expires

    def set_expires(self):
        hours = fsc['anonymous_session_hours'] if self.anonymous \
            else fsc['user_session_hours']
        self.expires = utcnow() + datetime.timedelta(hours=hours)

    def set_cookie(self):
        """
        Generates a random session cookie string for this session.
        """
        self.cookie = standard_b64encode(urandom(256)).decode('utf-8')

    def set_credit(self):
        """
        Initialize the credit for this session. If this is an anonymous session,
        the values come from configuration. If it is a user session, the values
        in the session are None, and we refer to the values in the user table
        """
        if self.anonymous:
            self.query_credit = fsc.anonymous_session_query_credit
            self.download_credit = fsc.anonymous_session_download_credit
        else:
            self.query_credit = None
            self.download_credit = None

    def has_query_credit(self, n=1):
        """
        Does this session have at least n (default 1) units of query credit?
        If this is not an anonymous session, query the user table
        """
        credit = self.query_credit if self.anonymous else self.user.query_credit
        # credit of None means unlimited
        return credit is None or credit >= n

    def has_download_credit(self, n=1):
        """
        Does this session have at least n (default 1) bytes of download credit?
        If this is not an anonymous session, query the user table
        """
        credit = self.download_credit if self.anonymous else self.user.download_credit
        # credit of None means unlimited
        return credit is None or credit >= n

    def decrement_query_credit(self, n=1):
        """
        Decrement the query credit for this session by n (default 1).
        If this is not an anonymous session, update the user query credit
        """
        if self.anonymous:
            self.query_credit -= n
        else:
            if self.user.query_credit is not None:
                self.user.query_credit -= n

    def decrement_download_credit(self, n=1):
        """
        Decrement the download credit for this session by n (default 1) bytes.
        If this is not an anonymous session, update the user download credit
        """
        if self.anonymous:
            self.download_credit -= n
        else:
            if self.user.download_credit is not None:
                self.user.download_credit -= n
