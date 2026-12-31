#! /usr/bin/env python3

import datetime
from argparse import ArgumentParser

from sqlalchemy import select

from fits_storage.logger import logger, setdebug, setdemon

from fits_storage.db import sessionfactory

from fits_storage.server.orm.user import User, ACCESS_LEVEL_BASIC, \
    ACCESS_LEVEL_INTERMEDIATE, ACCESS_LEVEL_ADVANCED
from fits_storage.server.orm.userprogram import UserProgram

from fits_storage.config import get_config
fsc = get_config()

"""
Script to refresh the user access levels and quotas. Run this daily from cron.

First, any users with ACCESS_LEVEL_BASIC who have PI access to a program are
upgraded to ACCESS_LEVEL_INTERMEDIATE. Then, the query and download credit of
all users who are due a topup is topped up, according to their access level.
Users who just got upgraded are always due a topup.
"""

parser = ArgumentParser(prog='refresh_user_quotas.py',
                        description='Upgrade the access level of users with PI '
                                    'access to data, and top up the query and '
                                    'download credit of users who are due')
parser.add_argument("--dryrun", action="store_true", dest="dryrun",
                    default=False,
                    help="Log what would be done, but do not actually do it")
parser.add_argument("--debug", action="store_true", dest="debug",
                    default=False, help="Increase log level to debug")
parser.add_argument("--demon", action="store_true", dest="demon", default=False,
                    help="Run as background demon, do not generate stdout")
options = parser.parse_args()

# Logging level to debug? Include stdio log?
setdebug(options.debug)
setdemon(options.demon)

# Announce startup
logger.info("***   refresh_user_quotas.py - starting up at %s",
            datetime.datetime.now())
logger.debug("Config files used: %s", ', '.join(fsc.configfiles_used))

if options.dryrun:
    logger.info("Dry run - no changes will be made")

# Users whose access level is missing from these would get their credit set to
# zero, even if it was unlimited, so don't go any further if that's the case.
for item in ('user_topup_days', 'user_query_topup', 'user_query_max',
             'user_download_topup', 'user_download_max'):
    for level in (ACCESS_LEVEL_BASIC, ACCESS_LEVEL_INTERMEDIATE,
                  ACCESS_LEVEL_ADVANCED):
        if level not in (fsc.get(item) or {}):
            logger.error("Access level %d is not defined in %s in the Fits "
                         "Storage Configuration. Exiting", level, item)
            exit(1)

session = sessionfactory()

# Upgrade users with PI access. Only program_id entries in the userprogram
# table are PI access. The observation_id and filename entries are where we
# granted someone access to specific data.
pi_user_ids = select(UserProgram.user_id) \
    .where(UserProgram.program_id.is_not(None)) \
    .where(UserProgram.program_id != '')
statement = select(User).where(User.access_level == ACCESS_LEVEL_BASIC) \
    .where(User.id.in_(pi_user_ids)).order_by(User.id)

num = 0
for user in session.scalars(statement).all():
    logger.info("Upgrading user id %d - %s from access level %d to %d",
                user.id, user.username, user.access_level,
                ACCESS_LEVEL_INTERMEDIATE)
    user.access_level = ACCESS_LEVEL_INTERMEDIATE
    # Make them due a topup now, so they get the extra credit straight away
    user.last_credit_topup = None
    num += 1

if not options.dryrun:
    session.commit()
logger.info("Upgraded %d users with PI access", num)

# Top up the credit of all users who are due
user_ids = session.scalars(select(User.id).order_by(User.id)).all()
logger.info("%d users to check for credit topup", len(user_ids))

num = 0
for user_id in user_ids:
    # Get each user as we need them, and commit each one straight away, as the
    # web server could be updating their credit while we are running.
    user = session.get(User, user_id)
    if user is None:
        logger.debug("User id %d no longer exists", user_id)
        continue

    last_credit_topup = user.last_credit_topup
    query_credit = user.query_credit
    download_credit = user.download_credit

    # This checks if a topup is due, and applies the maximum values
    user.refresh_credit()

    if user.last_credit_topup == last_credit_topup:
        logger.debug("User id %d - %s is not due, last topup was at %s",
                     user.id, user.username, last_credit_topup)
        continue

    if (user.query_credit, user.download_credit) == \
            (query_credit, download_credit):
        # Already at the maximum, unlimited, or has no access
        logger.debug("User id %d - %s was due, but their credit is unchanged",
                     user.id, user.username)
    else:
        logger.info("Topped up user id %d - %s (access level %s): "
                    "query credit %s -> %s, download credit %s -> %s",
                    user.id, user.username, user.access_level,
                    query_credit, user.query_credit,
                    download_credit, user.download_credit)
        num += 1

    if not options.dryrun:
        session.commit()

logger.info("Topped up credit for %d users", num)

if options.dryrun:
    session.rollback()
session.close()

logger.info("***   refresh_user_quotas.py - exiting normally at %s",
            datetime.datetime.now())
