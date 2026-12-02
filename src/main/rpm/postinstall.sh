# RPM %post: give the service user access to the files in /etc/knx-logger.
# Version 1.x operated as root. Thus an update must change the owner of the
# files that are already there.
#
# db.password: owner knx-logger, mode 0600. The service writes a warning if
#              the group or other users have permissions.
# ga.csv:      group knx-logger, mode 0640. The file contains names of
#              persons. Other users must not read it.
if [ -f /etc/knx-logger/db.password ]; then
    chown knx-logger:knx-logger /etc/knx-logger/db.password
    chmod 0600 /etc/knx-logger/db.password
fi
if [ -f /etc/knx-logger/ga.csv ]; then
    chgrp knx-logger /etc/knx-logger/ga.csv
    chmod 0640 /etc/knx-logger/ga.csv
fi
systemctl daemon-reload >/dev/null 2>&1 || :
exit 0
