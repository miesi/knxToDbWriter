# RPM %pre: make the system user and group for the service.
# The service operates as this user (systemd: User=knx-logger). It does not
# need root, because multicast and the HTTP port 8980 need no privileges.
getent group knx-logger >/dev/null || groupadd -r knx-logger
getent passwd knx-logger >/dev/null || \
    useradd -r -g knx-logger -d /opt/knx-logger -s /sbin/nologin \
        -c "KNX logger service" knx-logger
exit 0
