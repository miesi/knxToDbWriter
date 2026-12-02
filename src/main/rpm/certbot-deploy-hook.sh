#!/bin/sh
# certbot deploy hook for knx-logger. The RPM installs it as
# /etc/letsencrypt/renewal-hooks/deploy/knx-logger.sh.
#
# Why: the service operates as the user knx-logger and cannot read
# /etc/letsencrypt/live (the keys have mode 0600, owner root).
# What: copy the key and the certificate chain to /etc/knx-logger/tls
# (owner root, group knx-logger, mode 0640).
# The hook does not restart the service. The service examines the files each
# minute and uses the new certificate without a restart.
#
# certbot starts each script in renewal-hooks/deploy for each renewed
# certificate. Thus the hook compares RENEWED_LINEAGE with
# KNX_LOGGER_TLS_LINEAGE from /etc/sysconfig/knx-logger, and does nothing
# for other certificates.
#
# First installation (certbot does not start directory hooks for
# "certbot certonly"):
#   RENEWED_LINEAGE=/etc/letsencrypt/live/<name> /etc/letsencrypt/renewal-hooks/deploy/knx-logger.sh
set -eu

KNX_LOGGER_TLS_LINEAGE=""
if [ -r /etc/sysconfig/knx-logger ]; then
    . /etc/sysconfig/knx-logger
fi
[ -n "$KNX_LOGGER_TLS_LINEAGE" ] || exit 0
[ "${RENEWED_LINEAGE:-}" = "$KNX_LOGGER_TLS_LINEAGE" ] || exit 0

DIR=/etc/knx-logger/tls
install -d -o root -g knx-logger -m 0750 "$DIR"
# Copy to a temporary name first, then rename. Thus the service never reads
# a file that is not complete.
for f in privkey.pem fullchain.pem; do
    install -o root -g knx-logger -m 0640 "$RENEWED_LINEAGE/$f" "$DIR/.$f.new"
    mv -f "$DIR/.$f.new" "$DIR/$f"
done
logger -t knx-logger-certbot "copied the TLS certificate from $RENEWED_LINEAGE to $DIR"
exit 0
