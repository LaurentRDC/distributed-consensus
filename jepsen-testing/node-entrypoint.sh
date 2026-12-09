#!/bin/sh
set -eu

mkdir -p /root/.ssh /run/sshd
chmod 700 /root/.ssh
cp /keys/id_ed25519.pub /root/.ssh/authorized_keys
chmod 600 /root/.ssh/authorized_keys

exec /usr/sbin/sshd -D -e \
    -o PermitRootLogin=prohibit-password \
    -o PasswordAuthentication=no
