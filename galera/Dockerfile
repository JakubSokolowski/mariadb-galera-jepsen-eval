FROM mariadb:12.1.2

# Pre-seed a clean MariaDB data directory in /opt/mysql-seed (outside the mounted
# /var/lib/mysql crash volume) so the bootstrap node seeds its ext4 volume quickly
# and wipe_restart leaves an empty datadir for SST rejoin.
RUN mkdir -p /opt/mysql-seed && \
    mariadb-install-db --user=mysql --datadir=/opt/mysql-seed --auth-root-authentication-method=normal >/dev/null && \
    mariadbd --user=mysql --datadir=/opt/mysql-seed --skip-networking --socket=/tmp/init.sock \
      --innodb-buffer-pool-size=32M --innodb-log-file-size=16M & \
    pid="$!" && \
    for i in $(seq 1 60); do \
      mariadb --socket=/tmp/init.sock -u root -e "SELECT 1" >/dev/null 2>&1 && break; \
      sleep 0.2; \
    done && \
    mariadb --socket=/tmp/init.sock -u root -e " \
      CREATE USER IF NOT EXISTS 'root'@'%' IDENTIFIED BY ''; \
      GRANT ALL PRIVILEGES ON *.* TO 'root'@'%' WITH GRANT OPTION; \
      CREATE DATABASE IF NOT EXISTS evaldb; \
      FLUSH PRIVILEGES; \
    " && \
    mariadb-admin --socket=/tmp/init.sock -u root shutdown && \
    wait "$pid" && \
    rm -f /opt/mysql-seed/grastate.dat /opt/mysql-seed/galera.cache /opt/mysql-seed/gvwstate.dat /tmp/init.sock && \
    chown -R mysql:mysql /opt/mysql-seed && \
    rm -rf /var/lib/mysql/*

COPY galera/entrypoint.sh /usr/local/bin/galera-entrypoint.sh
RUN chmod +x /usr/local/bin/galera-entrypoint.sh

ENTRYPOINT ["/usr/local/bin/galera-entrypoint.sh"]
