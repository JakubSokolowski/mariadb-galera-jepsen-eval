FROM mariadb:12.1.2

# Pre-seed a clean MariaDB data directory (without grastate.dat) so Firecracker
# boots all 3 nodes quickly and wipe_restart re-seeds a fresh datadir for SST rejoin.
RUN rm -rf /var/lib/mysql/* && \
    mariadb-install-db --user=mysql --datadir=/var/lib/mysql --auth-root-authentication-method=normal >/dev/null && \
    mariadbd --user=mysql --datadir=/var/lib/mysql --skip-networking --socket=/tmp/init.sock \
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
    rm -f /var/lib/mysql/grastate.dat /var/lib/mysql/galera.cache /var/lib/mysql/gvwstate.dat /tmp/init.sock && \
    chown -R mysql:mysql /var/lib/mysql

COPY galera/entrypoint.sh /usr/local/bin/galera-entrypoint.sh
RUN chmod +x /usr/local/bin/galera-entrypoint.sh

ENTRYPOINT ["/usr/local/bin/galera-entrypoint.sh"]
