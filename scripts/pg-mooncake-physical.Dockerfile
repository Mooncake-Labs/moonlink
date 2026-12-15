FROM mooncakelabs/pg_mooncake:18-v0.3
COPY pg_mooncake.so /usr/lib/postgresql/18/lib/pg_mooncake.so
RUN sed -i 's/^wal_level = logical$/wal_level = replica/' /usr/share/postgresql/postgresql.conf.sample && grep '^wal_level = replica$' /usr/share/postgresql/postgresql.conf.sample
