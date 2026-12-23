# Security

Report a vulnerability privately, through this repository's **Security** tab, **Report a vulnerability**. Please do not open a public issue for it.

The project is provided as is: there is no promised response time.

Before you put the server on the internet:

- put a TLS proxy in front of it, and limit connections per address there: a publishable key is public, and the server itself has no limit per address
- turn on row level security for every published table
- leave `PGCHANNEL_ALLOW_PUBLIC_CHANNELS` off unless every channel may be open
- name your origins in `PGCHANNEL_ALLOWED_ORIGINS`, not `*`
- keep the secret key and the replication login on servers only: that login can read every change of the whole Postgres server

Who can do what in the database:

- The owner of the database, or of a table with policies, can run code as the login that checks policies. That login is not a superuser and has no `REPLICATION`.
- Up to `0.1.0-alpha.1`, the owner of the database could also become a superuser when `pgchannel setup` ran. Upgrade, and check who is one: `select rolname from pg_roles where rolsuper`.
