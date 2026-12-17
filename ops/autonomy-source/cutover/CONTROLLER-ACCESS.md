# Maintenance controller database access

Use a fresh dedicated login named `autonomy_controller` in the isolated application database. The database administrator provisions authentication separately. The login must have no memberships, ownership, prior grants, or administrative attributes. Check inherited PUBLIC privileges and schema ownership before use. The grant script does not reset or certify an existing account.

After the owner bootstrap, apply [controller-grants.sql](controller-grants.sql) as the schema owner using psql with `-X -v ON_ERROR_STOP=1`. The transaction rejects administrative logins, role memberships and database or public schema creation authority. It grants the controller reads of the maintenance row and only the blocker columns needed for drain. Updates are limited to the four mutable fence columns. No task payload, provider token or publication permission is needed.

Set the controller's protected `AUTONOMY_MAINTENANCE_DB_URL` to this login. Keep migration and runtime credentials out of the controller environment. Repeat the privilege check after a restore and before any authorized cutover. The offline test uses a disposable cluster, a synthetic native probe and real local lease storage. It cannot certify a deployed account.
