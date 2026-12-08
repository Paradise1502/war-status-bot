-- Optional: a separate read-only database login for the NVR Stats website.
--
-- Without it the website uses the bot's DATABASE_URL, but still opens every
-- connection read-only. With it, even a bug in the website can't change bot
-- data, because Postgres itself refuses.
--
-- Run once in Railway: Postgres service > Data > Query (or psql), after the
-- bot has started at least once (it creates the web_sessions and
-- web_login_log tables). Replace CHANGE_ME with a long random password, then
-- set WEB_DATABASE_URL on the website service to the bot's DATABASE_URL with
-- the user and password swapped: postgresql://nvr_web:<password>@<host>:<port>/<db>

CREATE ROLE nvr_web LOGIN PASSWORD 'CHANGE_ME';

GRANT CONNECT ON DATABASE railway TO nvr_web;   -- "railway" is Railway's default database name
GRANT USAGE ON SCHEMA public TO nvr_web;

-- Read everything the bot stores
GRANT SELECT ON ALL TABLES IN SCHEMA public TO nvr_web;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO nvr_web;

-- Write only its own login tables
GRANT INSERT, UPDATE, DELETE ON web_sessions, web_login_log TO nvr_web;
GRANT USAGE ON SEQUENCE web_login_log_id_seq TO nvr_web;
