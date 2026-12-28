CREATE TABLE IF NOT EXISTS relay_jobs (
  id text PRIMARY KEY,
  kind text NOT NULL,
  input integer NOT NULL,
  priority integer NOT NULL,
  max_attempts integer NOT NULL CHECK(max_attempts between 1 and 10),
  state text NOT NULL DEFAULT 'queued' CHECK(state IN ('queued','running','done','failed','cancelled')),
  attempt integer NOT NULL DEFAULT 0,
  owner text NOT NULL DEFAULT '',
  result text NOT NULL DEFAULT '',
  submitted timestamptz NOT NULL DEFAULT clock_timestamp(),
  ready timestamptz NOT NULL DEFAULT clock_timestamp(),
  expires timestamptz,
  first_claim timestamptz,
  completed timestamptz
);
CREATE INDEX IF NOT EXISTS relay_ready ON relay_jobs(priority DESC, ready, id) WHERE state='queued';
CREATE INDEX IF NOT EXISTS relay_expiry ON relay_jobs(expires) WHERE state='running';
CREATE TABLE IF NOT EXISTS relay_workers (
  name text PRIMARY KEY, seen timestamptz NOT NULL DEFAULT clock_timestamp()
);
