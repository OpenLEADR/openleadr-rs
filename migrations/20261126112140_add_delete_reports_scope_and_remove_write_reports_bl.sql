-- Add migration script here
ALTER TYPE scope RENAME TO _scope;
CREATE TYPE scope AS ENUM (
    'read_all',
    'read_targets',
    'read_ven_objects',
    'write_programs',
    'write_events',
    'write_reports',
    'delete_reports_bl',
    'delete_reports_ven',
    'write_subscriptions_bl',
    'write_subscriptions_ven',
    'write_vens_bl',
    'write_vens_ven',
    'write_users',
    'delete_reports'
    );
ALTER TABLE "user" RENAME COLUMN scopes to _scopes;
ALTER TABLE "user"
    ADD COLUMN scopes scope[] NOT NULL DEFAULT '{}';
UPDATE "user" SET scopes = array(
    SELECT (CASE
        --  WHEN scope = 'write_reports_ven' THEN 'delete_reports_ven'
        WHEN scope = 'write_reports_ven' THEN 'write_reports'
        WHEN scope = 'write_reports_bl' THEN 'delete_reports_bl'
        ELSE scope::TEXT END)::scope
    FROM (SELECT unnest(_scopes) AS scope) AS s
);
ALTER TABLE "user" DROP COLUMN _scopes;
DROP TYPE _scope;
