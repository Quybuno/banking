-- Migration control 0003 (DOWN): thu hồi mọi quyền của `n06_control_ro` trên database này.
-- Không DROP ROLE vì role thuộc cả cluster.

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'n06_control_ro') THEN
        REVOKE ALL ON ALL TABLES IN SCHEMA public FROM n06_control_ro;
        REVOKE USAGE ON SCHEMA public FROM n06_control_ro;
        EXECUTE format('REVOKE CONNECT ON DATABASE %I FROM n06_control_ro', current_database());
    END IF;
END
$$;
