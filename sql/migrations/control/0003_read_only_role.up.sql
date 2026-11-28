-- Migration control 0003 (UP): role chỉ đọc `n06_control_ro` cho Metabase (ADR-0017 Phương án A).
-- Idempotent. Chỉ cấp CONNECT trên `n06_control`, USAGE trên `public` và SELECT duy nhất trên
-- `quality_metrics` (không cấp quyền trên `runs`, `current_snapshot`, `ingest_batches`).
-- Mật khẩu KHÔNG nằm trong migration: đặt bằng `ALTER ROLE n06_control_ro PASSWORD ...` từ `.env`.

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'n06_control_ro') THEN
        CREATE ROLE n06_control_ro LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
    END IF;
EXCEPTION
    WHEN duplicate_object THEN
        NULL;
END
$$;

DO $$
BEGIN
    EXECUTE format('GRANT CONNECT ON DATABASE %I TO n06_control_ro', current_database());
    GRANT USAGE ON SCHEMA public TO n06_control_ro;
    REVOKE ALL ON ALL TABLES IN SCHEMA public FROM n06_control_ro;
    GRANT SELECT ON TABLE public.quality_metrics TO n06_control_ro;
END
$$;
