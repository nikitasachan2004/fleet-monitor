-- 002_soft_delete_rules.sql: Preserve incident history when rules are deleted
ALTER TABLE rules ADD COLUMN IF NOT EXISTS deleted_at TIMESTAMPTZ;
