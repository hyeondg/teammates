-- Offline migration for the private native ACP database only.
-- Close teammates-rig first. No historical selection can be inferred safely.
ALTER TABLE rig_sessions ADD COLUMN model_id TEXT;
