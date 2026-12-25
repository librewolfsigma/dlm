-- Wave 2: per-job mirror URLs for health-scored failover.
-- Stored as a JSON array of validated http/https URLs (empty array = none).
ALTER TABLE jobs ADD COLUMN mirrors_json TEXT NOT NULL DEFAULT '[]';
