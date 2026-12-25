ALTER TABLE platforms
ADD COLUMN disable_on_status_codes_json TEXT NOT NULL DEFAULT '[]';
