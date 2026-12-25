CREATE TABLE IF NOT EXISTS platform_node_disables (
	platform_id  TEXT NOT NULL,
	node_hash    TEXT NOT NULL,
	reason       TEXT NOT NULL DEFAULT '',
	status_code  INTEGER NOT NULL DEFAULT 0,
	created_at_ns INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (platform_id, node_hash)
);
