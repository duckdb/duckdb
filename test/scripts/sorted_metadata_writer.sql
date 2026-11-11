SET threads=2;
SET memory_limit='256MB';
SET checkpoint_threshold='1TB';
PRAGMA disable_checkpoint_on_shutdown;
CREATE TABLE events(k BIGINT, event_time TIMESTAMP, payload VARCHAR)
SORTED BY(CAST(event_time AS DATE), k);
COMMENT ON TABLE events IS 'compatibility check';
INSERT INTO events
SELECT 262143-i, TIMESTAMP '2024-01-01' + i * INTERVAL '1 minute', 'value-' || i
FROM range(262144) t(i);
ALTER TABLE events RENAME COLUMN k TO event_id;
ALTER TABLE events SET SORTED BY(event_id);
DELETE FROM events WHERE event_id < 32;
