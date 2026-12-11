CREATE TABLE events AS
SELECT i % 100000 AS k, i % 3 AS r, i AS ts, md5(i::VARCHAR) AS payload FROM range(20000000) t(i);
CREATE INDEX events_k ON events(k);
CHECKPOINT;
