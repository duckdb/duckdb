SET threads=2;
SET memory_limit='256MB';
SELECT CASE
    WHEN count(*)=262112 AND sum(event_id)=(SELECT sum(i) FROM range(32,262144) t(i))
    THEN 'data_ok' ELSE error('Business data changed') END AS verification
FROM events;
SELECT CASE
    WHEN count(*)=1 AND max(rule_version)=2 AND max(array_to_string(sort_keys, ','))='event_id'
    THEN 'rules_ok' ELSE error('Sort rule changed') END AS verification
FROM __duckdb_sort.rules WHERE schema_path='main' AND table_name='events';
SELECT CASE
    WHEN count(*)=1 AND bool_and(comment='compatibility check' AND NOT contains(sql, 'SORTED BY'))
    THEN 'catalog_ok' ELSE error('Native table definition changed') END AS verification
FROM duckdb_tables() WHERE schema_name='main' AND table_name='events';
