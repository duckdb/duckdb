SET threads=2;
SET memory_limit='256MB';
SELECT CASE
    WHEN count(*)=262112 AND sum(event_id)=(SELECT sum(i) FROM range(32,262144) t(i))
    THEN 'data_ok' ELSE error('Business data changed') END AS verification
FROM events;
SELECT CASE WHEN count(*)=1 AND max(payload)='value-262101'
    THEN 'index_ok' ELSE error('Indexed lookup changed') END AS verification
FROM events WHERE event_id=42;
SELECT CASE
    WHEN count(*)=1 AND max(rule_version)=2 AND max(array_to_string(sort_keys, ','))='event_id'
    THEN 'rules_ok' ELSE error('Sort rule changed') END AS verification
FROM __duckdb_sort.rules WHERE schema_path='main' AND table_name='events';
SELECT CASE
    WHEN count(*)=1 AND bool_and(comment='compatibility check' AND NOT contains(sql, 'SORTED BY'))
    THEN 'catalog_ok' ELSE error('Native table definition changed') END AS verification
FROM duckdb_tables() WHERE schema_name='main' AND table_name='events';
SELECT CASE WHEN count(*)=262128 AND count_if(k!=262143-id)=0
    THEN 'incremental_data_ok' ELSE error('Incrementally sorted data changed') END AS verification
FROM incremental_events;
SELECT CASE WHEN count(*)=1 AND max(k)=262101
    THEN 'incremental_index_ok' ELSE error('Incremental ART lookup changed') END AS verification
FROM incremental_events WHERE id=42;
SELECT CASE WHEN count(DISTINCT run_id)=1 AND sum(row_count)=262144
    THEN 'incremental_progress_ok' ELSE error('Incremental progress changed') END AS verification
FROM __duckdb_sort.groups JOIN __duckdb_sort.rules USING(rule_id) WHERE table_name='incremental_events';
