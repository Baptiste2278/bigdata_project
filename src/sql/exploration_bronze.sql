CREATE OR REPLACE TEMP VIEW routes AS
SELECT * FROM read_csv(getvariable('bucket') || '/bronze/openflights/routes.dat',
    header = false, nullstr = '\N', quote = '"', escape = '"',
    columns = {'airline': 'VARCHAR', 'airline_id': 'VARCHAR', 'src': 'VARCHAR', 'src_id': 'VARCHAR',
               'dst': 'VARCHAR', 'dst_id': 'VARCHAR', 'codeshare': 'VARCHAR', 'stops': 'INTEGER',
               'equipment': 'VARCHAR'});

CREATE OR REPLACE TEMP VIEW airports AS
SELECT * FROM read_csv(getvariable('bucket') || '/bronze/openflights/airports.dat',
    header = false, nullstr = '\N', quote = '"', escape = '"',
    columns = {'airport_id': 'VARCHAR', 'name': 'VARCHAR', 'city': 'VARCHAR', 'country': 'VARCHAR',
               'iata': 'VARCHAR', 'icao': 'VARCHAR', 'latitude': 'DOUBLE', 'longitude': 'DOUBLE',
               'altitude': 'INTEGER', 'timezone': 'VARCHAR', 'dst': 'VARCHAR', 'tz_database': 'VARCHAR',
               'type': 'VARCHAR', 'source': 'VARCHAR'});

SUMMARIZE routes;

-- Identifiants manquants dans les routes
SELECT COUNT(*) FILTER (WHERE airline_id IS NULL) AS airline_id_null,
       COUNT(*) FILTER (WHERE src_id IS NULL)     AS src_id_null,
       COUNT(*) FILTER (WHERE dst_id IS NULL)     AS dst_id_null
FROM routes;

-- Routes orphelines : aéroport absent de airports.dat
SELECT COUNT(*) AS src_orphans
FROM routes AS r
ANTI JOIN airports AS a ON a.airport_id = r.src_id
WHERE r.src_id IS NOT NULL;

SELECT COUNT(*) AS dst_orphans
FROM routes AS r
ANTI JOIN airports AS a ON a.airport_id = r.dst_id
WHERE r.dst_id IS NOT NULL;

-- Doublons et boucles
SELECT COUNT(*) - COUNT(DISTINCT (airline, src, dst)) AS duplicates,
       COUNT(*) FILTER (WHERE src = dst)                 AS self_loops
FROM routes;
