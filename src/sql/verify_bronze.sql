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

-- V1 : destinations directes distinctes depuis CDG (attendu 237)
SELECT COUNT(DISTINCT dst) AS cdg_destinations_brut
FROM routes
WHERE src = 'CDG' AND stops = 0;

-- V2 : pays atteignables en direct depuis CDG + ORY (attendu 109 sur 237)
SELECT COUNT(DISTINCT a.country) AS paris_countries_brut,
       (SELECT COUNT(DISTINCT country) FROM airports) AS countries_total,
       ROUND(100.0 * COUNT(DISTINCT a.country) / (SELECT COUNT(DISTINCT country) FROM airports), 1) AS pct
FROM routes AS r
JOIN airports AS a ON a.airport_id = r.dst_id
WHERE r.src IN ('CDG', 'ORY') AND r.stops = 0;

-- Côté pipeline : le gold exporté en Parquet par Spark
SELECT destinations AS cdg_destinations_gold
FROM read_parquet(getvariable('bucket') || '/export/gold/airport_connectivity/*.parquet')
WHERE iata = 'CDG';

SELECT * FROM read_parquet(getvariable('bucket') || '/export/gold/country_reachability/*.parquet');
