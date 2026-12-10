"""Bronze -> silver : lit les .dat bruts sur S3, nettoie et écrit les tables Iceberg of.silver.*."""
import time

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from common import BRONZE, banner, build_spark

# Source figée au commit 1db9191 : ces nombres ne bougent pas
EXPECTED_ROWS = {"airports": 7698, "airlines": 6162, "routes": 67663}
COLUMNS = {
    "airports": ["airport_id", "name", "city", "country", "iata", "icao", "latitude", "longitude",
                 "altitude", "timezone", "dst", "tz_database", "type", "source"],
    "airlines": ["airline_id", "name", "alias", "iata", "icao", "callsign", "country", "active"],
    "routes": ["airline", "airline_id", "src_airport", "src_airport_id", "dst_airport",
               "dst_airport_id", "codeshare", "stops", "equipment"],
}


def read_bronze(spark, name):
    # Pas d'en-tête, nulls écrits \N, guillemets doublés : escape='"' évite de casser la ligne "Jayrow"
    schema = StructType([StructField(c, StringType()) for c in COLUMNS[name]])
    return (spark.read.schema(schema)
            .option("header", "false").option("nullValue", "\\N")
            .option("quote", '"').option("escape", '"')
            .csv(f"{BRONZE}/{name}.dat"))


def code(col):
    c = F.upper(F.trim(F.col(col)))
    return F.when(c.isNull() | c.isin("", "-", "N/A"), F.lit(None)).otherwise(c)


def to_int(col):
    return F.expr(f"try_cast({col} AS INT)")


def to_double(col):
    return F.expr(f"try_cast({col} AS DOUBLE)")


def clean_airports(raw):
    return (raw.select(
                to_int("airport_id").alias("airport_id"), F.trim("name").alias("name"),
                F.trim("city").alias("city"), F.trim("country").alias("country"),
                code("iata").alias("iata"), code("icao").alias("icao"),
                to_double("latitude").alias("latitude"), to_double("longitude").alias("longitude"),
                to_int("altitude").alias("altitude_ft"), F.col("tz_database"))
            .filter(F.col("airport_id").isNotNull())
            .dropDuplicates(["airport_id"]))


def clean_airlines(raw):
    return (raw.select(
                to_int("airline_id").alias("airline_id"), F.trim("name").alias("name"),
                code("iata").alias("iata"), code("icao").alias("icao"),
                F.trim("country").alias("country"),
                F.coalesce(F.col("active") == "Y", F.lit(False)).alias("is_active"))
            .filter(F.col("airline_id").isNotNull())
            .dropDuplicates(["airline_id"]))


def clean_routes(raw, airports):
    # Correspondance code IATA/ICAO -> airport_id, pour récupérer les ID \N
    codes = (airports.select(F.col("iata").alias("code"), "airport_id")
             .unionByName(airports.select(F.col("icao").alias("code"), "airport_id"))
             .filter(F.col("code").isNotNull()).dropDuplicates(["code"]))
    src_lu = codes.select(F.col("code").alias("src_code"), F.col("airport_id").alias("src_lookup"))
    dst_lu = codes.select(F.col("code").alias("dst_code"), F.col("airport_id").alias("dst_lookup"))
    src_ok = airports.select(F.col("airport_id").alias("src_airport_id"), F.lit(True).alias("src_known"))
    dst_ok = airports.select(F.col("airport_id").alias("dst_airport_id"), F.lit(True).alias("dst_known"))

    typed = raw.select(
        code("airline").alias("airline_code"), to_int("airline_id").alias("airline_id"),
        code("src_airport").alias("src_code"), to_int("src_airport_id").alias("src_id_raw"),
        code("dst_airport").alias("dst_code"), to_int("dst_airport_id").alias("dst_id_raw"),
        F.coalesce(F.col("codeshare") == "Y", F.lit(False)).alias("is_codeshare"),
        to_int("stops").alias("stops"), F.trim("equipment").alias("equipment"))

    # Petites tables de référence : broadcast, pas de shuffle (cours Spark SQL)
    return (typed
        .join(F.broadcast(src_lu), "src_code", "left")
        .join(F.broadcast(dst_lu), "dst_code", "left")
        .withColumn("src_id_recovered", F.col("src_id_raw").isNull() & F.col("src_lookup").isNotNull())
        .withColumn("dst_id_recovered", F.col("dst_id_raw").isNull() & F.col("dst_lookup").isNotNull())
        .withColumn("src_airport_id", F.coalesce("src_id_raw", "src_lookup"))
        .withColumn("dst_airport_id", F.coalesce("dst_id_raw", "dst_lookup"))
        .join(F.broadcast(src_ok), "src_airport_id", "left")
        .join(F.broadcast(dst_ok), "dst_airport_id", "left")
        .withColumn("invalid_reason",
            F.when(F.col("src_airport_id").isNull(), "src_unknown")
             .when(F.col("src_known").isNull(), "src_orphan_id")
             .when(F.col("dst_airport_id").isNull(), "dst_unknown")
             .when(F.col("dst_known").isNull(), "dst_orphan_id")
             .when(F.col("src_airport_id") == F.col("dst_airport_id"), "self_loop"))
        .withColumn("is_valid", F.col("invalid_reason").isNull())
        .withColumn("route_id", F.substring(
            F.sha2(F.concat_ws("|", "airline_code", "src_code", "dst_code"), 256), 1, 16))
        .select("route_id", "airline_code", "airline_id", "src_code", "src_airport_id",
                "dst_code", "dst_airport_id", "is_codeshare", "stops", "equipment",
                "src_id_recovered", "dst_id_recovered", "is_valid", "invalid_reason"))


def dq_checks(rt_raw, airports, airlines, routes):
    checks = [
        ("routes", "airline_id_null", routes.filter(F.col("airline_id").isNull()).count()),
        ("routes", "src_id_null_in_bronze", rt_raw.filter(F.col("src_airport_id").isNull()).count()),
        ("routes", "dst_id_null_in_bronze", rt_raw.filter(F.col("dst_airport_id").isNull()).count()),
        ("routes", "src_id_recovered", routes.filter("src_id_recovered").count()),
        ("routes", "dst_id_recovered", routes.filter("dst_id_recovered").count()),
        ("routes", "with_stops", routes.filter(F.col("stops") > 0).count()),
        ("routes", "equipment_null", routes.filter(F.col("equipment").isNull()).count()),
        ("airports", "iata_null", airports.filter(F.col("iata").isNull()).count()),
        ("airports", "tz_database_null", airports.filter(F.col("tz_database").isNull()).count()),
        ("airlines", "iata_null", airlines.filter(F.col("iata").isNull()).count()),
    ]
    for row in routes.filter(~F.col("is_valid")).groupBy("invalid_reason").count().collect():
        checks.append(("routes", f"invalid_{row['invalid_reason']}", row["count"]))
    return checks


def main():
    t0 = time.perf_counter()
    banner("bronze_to_silver start")
    spark = build_spark("openflights-bronze-to-silver")

    ap_raw, al_raw, rt_raw = (read_bronze(spark, n) for n in ("airports", "airlines", "routes"))
    airports = clean_airports(ap_raw).cache()
    airlines = clean_airlines(al_raw).cache()
    routes = clean_routes(rt_raw, airports).cache()

    # Aucune ligne perdue ni dupliquée entre bronze et silver
    for name, raw, clean in (("airports", ap_raw, airports), ("airlines", al_raw, airlines),
                             ("routes", rt_raw, routes)):
        n_raw, n_clean = raw.count(), clean.count()
        banner(f"{name}: bronze={n_raw} silver={n_clean}")
        assert n_raw == n_clean == EXPECTED_ROWS[name], (name, n_raw, n_clean)
    assert routes.select("route_id").distinct().count() == routes.count(), "route_id non unique"

    spark.sql("CREATE NAMESPACE IF NOT EXISTS of.silver")
    airports.writeTo("of.silver.airports").createOrReplace()
    airlines.writeTo("of.silver.airlines").createOrReplace()
    routes.writeTo("of.silver.routes").createOrReplace()

    dq = (spark.createDataFrame(dq_checks(rt_raw, airports, airlines, routes),
                                "table_name STRING, check_name STRING, rows_affected BIGINT")
          .withColumn("run_at", F.current_timestamp()))
    dq.writeTo("of.silver.dq_report").createOrReplace()
    dq.show(50, truncate=False)
    banner(f"bronze_to_silver done in {time.perf_counter() - t0:.1f}s")
    spark.stop()


if __name__ == "__main__":
    main()
