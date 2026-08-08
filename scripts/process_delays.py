from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, when, count, avg, sum as spark_sum,
    to_date, concat_ws, lit, round
)

# ── Spark Session ──
spark = SparkSession.builder \
    .appName("FlightDelaysAnalysis") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print("=" * 60)
print("  LECTURE DES DATASETS")
print("=" * 60)

# ── Lecture CSV ──
flights = spark.read.option("header", True).option("inferSchema", True).csv("/opt/spark/data/flights.csv")
airlines = spark.read.option("header", True).option("inferSchema", True).csv("/opt/spark/data/airlines.csv")
airports = spark.read.option("header", True).option("inferSchema", True).csv("/opt/spark/data/airports.csv")

print(f"Flights  : {flights.count():,} lignes")
print(f"Airlines : {airlines.count():,} lignes")
print(f"Airports : {airports.count():,} lignes")

# ── Nettoyage ──
flights_clean = flights.filter(
    (col("YEAR").isNotNull()) &
    (col("MONTH").isNotNull()) &
    (col("DAY").isNotNull()) &
    (col("AIRLINE").isNotNull()) &
    (col("ARRIVAL_DELAY").isNotNull())
).withColumn("flight_date", to_date(
    concat_ws("-", col("YEAR"), col("MONTH"), col("DAY")), "yyyy-M-d"
)).withColumn("is_delayed", when(col("ARRIVAL_DELAY") > 15, 1).otherwise(0))

# ── INDICATEUR 1 : Par COMPAGNIE ──
print("\n[1/3] Agrégation par COMPAGNIE...")

airlines_renamed = airlines \
    .withColumnRenamed("IATA_CODE", "airline_join_key") \
    .withColumnRenamed("AIRLINE", "airline_name")

flights_airline = flights_clean.join(
    airlines_renamed,
    flights_clean.AIRLINE == airlines_renamed.airline_join_key,
    "left"
).drop("airline_join_key")

delays_by_airline = flights_airline.groupBy("AIRLINE", "airline_name", "YEAR", "MONTH").agg(
    count("*").alias("total_flights"),
    spark_sum("is_delayed").alias("delayed_flights"),
    round(avg("is_delayed") * 100, 2).alias("delay_rate"),
    round(avg("ARRIVAL_DELAY"), 2).alias("avg_arrival_delay"),
    round(avg("DEPARTURE_DELAY"), 2).alias("avg_departure_delay")
).withColumnRenamed("AIRLINE", "airline_code") \
 .withColumnRenamed("YEAR", "year") \
 .withColumnRenamed("MONTH", "month")

# ── INDICATEUR 2 : Par AÉROPORT ──
print("\n[2/3] Agrégation par AÉROPORT...")

airports_renamed = airports \
    .withColumnRenamed("IATA_CODE", "airport_join_key") \
    .withColumnRenamed("AIRPORT", "airport_name")

flights_airport = flights_clean.join(
    airports_renamed,
    flights_clean.ORIGIN_AIRPORT == airports_renamed.airport_join_key,
    "left"
).drop("airport_join_key")

delays_by_airport = flights_airport.groupBy("ORIGIN_AIRPORT", "airport_name", "flight_date").agg(
    count("*").alias("total_flights"),
    spark_sum("is_delayed").alias("delayed_flights"),
    round(avg("is_delayed") * 100, 2).alias("delay_rate"),
    round(avg("ARRIVAL_DELAY"), 2).alias("avg_arrival_delay"),
    round(avg("DEPARTURE_DELAY"), 2).alias("avg_departure_delay")
).withColumnRenamed("ORIGIN_AIRPORT", "airport_code")

# ── INDICATEUR 3 : Par JOUR DE SEMAINE ──
print("\n[3/3] Agrégation par JOUR DE SEMAINE...")

from pyspark.sql.functions import create_map
day_map = create_map([
    lit(1), lit("Monday"), lit(2), lit("Tuesday"), lit(3), lit("Wednesday"),
    lit(4), lit("Thursday"), lit(5), lit("Friday"), lit(6), lit("Saturday"), lit(7), lit("Sunday")
])

flights_week = flights_airline.withColumn("day_name", day_map[col("DAY_OF_WEEK")])

delays_by_weekday = flights_week.groupBy("DAY_OF_WEEK", "day_name", "AIRLINE", "airline_name").agg(
    count("*").alias("total_flights"),
    spark_sum("is_delayed").alias("delayed_flights"),
    round(avg("is_delayed") * 100, 2).alias("delay_rate"),
    round(avg("ARRIVAL_DELAY"), 2).alias("avg_arrival_delay")
).withColumnRenamed("DAY_OF_WEEK", "day_of_week") \
 .withColumnRenamed("AIRLINE", "airline_code")

# ── ÉCRITURE DANS CASSANDRA (via driver Python + Pandas) ──
print("\n[4/4] Écriture dans Cassandra...")

from cassandra.cluster import Cluster

cluster = Cluster(["cassandra"], port=9042)
session = cluster.connect("flight_delays")

def to_native(val):
    """Convertit les types Spark/Java en types Python natifs"""
    if val is None:
        return None
    if hasattr(val, 'date'):
        return val.date()
    if hasattr(val, 'to_pydatetime'):
        return val.to_pydatetime().date()
    return val

# Table 1
df = delays_by_airline.toPandas()
print(f"   → delays_by_airline : {len(df)} lignes")
for _, r in df.iterrows():
    session.execute(
        """INSERT INTO delays_by_airline 
           (airline_code, airline_name, year, month, total_flights, delayed_flights, delay_rate, avg_arrival_delay, avg_departure_delay)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)""",
        (to_native(r.airline_code), to_native(r.airline_name), to_native(r.year), to_native(r.month),
         to_native(r.total_flights), to_native(r.delayed_flights), to_native(r.delay_rate),
         to_native(r.avg_arrival_delay), to_native(r.avg_departure_delay))
    )

# Table 2
df = delays_by_airport.toPandas()
print(f"   → delays_by_airport : {len(df)} lignes")
for _, r in df.iterrows():
    session.execute(
        """INSERT INTO delays_by_airport 
           (airport_code, airport_name, flight_date, total_flights, delayed_flights, delay_rate, avg_arrival_delay, avg_departure_delay)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s)""",
        (to_native(r.airport_code), to_native(r.airport_name), to_native(r.flight_date),
         to_native(r.total_flights), to_native(r.delayed_flights), to_native(r.delay_rate),
         to_native(r.avg_arrival_delay), to_native(r.avg_departure_delay))
    )

# Table 3
df = delays_by_weekday.toPandas()
print(f"   → delays_by_weekday : {len(df)} lignes")
for _, r in df.iterrows():
    session.execute(
        """INSERT INTO delays_by_weekday 
           (day_of_week, day_name, airline_code, airline_name, total_flights, delayed_flights, delay_rate, avg_arrival_delay)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s)""",
        (to_native(r.day_of_week), to_native(r.day_name), to_native(r.airline_code),
         to_native(r.airline_name), to_native(r.total_flights), to_native(r.delayed_flights),
         to_native(r.delay_rate), to_native(r.avg_arrival_delay))
    )

cluster.shutdown()

print("\n" + "=" * 60)
print("  ✅ TRAITEMENT TERMINÉ AVEC SUCCÈS")
print("=" * 60)

spark.stop()