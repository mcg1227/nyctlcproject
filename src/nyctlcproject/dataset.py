import duckdb
import polars as pl

from .config import data_path


# Count total trips and zero length/time trips in a given month
def count_stats(month: str) -> pl.DataFrame:
    month_data = data_path + f"yellow_tripdata_2025-{month}.parquet"
    countsdat = duckdb.sql(f"""
    WITH trip_counts AS (
        SELECT
            COUNT(*) AS total_trips,
            COUNT(*) FILTER (WHERE trip_distance = 0) AS zero_distance,
            COUNT(*) FILTER (WHERE tpep_pickup_datetime >= tpep_dropoff_datetime) AS zero_time,
            COUNT(*) FILTER (WHERE trip_distance = 0 AND tpep_pickup_datetime >= tpep_dropoff_datetime) AS zero_trip
        FROM read_parquet('{month_data}')
    )
    SELECT total_trips, zero_distance, zero_time, zero_trip, total_trips - (zero_distance + zero_time) AS valid_trips
    FROM trip_counts
    """)
    if countsdat is None:
        raise ValueError("Query did not return a relation.")
    counts = countsdat.pl()
    return counts


# Extract nonzero length trip information
def nonzero_trips(month: str) -> pl.DataFrame:
    month_data = data_path + f"yellow_tripdata_2025-{month}.parquet"
    tripsdat = duckdb.sql(f"""
    SELECT
        trip_distance,
        tpep_pickup_datetime,
        tpep_dropoff_datetime,
        passenger_count,
        RatecodeID,
        PULocationID,
        DOLocationID,
        payment_type,
        fare_amount,
        tolls_amount,
        improvement_surcharge,
        congestion_surcharge,
        cbd_congestion_fee,
        airport_fee,
        extra,
        mta_tax,
        tip_amount,
        total_amount
    FROM read_parquet('{month_data}')
    WHERE trip_distance = 0 OR tpep_pickup_datetime >= tpep_dropoff_datetime
    """)
    if tripsdat is None:
        raise ValueError("Query did not return a relation.")
    trips = tripsdat.pl()
    return trips
