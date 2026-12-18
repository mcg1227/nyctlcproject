from datetime import datetime

import duckdb
import pandera.polars as pa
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
        Airport_fee,
        extra,
        mta_tax,
        tip_amount,
        total_amount
    FROM read_parquet('{month_data}')
    WHERE trip_distance != 0 OR tpep_pickup_datetime < tpep_dropoff_datetime
    """)
    if tripsdat is None:
        raise ValueError("Query did not return a relation.")
    trips = tripsdat.pl()

    # Pandera schema for validation
    schema = pa.DataFrameSchema(
        {
            "trip_distance": pa.Column(float),
            "tpep_pickup_datetime": pa.Column(datetime),
            "tpep_dropoff_datetime": pa.Column(datetime),
            "passenger_count": pa.Column(int, nullable=True),
            "RatecodeID": pa.Column(int, nullable=True),
            "PULocationID": pa.Column(int, coerce=True),
            "DOLocationID": pa.Column(int, coerce=True),
            "payment_type": pa.Column(int, coerce=True),
            "fare_amount": pa.Column(float),
            "tolls_amount": pa.Column(float),
            "improvement_surcharge": pa.Column(float),
            "congestion_surcharge": pa.Column(float, nullable=True),
            "cbd_congestion_fee": pa.Column(float, nullable=True),
            "Airport_fee": pa.Column(float, nullable=True),
            "extra": pa.Column(float, nullable=True),
            "mta_tax": pa.Column(float),
            "tip_amount": pa.Column(float),
            "total_amount": pa.Column(float),
        },
    )

    validated_trips = schema.validate(trips)
    return validated_trips
