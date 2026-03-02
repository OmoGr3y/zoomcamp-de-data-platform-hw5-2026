"""@bruin
name: ingestion.trips
type: python
image: python:3.11
connection: duckdb-default

materialization:
  type: table
  strategy: append

columns:
  - name: pickup_datetime
    type: timestamp
    description: "When the meter was engaged"
  - name: dropoff_datetime
    type: timestamp
    description: "When the meter was disengaged"
  - name: passenger_count
    type: integer
  - name: trip_distance
    type: float
  - name: payment_type
    type: integer
  - name: fare_amount
    type: float
  - name: total_amount
    type: float
@bruin"""

import os
import json
import pandas as pd
from datetime import datetime, timedelta
from dateutil.relativedelta import relativedelta
import requests
from io import BytesIO


def materialize():
    start_date = os.environ["BRUIN_START_DATE"]
    end_date = os.environ["BRUIN_END_DATE"]
    taxi_types = json.loads(os.environ.get("BRUIN_VARS", "{}")).get(
        "taxi_types", ["yellow"])

    # Parse dates
    start = datetime.strptime(start_date[:10], "%Y-%m-%d")
    end = datetime.strptime(end_date[:10], "%Y-%m-%d")

    all_data = []

    # Generate list of months between start and end dates
    current = start.replace(day=1)
    while current <= end:
        year_month = current.strftime("%Y-%m")

        for taxi_type in taxi_types:
            url = f"https://d37ci6vzurychx.cloudfront.net/trip-data/{taxi_type}_tripdata_{year_month}.parquet"

            try:
                print(f"Fetching: {url}")
                response = requests.get(url, timeout=30)
                response.raise_for_status()

                # Read parquet from bytes
                df = pd.read_parquet(BytesIO(response.content))

                # Add metadata columns
                df['taxi_type'] = taxi_type
                df['ingestion_date'] = year_month

                # Select only the columns we need (adjust based on actual NYC taxi schema)
                # Common columns across yellow/green taxi data
                columns_to_keep = [
                    'tpep_pickup_datetime', 'tpep_dropoff_datetime',  # yellow taxi naming
                    'lpep_pickup_datetime', 'lpep_dropoff_datetime',  # green taxi naming
                    'pickup_datetime', 'dropoff_datetime',  # generic fallback
                    'passenger_count', 'trip_distance', 'payment_type',
                    'fare_amount', 'total_amount', 'taxi_type', 'ingestion_date'
                ]

                # Keep only columns that exist in this dataset
                available_cols = [
                    col for col in columns_to_keep if col in df.columns]
                df = df[available_cols]

                # Standardize datetime column names
                if 'tpep_pickup_datetime' in df.columns:
                    df = df.rename(columns={
                        'tpep_pickup_datetime': 'pickup_datetime',
                        'tpep_dropoff_datetime': 'dropoff_datetime'
                    })
                elif 'lpep_pickup_datetime' in df.columns:
                    df = df.rename(columns={
                        'lpep_pickup_datetime': 'pickup_datetime',
                        'lpep_dropoff_datetime': 'dropoff_datetime'
                    })

                all_data.append(df)
                print(
                    f"Successfully loaded {len(df)} rows for {taxi_type} {year_month}")

            except Exception as e:
                print(f"Failed to fetch {url}: {e}")
                # Continue with other files if one fails
                continue

        # Move to next month
        current += relativedelta(months=1)

    # Combine all dataframes
    if all_data:
        final_dataframe = pd.concat(all_data, ignore_index=True)
        print(f"Total rows loaded: {len(final_dataframe)}")
        return final_dataframe
    else:
        # Return empty dataframe with correct schema if no data fetched
        final_dataframe = pd.DataFrame(columns=[
            'pickup_datetime', 'dropoff_datetime', 'passenger_count',
            'trip_distance', 'payment_type', 'fare_amount', 'total_amount'
        ])
        return final_dataframe
