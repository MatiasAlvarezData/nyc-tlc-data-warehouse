import os
import pandas as pd
from pathlib import Path
from snowflake.connector.pandas_tools import write_pandas
import snowflake.connector
from dotenv import load_dotenv

load_dotenv()

def get_conn():
    return snowflake.connector.connect(
        account  = os.environ['SNOWFLAKE_ACCOUNT'],
        user     = os.environ['SNOWFLAKE_USER'],
        password = os.environ['SNOWFLAKE_PASSWORD'],
        warehouse= os.environ['SNOWFLAKE_WAREHOUSE'],
        database = 'NYC_TLC',
        schema   = 'RAW',
        role     = 'DE_ROLE'
    )

def create_raw_tables(conn):
    
    conn.cursor().execute("""
        CREATE TABLE IF NOT EXISTS RAW.YELLOW_TRIPS (
            vendor_id            NUMBER,
            tpep_pickup_datetime TIMESTAMP_NTZ,
            tpep_dropoff_datetime TIMESTAMP_NTZ,
            passenger_count      NUMBER,
            trip_distance        FLOAT,
            ratecode_id          NUMBER,
            store_fwd_flag       VARCHAR(1),
            pu_location_id       NUMBER,
            do_location_id       NUMBER,
            payment_type         NUMBER,
            fare_amount          FLOAT,
            extra                FLOAT,
            mta_tax              FLOAT,
            tip_amount           FLOAT,
            tolls_amount         FLOAT,
            improvement_surcharge FLOAT,
            total_amount         FLOAT,
            congestion_surcharge FLOAT,
            airport_fee          FLOAT,
            _loaded_at           TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
        )
    """)
    conn.cursor().execute("""
        CREATE TABLE IF NOT EXISTS RAW.TAXI_ZONES (
            location_id  NUMBER,
            borough      VARCHAR(50),
            zone         VARCHAR(100),
            service_zone VARCHAR(50)
        )
    """)
    print("Raw tables created.")

def load_parquet(conn, parquet_path):
    print(f"Cargando {parquet_path.name}...")
    cursor = conn.cursor()
    cursor.execute("USE SCHEMA RAW")

    # Subir el archivo a un stage interno de Snowflake
    cursor.execute("CREATE STAGE IF NOT EXISTS raw_stage")
    cursor.execute(f"PUT file://{parquet_path.resolve()} @raw_stage AUTO_COMPRESS=FALSE OVERWRITE=TRUE")
    print(f"  → Archivo subido al stage")

    # Copiar desde el stage a la tabla
    cursor.execute(f"""
        COPY INTO YELLOW_TRIPS (
            VENDOR_ID, TPEP_PICKUP_DATETIME, TPEP_DROPOFF_DATETIME,
            PASSENGER_COUNT, TRIP_DISTANCE, RATECODE_ID,
            STORE_FWD_FLAG, PU_LOCATION_ID, DO_LOCATION_ID,
            PAYMENT_TYPE, FARE_AMOUNT, EXTRA, MTA_TAX,
            TIP_AMOUNT, TOLLS_AMOUNT, IMPROVEMENT_SURCHARGE,
            TOTAL_AMOUNT, CONGESTION_SURCHARGE, AIRPORT_FEE
        )
        FROM (
            SELECT
                $1:VendorID::NUMBER,
                $1:tpep_pickup_datetime::TIMESTAMP_NTZ,
                $1:tpep_dropoff_datetime::TIMESTAMP_NTZ,
                $1:passenger_count::NUMBER,
                $1:trip_distance::FLOAT,
                $1:RatecodeID::NUMBER,
                $1:store_and_fwd_flag::VARCHAR,
                $1:PULocationID::NUMBER,
                $1:DOLocationID::NUMBER,
                $1:payment_type::NUMBER,
                $1:fare_amount::FLOAT,
                $1:extra::FLOAT,
                $1:mta_tax::FLOAT,
                $1:tip_amount::FLOAT,
                $1:tolls_amount::FLOAT,
                $1:improvement_surcharge::FLOAT,
                $1:total_amount::FLOAT,
                $1:congestion_surcharge::FLOAT,
                $1:Airport_fee::FLOAT
            FROM @raw_stage/{parquet_path.name}
        )
        FILE_FORMAT = (TYPE = PARQUET)
        ON_ERROR = CONTINUE
    """)

    result = cursor.fetchone()
    print(f"  ✓ {parquet_path.name}: {result}")
    cursor.close()

def load_zones(conn, csv_path):
    df = pd.read_csv(csv_path)
    df.columns = [c.upper().replace(' ', '_') for c in df.columns]
    df = df.rename(columns={'LOCATIONID': 'LOCATION_ID'})

    cursor = conn.cursor()
    cursor.execute("USE SCHEMA RAW")
    cursor.execute("TRUNCATE TABLE TAXI_ZONES")

    cols = ', '.join(df.columns)
    placeholders = ', '.join(['%s'] * len(df.columns))
    sql = f"INSERT INTO TAXI_ZONES ({cols}) VALUES ({placeholders})"

    # Convertir fila por fila reemplazando NaN por None explícitamente
    data = []
    for _, row in df.iterrows():
        data.append(tuple(None if pd.isna(v) else v for v in row))

    cursor.executemany(sql, data)
    print(f"  -> {len(df)} zonas cargadas")
    cursor.close()

def main():
    conn = get_conn()
    create_raw_tables(conn)
    data_dir = Path("data/raw")
    for f in sorted(data_dir.glob("yellow_tripdata_*.parquet")):
        load_parquet(conn, f)
    load_zones(conn, data_dir / "taxi_zone_lookup.csv")
    conn.close()
    print("Load complete.")

if __name__ == "__main__":
    main()