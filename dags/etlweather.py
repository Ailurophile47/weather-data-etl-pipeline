from airflow import DAG
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.decorators import task
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

import json

# Location: Bangalore
LATITUDE = '12.9716'
LONGITUDE = '77.5946'
POSTGRES_CONN_ID = 'postgres_default'
API_CONN_ID = 'open_meteo_api'

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

## DAG
with DAG(
    dag_id='weather_etl_pipeline',
    default_args=default_args,
    schedule="0 */6 * * *",  # every 6 hours
    start_date=datetime(2025, 9, 1),
    catchup=False
) as dags:
    
    @task()
    def extract_weather_data():
        """Extract weather data from Open-Meteo API using Airflow Connection."""
        http_hook = HttpHook(http_conn_id=API_CONN_ID, method='GET')

        # Request hourly forecast data
        endpoint = (
            f'/v1/forecast?latitude={LATITUDE}&longitude={LONGITUDE}'
            f'&current_weather=true&hourly=temperature_2m,relativehumidity_2m'
        )
        response = http_hook.run(endpoint)

        if response.status_code == 200:
            return response.json()
        else:
            raise Exception(f"Failed to fetch weather data: {response.status_code}")
        
    @task()
    def transform_weather_data(weather_data):
        """Separate current weather and next 24h forecast."""
        current = weather_data['current_weather']

        # Slice only the first 24 hours
        times = weather_data['hourly']['time'][:24]
        temps = weather_data['hourly']['temperature_2m'][:24]
        humidities = weather_data['hourly']['relativehumidity_2m'][:24]
        forecast=[]
        for t, temp, hum in zip(times, temps, humidities):
            forecast.append({
                'latitude': LATITUDE,
                'longitude': LONGITUDE,
                'timestamp': t,
                'temperature': temp,
                'humidity': hum
            })

        return {
            "current": {
                'latitude': LATITUDE,
                'longitude': LONGITUDE,
                'temperature': current['temperature'],
                'windspeed': current['windspeed'],
                'winddirection': current['winddirection'],
                'weathercode': current['weathercode']
            },
            "forecast": forecast
        }
    
    @task()
    def load_weather_data(transformed_data):
        """Load transformed forecast data into PostgreSQL."""
        pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        conn = pg_hook.get_conn()
        cursor = conn.cursor()
           # Table for current weather
        cursor.execute("""
        CREATE TABLE IF NOT EXISTS weather_current (
            latitude FLOAT,
            longitude FLOAT,
            temperature FLOAT,
            windspeed FLOAT,
            winddirection FLOAT,
            weathercode INT,
            inserted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        """)
        # Insert current weather data
        cursor.execute("""
        INSERT INTO weather_current (latitude, longitude, temperature, windspeed, winddirection, weathercode)
        VALUES (%s, %s, %s, %s, %s, %s)
        """, (
            transformed_data['current']['latitude'],
            transformed_data['current']['longitude'],
            transformed_data['current']['temperature'],
            transformed_data['current']['windspeed'],
            transformed_data['current']['winddirection'],
            transformed_data['current']['weathercode']
        ))
        # Table for forecast
        cursor.execute("""
        CREATE TABLE IF NOT EXISTS weather_forecast_24h (
            latitude FLOAT,
            longitude FLOAT,
            timestamp TIMESTAMP,
            temperature FLOAT,
            humidity FLOAT,
            inserted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        """)
        # Insert 24h forecast
        cursor.execute("DELETE FROM weather_forecast_24h;")  # refresh with latest 24h
        for row in transformed_data['forecast']:
            cursor.execute("""
            INSERT INTO weather_forecast_24h (latitude, longitude, timestamp, temperature, humidity)
            VALUES (%s, %s, %s, %s, %s)
            """, (
                row['latitude'],
                row['longitude'],
                row['timestamp'],
                row['temperature'],
                row['humidity']
            ))
        conn.commit()
        cursor.close()

    # Validation step
    validate_load = BashOperator(
        task_id="validate_load",
        bash_command="echo '✅ Weather data successfully loaded at {{ ds }}'"
    )

    ## DAG Workflow - ETL Pipeline
    weather_data = extract_weather_data()
    transformed_data = transform_weather_data(weather_data)
    load_task = load_weather_data(transformed_data)
    load_task >> validate_load
