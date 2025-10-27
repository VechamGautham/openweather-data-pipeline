# Core Airflow & Python imports used by the DAG and tasks
from airflow import DAG
from datetime import datetime, timedelta
from airflow.providers.http.sensors.http import HttpSensor

import json
from airflow.providers.http.operators.http import SimpleHttpOperator
import pandas as pd
from airflow.operators.python import PythonOperator


# Helper: convert Kelvin (OpenWeather default) to Fahrenheit
def kelvin_to_fahrenheit(temp_in_kelvin):
    temp_in_fahrenheit = round((temp_in_kelvin - 273.15)*(9/5)+32,2)
    return temp_in_fahrenheit


# Python task: transform API JSON into a one-row DataFrame and write to S3
def transform_load_data(task_instance):
     # Pull the parsed JSON pushed to XCom by the SimpleHttpOperator
    data = task_instance.xcom_pull(task_ids='extract_weather_data')

    # Extract relevant fields from the response
    city = data['name']
    weather_description = data['weather'][0]['description']
    temp_farenheit = kelvin_to_fahrenheit(data['main']['temp'])
    feels_like_farenheit = kelvin_to_fahrenheit(data['main']['feels_like'])
    min_temp_farenheit = kelvin_to_fahrenheit(data['main']['temp_min'])
    max_temp_farenheit = kelvin_to_fahrenheit(data['main']['temp_max'])
    pressure = data['main']['pressure']
    wind_speed = data['wind']['speed']

    # Convert UNIX timestamps to "local" wall-clock by adding the timezone offset (in seconds)
    time_of_record = datetime.utcfromtimestamp(data['dt'] + data['timezone'])
    sunrise_time = datetime.utcfromtimestamp(data['sys']['sunrise'] + data['timezone'])
    sunset_time = datetime.utcfromtimestamp(data['sys']['sunset'] + data['timezone'])

    # Build a single-row record for pandas
    transformed_data = {
        'City': city,
        'Weather_Description': weather_description,
        'temp_farenheit': temp_farenheit,
        "feels_like_fahrenheit": feels_like_farenheit,
        "min_temp_farenheit": min_temp_farenheit,
        "max_temp_farenheit": max_temp_farenheit,
        "pressure": pressure,
        "wind_speed": wind_speed,
        "time_of_record": time_of_record,
        "sunrise_time": sunrise_time,
        "sunset_time": sunset_time
    }

    transformed_data_list = [transformed_data]
    # Create a DataFrame with one row from the dict above
    df_data = pd.DataFrame(transformed_data_list)

    # If you want to pass explicit AWS creds to pandas+s3fs, define this dict and uncomment below
    # aws_credentials = {"key": "xxxxxxxxx", "secret": "xxxxxxxxxx", "token": "xxxxxxxxxxxxxx"}

    # Local CSV write (disabled); useful for debugging without S3
    # df_data.to_csv("current_weather_data_portland.csv",index=False) 

    # Create a unique filename suffix using current timestamp
    now = datetime.now()
    dt_string = now.strftime("%d%m%Y%H%M%S")
    dt_string = 'current_weather_data_portland_' + dt_string

    # Write to S3 (requires s3fs installed)
    df_data.to_csv(f"s3://openweatherapidata/{dt_string}.csv",index=False,storage_options=aws_credentials)





# DAG-level default arguments: retries, email alerts, start date, etc.
default_args = {
    'owner' : 'airflow' ,
    'depends_on_past': False ,
    'start_date': datetime(2025,5,10),    # anchor date for the schedule (no backfill with catchup=False)
    'email': ['vechamgautham2003@gmail.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 2,                         # try the task up to 2 extra times on failure
    'retry_delay': timedelta(minutes=2)   # wait 2 minutes between retries
}

# Define the DAG: runs daily, no catchup/backfill
with DAG(
    'weather_dag',
    default_args=default_args,
    schedule_interval = '@daily',
    catchup=False
    ) as dag :

    # Sensor task: ping the OpenWeather endpoint until it returns a success response (2xx)
    # http_conn_id must be configured in Airflow Connections (base URL, optionally key in extras)
    is_weather_api_ready = HttpSensor(
        task_id = 'is_weather_api_ready',
        http_conn_id = 'weathermap_api',
        endpoint='/data/2.5/weather?q=Portland&appid=API_ID' # replace API_ID via Connection/Variable
    )

    # Operator task: perform the GET request and parse JSON into a Python dict (returned to XCom)
    extract_weather_data = SimpleHttpOperator(
        task_id = 'extract_weather_data',
        http_conn_id = 'weathermap_api',
        endpoint = '/data/2.5/weather?q=Portland&appid=API_ID',
        method = 'GET',
        response_filter = lambda r: json.loads(r.text),  # convert response text -> dict
        log_response= True 
    
    )
    # Python task: read XCom from previous step, transform, and write a CSV to S3
    transform_load_weather_data = PythonOperator(
        task_id = 'transform_load_weather_data',
        python_callable = transform_load_data
    )


# Declare task dependencies (execution order): sensor -> extract -> transform/load
is_weather_api_ready >> extract_weather_data >> transform_load_weather_data


