from airflow import DAG
from datetime import datetime, timedelta
from airflow.providers.http.sensors.http import HttpSensor

import json
from airflow.providers.http.operators.http import SimpleHttpOperator
import pandas as pd
from airflow.operators.python import PythonOperator

def kelvin_to_fahrenheit(temp_in_kelvin):
    temp_in_fahrenheit = round((temp_in_kelvin - 273.15)*(9/5)+32,2)
    return temp_in_fahrenheit


def transform_load_data(task_instance):

    data = task_instance.xcom_pull(task_ids='extract_weather_data')
    city = data['name']
    weather_description = data['weather'][0]['description']
    temp_farenheit = kelvin_to_fahrenheit(data['main']['temp'])
    feels_like_fahrenheit = kelvin_to_fahrenheit(data['main']['feels_like'])
    min_temp_farenheit = kelvin_to_fahrenheit(data['main']['temp_min'])
    max_temp_farenheit = kelvin_to_fahrenheit(data['main']['temp_max'])
    pressure = data['main']['humidity']
    wind_speed = data['wind']['speed']
    time_of_record = datetime.utcfromtimestamp(data['dt'] + data['timezone'])
    sunrise_time = datetime.utcfromtimestamp(data['sys']['sunrise'] + data['timezone'])
    sunset_time = datetime.utcfromtimestamp(data['sys']['sunset'] + data['timezone'])

    transformed_data = {
        'City': city,
        'Weather_Description': weather_description,
        'temp_farenheit': temp_farenheit,
        "feels_like_fahrenheit": feels_like_fahrenheit,
        "min_temp_farenheit": min_temp_farenheit,
        "max_temp_farenheit": max_temp_farenheit,
        "pressure": pressure,
        "wind_speed": wind_speed,
        "time_of_record": time_of_record,
        "sunrise_time": sunrise_time,
        "sunset_time": sunrise_time
    }

    transformed_data_list = [transformed_data]

    df_data = pd.DataFrame(transformed_data_list)
    
    # aws_credentials = {"key": "xxxxxxxxx", "secret": "xxxxxxxxxx", "token": "xxxxxxxxxxxxxx"}

    # df_data.to_csv("current_weather_data_portland.csv",index=False) 

    now = datetime.now()
    dt_string = now.strftime("%d%m%Y%H%M%S")
    dt_string = 'current_weather_data_portland_' + dt_string
    df_data.to_csv(f"s3://openweatherapidata/{dt_string}.csv",index=False,storage_options=aws_credentials)







default_args = {
    'owner' : 'airflow' ,
    'depends_on_past': False ,
    'start_date': datetime(2025,5,10),
    'email': ['vechamgautham2003@gmail.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=2)
}

with DAG(
    'weather_dag',
    default_args=default_args,
    schedule_interval = '@daily',
    catchup=False
    ) as dag :

    is_weather_api_ready = HttpSensor(
        task_id = 'is_weather_api_ready',
        http_conn_id = 'weathermap_api',
        endpoint='/data/2.5/weather?q=Portland&appid=API_ID'
    )

    extract_weather_data = SimpleHttpOperator(
        task_id = 'extract_weather_data',
        http_conn_id = 'weathermap_api',
        endpoint = '/data/2.5/weather?q=Portland&appid=API_ID',
        method = 'GET',
        response_filter = lambda r: json.loads(r.text),
        log_response= True 
    
    )

    transform_load_weather_data = PythonOperator(
        task_id = 'transform_load_weather_data',
        python_callable = transform_load_data
    )


is_weather_api_ready >> extract_weather_data >> transform_load_weather_data


