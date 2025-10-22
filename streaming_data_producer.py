# weather_producer.py
import requests
import json
import time
from kafka import KafkaProducer
from dotenv import load_dotenv
import os

load_dotenv()

# Initialize Kafka Producer
producer = KafkaProducer(
    bootstrap_servers="localhost:29094",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

# Weather API (OpenWeatherMap free API key required)
API_KEY = os.getenv("API_KEY")

CITY = "Kigali"
URL = f"http://api.openweathermap.org/data/2.5/weather?q={CITY}&appid={API_KEY}&units=metric"

while True:
    try:
        response = requests.get(URL)
        data = response.json()
        
        weather_record = {
            "city": CITY,
            "temperature": data["main"]["temp"],
            "humidity": data["main"]["humidity"],
            "weather": data["weather"][0]["description"]
        }
        
        producer.send("weather-topic", value=weather_record) # Sending data into kafka topic called "weather-topic"
        print(f"Sent: {weather_record}")
    except Exception as e:
        print("Error:", e)
    
    time.sleep(10)  # fetch every 10s
