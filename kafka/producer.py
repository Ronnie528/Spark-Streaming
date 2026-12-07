# Write your kafka producer code here
import csv
import sys
import time
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from kafka import KafkaProducer
from utils.schema import csv_row_to_json

def create_producer():
    producer = KafkaProducer(
        bootstrap_servers=['localhost:9092'],
        value_serializer=lambda value: value.encode('utf-8'),
    )
    return producer

def stream_csv_to_kafka(csv_file_path, topic_name, delay=0.5):
    producer = create_producer()
    
    try:
        with open(csv_file_path, 'r', encoding='utf-8') as file:
            for row in csv.DictReader(file):
                json_value = csv_row_to_json(row)
                print(f"Sending row: {json_value}")
                producer.send(topic_name, value=json_value)
                time.sleep(delay)
        
        print(" Streaming completed")
        
    except FileNotFoundError:
        print(f"Error: File not found - {csv_file_path}")
    except Exception as e:
        print(f"Error: {e}")
    finally:
        producer.flush()
        producer.close()

if __name__ == "__main__":
    CSV_FILE = PROJECT_ROOT / "data" / "transactions.csv"
    TOPIC_NAME = "transactions"
    DELAY_SECONDS = 0.5 
    
    stream_csv_to_kafka(CSV_FILE, TOPIC_NAME, DELAY_SECONDS)