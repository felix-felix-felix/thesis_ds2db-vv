import os
import time
import json
from confluent_kafka import Producer

# Kafka producer config
conf = {
    'bootstrap.servers': 'kafka:9092'
}
producer = Producer(conf)

# Kafka topic
topic = "book_lines"

# Directory where files are mounted
data_dir = "/data/kafka_data"

# Stream all txt files line-by-line
for filename in os.listdir(data_dir):
    if filename.endswith(".txt"):
        filepath = os.path.join(data_dir, filename)
        with open(filepath, 'r', encoding='utf-8') as file:
            for line_num, line in enumerate(file, 1):
                line = line.strip()
                if not line:
                    continue  # skip empty lines
                
                # Create message payload with metadata
                payload = json.dumps({
                    "filename": filename,
                    "line_num": line_num,
                    "text": line
                })
                
                producer.produce(topic, value=payload)
                producer.flush()
                print(f"Streamed line {line_num} of {filename}: {line[:50]}...")
                
                time.sleep(0.1)  # adjust for desired streaming speed

print("Finished streaming all lines from all files.")

