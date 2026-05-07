from kafka import KafkaConsumer
import json
from datetime import datetime
from collections import defaultdict

consumer = KafkaConsumer(
    'transactions',
    bootstrap_servers='broker:9092',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

print("Nasłuchuję na anomalie prędkości (> 3 transakcje / 60s)...")

user_history = defaultdict(list)

for message in consumer:
    tx = message.value
    user_id = tx['user_id']
    
    current_tx_time = datetime.fromisoformat(tx['timestamp'])
    user_history[user_id].append(current_tx_time)
    user_history[user_id] = [
        t for t in user_history[user_id] 
        if (current_tx_time - t).total_seconds() <= 60
    ]

    if len(user_history[user_id]) > 3:
        tx_count = len(user_history[user_id])
        print(f" ALERT! Użytkownik {user_id} wykonał {tx_count} transakcje w 60s!")
        print("-" * 50)
