from kafka import KafkaProducer
import json , time , random
producer = KafkaProducer(bootstrap_servers='localhost:9092'
                        ,value_serializer = lambda x: json.dumps(x).encode('utf-8'))


while True :
    data = {'value':random.randint(1000,9999),
            "amount":round(random.uniform(105.5,500.0), 2),
            "currency": random.choice(['USD', 'EUR', 'GBP']),
            "timestamp":int(time.time())
        } 
    producer.send("transaction", value=data)
    print(f"Sent: {data}")
    time.sleep(1)
    producer.flush()