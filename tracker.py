import json

from confluent_kafka import Consumer

consumer_config = {
    "bootstrap.servers": "localhost:9092",
    "group.id": "order-tracker",
    "auto.offset.reset": "earliest"
}

consumer = Consumer(consumer_config)

consumer.subscribe(["orders"])

print("Consumer is running and subscribed to orders topic")

#Write the logic to keep checking actively if any new event has appeared
try:
    while True:

        msg = consumer.poll(1.0)  # Consumer waits for 1s for fetching any message
        if msg is None:  #If no new event

            continue

        if msg.error(): #If new event but any error while reading that out

            print("Error: ", msg.error())
            continue

        value = msg.value().decode("utf-8") #Store the new event and decode it back to String from bytes
        order = json.loads(value) #Convert it back to json/Python dict
        print(f"Received order: {order['quantity']} x {order['item']} from {order['user']}")  #Access using slicing in Python dict

except KeyboardInterrupt:

    print(f"Stopping consumer")

finally:

    consumer.close()