import json
import uuid

from confluent_kafka import Producer

producer_config = {
    "bootstrap.servers": "localhost:9092"
}

producer = Producer(producer_config)

#Write a callback function to check if msg was delivered - report error if not
def delivery_report(err, msg):

    if err:
        print(f"Delivery failed: {err}")
    else:
        print(f"Delivered: {msg.value().decode('utf-8')}")  #msg is bytes object so decode back to string - which'd be our order
        print(f"Delivered to {msg.topic()} : partition {msg.partition()} offset: {msg.offset()}")  #partition is 0 since not defined, offset means the # of the message we're sending, sending twice would be 1, thrice 3, and so on
        print(dir(msg))  #dir prints all attributes and methods of the object - you see offset, topic, partition, etc.

order = {
    "order_id": str(uuid.uuid4()),
    "user": "Ena",
    "item": "Onigiri",
    "quantity": 3
}

value = json.dumps(order).encode("utf-8")  #json.dumps converts json object to string, and then encode to bytes to make it Kafka compatible

producer.produce(
    topic="orders",
    value=value,
    callback=delivery_report)  # If the topic doesn't exist, it will create that topic and push the event. Next time, it will just append a new event into that existing topic

#What does flush do? Producer buffers messages -> messages don't get sent one by one, they are sent as a batch of 10 or so. Suppose this crashes, then if you flush, it forces the remaining msgs in buffer to be sent to Kafka. If not flushed, they would get lost!
producer.flush()
