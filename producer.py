# We need a python library fro kafka connection
# For python to communicate with kafka, we need this. It has
# the functions and interface to make that request - confluent-kafka
import json
import uuid

from confluent_kafka import Producer

producer_config = {
    'bootstrap.servers': 'localhost:9092'
}

producer = Producer(producer_config)

# bootstrap.servers - Provides the initial hosts that act as the starting point for a kafka client
# to discover the full set of alive servers/brokers in the cluster
# We create a new Kafka producer config and we're telling it where kafka is available

def delivery_report(err, msg):
    if err:
        print(f"❌ Delivery failed: {err}")
    else:
        print(f"✅ Delivered {msg.value().decode('utf-8')}")
        print(dir(msg))
        print(f"✅ Delivered to {msg.topic()} : partition {msg.partition()} : at offset {msg.offset()}")

order = {
    "order_id": str(uuid.uuid4()),
    "user": "pablo",
    "item": "Mango Masai Burger",
    "quantity": 1
}

# THis is a dictionary object. We need to convert it into kafka compatible format i.e bytes

value = json.dumps(order).encode("utf-8") # Convert it into a string and encode it into byte format

producer.produce(
    topic="orders",
    value=value,
    callback=delivery_report # Add an explicit message to show error or success when this runs
) # Sends this to kafka. If the topic doesn't exist, it will create it and send it

producer.flush() # Instead of sending each message one by one, it collects a group of them and sends them in batches

# If the prog crashes, all the buffered events that haven't been sent yet get sent before exiting the program



# Debug commands
# docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092
# kafka-topics - We can use the kafka-topics subcommand to create, delete a topic or retrieve a list of
# topics associated with a kafka cluster.
# --list will give us all kafka topics  we have. In our case it will be orders

# --describe - Lists the configuration properties and values for the topic
#  docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --describe --topic orders

# We can check for all commands here: https://docs.confluent.io/kafka/operations-tools/kafka-tools.html

# Will give the event in the orders topic:  docker exec -it kafka kafka-console-consumer --bootstrap-server localhost:
# 9092 --topic orders --from-beginning