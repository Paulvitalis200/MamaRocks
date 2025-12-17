# Connect to kafka broker in order to subscribe to the topics
import json
from pydoc_data.topics import topics

from confluent_kafka import Producer, Consumer

consumer_config = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'order-tracker',
    'auto.offset.reset': 'earliest'
}

consumer = Consumer(consumer_config)

consumer.subscribe(["orders"]) # An array because one consumer can subscribe to multiple topics

print("🟢 Consumer is running and subscribed to orders topic")

try:
    # Logic to tell consumer to check continuously whether there is a new event in the topic that it is subscribed to
    while True:
        message = consumer.poll(timeout=1.0) # .poll - Asks the broker for any new messages on the subscribed topics and returns them to the consumer for processing
        if message is None:
            continue

        if message.error():
            print("❌ Error: ", message.error())
            continue

        # Success case
        value = message.value().decode('utf-8')
        order = json.loads(value)
        print(f"📦 Received order: {order['quantity']} * {order['item']} from {order['user']}")
except KeyboardInterrupt:
    print("\n🔴Stopping consumer")

finally:
    consumer.close()

    # Crucial for properly releasing resources associated with a consumer instance

    # Ensures that network connections and file handles are closed, offsets are committed and the consumer's partition assignments are revoked


# group.id - A unique string that identifies the consumer group this
# consumer belongs to. Replicas.

# auto.offset.reset - Tells a kafka consumer what to do if it can't find where it last left off reading messages
# earliest - If we don't know, start from the earliest.

# Kafka is designed so that consumers ask or poll the broker if there are any new messages instead of kafka
# pushing the messages to them on its
# print(own)
# This polling allows consumers to control how and when they read messages. Benefits:
# - Load balancing
# - Pausing
# - Catching up
# - Simple
# - Reliable
# - Scalable
# - Controllable

# What Subscribe means
# - Registers interest in one or more topics
# - Puts the consumer into a consumer group (if group.id is set)
#
# Kafka then:
# 1. Finds all partitions of those topics
# 2. Assigns partitions to this consumer (and rebalances across other consumers in the group)

