from google.cloud import pubsub_v1
import glob
import json
import os

# Locate service account key automatically
files = glob.glob("*.json")
if not files:
    raise FileNotFoundError("Service account JSON key not found.")
os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = files[0]

# Project and Pub/Sub settings
project_id = "infinite-mantra-485215-b8"

# 🔹 UPDATED: subscribe to processed topic
subscription_id = "csv-labels-processed-sub"

# Create subscriber client
subscriber = pubsub_v1.SubscriberClient()
subscription_path = subscriber.subscription_path(project_id, subscription_id)

print(f"Listening for messages on {subscription_path}...\n")

# Callback function
def callback(message: pubsub_v1.subscriber.message.Message) -> None:
    try:
        # Deserialize message (JSON → dict)
        record = json.loads(message.data.decode("utf-8"))

        print("Consumed record:")
        for key, value in record.items():
            print(f"  {key}: {value}")
        print("-" * 40)

        message.ack()
    except Exception as e:
        print("Failed to process message:", e)
        message.nack()

# Start listening
with subscriber:
    streaming_pull_future = subscriber.subscribe(
        subscription_path, callback=callback
    )
    try:
        streaming_pull_future.result()
    except KeyboardInterrupt:
        streaming_pull_future.cancel()
