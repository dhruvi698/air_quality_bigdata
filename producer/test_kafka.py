from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092"
)

message = "Hello from Python!"

producer.send(
    "air_quality",
    value=message.encode("utf-8")
)

producer.flush()

print("Message sent successfully!")

producer.close()