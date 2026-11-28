
from kafka import KafkaProducer
import json

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda data: json.dumps(data).encode("utf-8")
)

movie_rating = {
    "userId": 1,
    "movieId": 1,
    "rating": 9.0
}

producer.send("movie-ratings", movie_rating)

producer.flush()

print("Message sent successfully!")

producer.close()
