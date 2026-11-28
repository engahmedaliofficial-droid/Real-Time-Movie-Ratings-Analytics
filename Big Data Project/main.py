import csv
import json
from kafka import KafkaProducer



producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda data: json.dumps(data).encode("utf-8")
)




def load_movies():

    movies = []

    with open("dataset/movies.csv", "r", encoding="utf-8") as file:

        reader = csv.DictReader(file)

        for row in reader:

            movie = {
                "movieId": int(row["movieId"]),
                "title": row["title"],
                "genres": row["genres"]
            }

            movies.append(movie)

    return movies


# 2. Prepare Rating
def Preparing_Data(row):

    rating_data = {
        "userId": int(row["userId"]),
        "movieId": int(row["movieId"]),
        "rating": float(row["rating"]),
        "timestamp": int(row["timestamp"])
    }

    return rating_data


def prepare_event(rating, movie):

    event = {
        "userId": rating["userId"],
        "movieId": rating["movieId"],
        "title": movie["title"],
        "genres": movie["genres"],
        "rating": rating["rating"],
        "timestamp": rating["timestamp"]
    }

    return event


all_movies = load_movies()

movies_by_id = {}

for movie in all_movies:
    movies_by_id[movie["movieId"]] = movie

count=0
with open("dataset/ratings.csv", "r", encoding="utf-8") as file:

    ratings = csv.DictReader(file)

    for row in ratings:

        rating_data = Preparing_Data(row)

        movie = movies_by_id[rating_data["movieId"]]

        event = prepare_event(rating_data, movie)

        count+=1
        producer.send("movie-ratings-final",event)
        
        


producer.flush()
print(f"Finished! Total ratings sent: {count}")
producer.close()