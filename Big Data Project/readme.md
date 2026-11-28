# Real-Time Movie Ratings Analytics

## Project Overview
This project processes MovieLens ratings data using Python and publishes movie rating events to Apache Kafka for real-time data processing.

## My Contribution
- Data preparation using Python.
- Reading and processing CSV files.
- Joining ratings with movie information using `movieId`.
- Converting records into JSON events.
- Publishing events to Kafka using Kafka Producer.
- Testing message delivery using Kafka Consumer.

## Dataset
The project uses the MovieLens Latest Small dataset.

Files used:
- `movies.csv`
- `ratings.csv`

## Technologies
- Python
- Apache Kafka
- Kafka Producer & Consumer
- JSON
- CSV

## Event Structure
Each rating is sent as a JSON event:

```json
{
  "userId": 1,
  "movieId": 1,
  "title": "Toy Story (1995)",
  "genres": "Adventure|Animation|Children|Comedy|Fantasy",
  "rating": 4.0,
  "timestamp": 964982703
}
```

## Kafka Configuration
- Topic: `movie-ratings-final`
- Bootstrap Server: `localhost:9092`
- Partitions: 1
- Total Events: 100,836

## Installation

Install the required Python library:

```bash
pip install -r requirements.txt
```

## Running the Project

### 1. Start Kafka

Start the Kafka server.

### 2. Create the Topic

```bash
kafka-topics.bat --create --topic movie-ratings-final --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

### 3. Run the Producer

```bash
python main.py
```

The producer reads the ratings dataset, joins ratings with movie details, prepares JSON events, and sends them to Kafka.

### 4. Verify Messages

```bash
kafka-console-consumer.bat --topic movie-ratings-final --from-beginning --bootstrap-server localhost:9092
```

## Expected Output

```text
Finished! Total ratings sent: 100836
```

The Kafka topic contains 100,836 rating events successfully published by the producer.
