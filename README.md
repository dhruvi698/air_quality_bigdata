# Air Quality Monitoring with Big Data Streaming

We built this for our Big Data Analysis course (4CS101ME25). It takes old air-quality data, replays it like a live feed, and shows pollution levels and hotspots on a dashboard that updates by itself.

The data is historical, so this is a **streaming simulation**, not live sensors. The streaming part (Kafka + Spark) is real though.

## What it does

1. A Python script sends one air-quality record to Kafka about every 2 seconds.
2. Spark Structured Streaming picks up the records in small batches.
3. A Random Forest model predicts the pollution level: Low, Moderate, High or Critical.
4. Records are grouped by city and location to find hotspots.
5. Results are saved as Parquet files.
6. Our dashboard, **AirPulse** (Streamlit + Plotly), reads those files and refreshes every 5 seconds.

```
CSV -> Producer -> Kafka -> Spark -> Random Forest + Hotspots -> Parquet -> AirPulse
```

## Tools used

- Python
- Apache Kafka 4.3.1
- Apache Spark 4.0.4 (Structured Streaming)
- scikit-learn / Spark ML (Random Forest)
- Parquet
- Streamlit and Plotly

## Dataset

Air-quality readings from Indian cities (PM2.5, PM10, O3, NO2, SO2, CO).

- Raw records: 96,755
- After cleaning: 93,345
- 16 cities, 38 locations

Cleaning we did:
- Removed rows with no PM2.5 value
- Filled other missing values with the city's median (global median if the city had none)
- Fixed data types and made all dates `YYYY-MM-DD`
- Checked that nothing was missing, invalid or duplicated

## Model

We turned PM2.5 into four pollution levels:

| Level | PM2.5 |
|---|---|
| Low | below 60 |
| Moderate | 60 to 120 |
| High | 120 to 250 |
| Critical | above 250 |

These ranges are our own choice, not the official AQI.

The model uses PM10, O3, NO2, SO2, CO, month, city and location. We **left PM2.5 out** of the inputs on purpose, because the label is made from it and the model would just be copying the answer.

Random Forest settings: 150 trees, max depth 20, min samples per leaf 2, 80/20 stratified split, random_state 42.

**Results:** accuracy 75.60%, weighted F1 0.75, macro F1 0.70

| Class | Precision | Recall | F1 |
|---|---|---|---|
| Low | 0.82 | 0.58 | 0.68 |
| Moderate | 0.70 | 0.69 | 0.69 |
| High | 0.78 | 0.87 | 0.82 |
| Critical | 0.77 | 0.49 | 0.60 |

The model is best at High and weakest at Critical, where it often guesses a nearby level.

## Hotspots

For each city + location group in a batch, we work out the average PM2.5, max PM2.5 and number of readings. If the average is **250 or more**, it is marked a HOTSPOT, otherwise NORMAL. The 250 cut-off is our own rule too.

## How to run

You need Java 17 or newer, Python 3.9 or newer, Kafka 4.3.1 and Spark 4.0.4 installed.

Install the Python packages first:

```bash
pip install -r requirements.txt
```

Open a separate terminal for each step.

**1. Start Kafka** (from the Kafka folder; Kafka 4 runs without Zookeeper)

```bash
KAFKA_CLUSTER_ID="$(bin/kafka-storage.sh random-uuid)"
bin/kafka-storage.sh format --standalone -t $KAFKA_CLUSTER_ID -c config/server.properties
bin/kafka-server-start.sh config/server.properties
```

The format command is only needed the first time.

**2. Create the topic**

```bash
bin/kafka-topics.sh --create --topic air_quality --bootstrap-server localhost:9092
```

**3. Start the Spark streaming job**

```bash
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.4 YOUR_SPARK_SCRIPT.py
```

**4. Start the producer**

```bash
python producer/air_quality_producer.py
```

**5. Open the dashboard**

```bash
streamlit run YOUR_DASHBOARD_SCRIPT.py
```

Then open the link Streamlit prints (usually http://localhost:8501).

## Limitations

- Uses old data replayed as a stream, not live sensors
- Runs on one machine, not a cluster or the cloud
- No map view of locations
- Pollution levels and the hotspot cut-off are our own, not official AQI
- Low recall for the Critical class (0.49)

## Future work

- Connect to a live data source or API
- Run on a cluster or cloud
- Add a map for hotspots
- Try better models for the Critical class

## Team

- Rudra Dudhat (24bam021)
- Dhruvi Sangani (24bam022)

B.Tech CSE (AI & ML), Semester 5, 2026
