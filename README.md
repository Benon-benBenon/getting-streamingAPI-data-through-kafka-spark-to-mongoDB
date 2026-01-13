# Streaming data project

## This project is responsible of getting real time data from **openweatherAPI** and store them to **MongoDB** through kafka and spark.

![Click here to look how project folder were organized](https://github.com/Benon-benBenon/getting-streamingAPI-data-through-kafka-spark-to-mongoDB/blob/main/Screenshot%20from%202025-10-22%2010-32-24.png)



# Follow the following steps for making docker active.
## Run docker compode file

```bash
docker compose up -d
```
## Updating and running docker in order to access `kafka` installed to it.
```bash
docker compose down
docker system prune -f
docker compose up -d
```
## Run a script to see how data are getting streamed.
```bash
python streaming_data_producer.py
```
