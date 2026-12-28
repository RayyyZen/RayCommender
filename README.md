<h1 align="center">📦 RayCommender 📦</h1>
 
![RayCommender](RayCommender.png)
 
## Introduction
 
**RayCommender** is a project that implements a full big data processing pipeline. Its main goal is to study a real-world big data use case: recommender systems, which are used worldwide in many applications to provide users with real-time recommendations. The project is based on the OTTO dataset, which contains anonymized behavior logs from the OTTO webshop and app (a large German online retailer).
 
The project is split into 2 parts:
 
- Batch processing: done on a static input file containing sessions with their events. It performs data loading and cleaning, data analytics exploring the structure of the file, a co-occurrence and similarity part to explore the relations between products, and finally uses the previous explorations and computations to build the recommendations for the sessions.
 
- Stream processing: done on a stream of sessions. It keeps the recommendations model up to date and computes business analytics (summaries and alerts) on a stream of events, using the structures built in the batch part, then outputs the results in a convenient format.
 
The batch part is written in Scala with the Apache Spark API, uses sbt as build tool and Docker to containerize the development environment. The streaming part also uses Scala and Spark (Structured Streaming). In addition, it listens to Kafka topics to get the streaming sessions, which are sent by a Python script (producer). The Spark results are written in other Kafka topics, which are consumed by another Python script (consumer) and written in a PostgreSQL database, used as a data source by Grafana to plot the results in well-structured graphs.
 
## Dataset
 
The sessions are provided in the .jsonl format of the OTTO Recommender Systems Dataset. One small file is provided in the data/ folder, input.jsonl (80 KB). Each line is a JSON object representing a shopping session, which contains a session ID (session, Long) and an array of events. Each event contains the ID of the product (aid, Long), the timestamp of the event in milliseconds since the Unix epoch (ts, Long) and the type of interaction (type: clicks, carts or orders).
 
data/input.jsonl is a small synthetic dataset in the OTTO format (240 sessions), designed for the streaming demo: the sessions are ordered in time and contain bursts of sessions on a same product, which trigger alerts with the default settings.
 
## Prerequisites
 
- Git
- Docker and Docker Compose
 
## Installation
 
1. **Install Docker if not yet installed (Ubuntu):**
```sh
# Prerequisites
sudo apt update
sudo apt install -y ca-certificates curl
 
# Docker's GPG key
sudo install -m 0755 -d /etc/apt/keyrings
sudo curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
sudo chmod a+r /etc/apt/keyrings/docker.asc
 
# Repository
echo \
  "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] \
  https://download.docker.com/linux/ubuntu $(. /etc/os-release && echo "$VERSION_CODENAME") stable" | \
  sudo tee /etc/apt/sources.list.d/docker.list > /dev/null
 
# Install
sudo apt update
sudo apt install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
```
 
For Debian, replace `ubuntu` with `debian` in the two URLs above. For Windows and macOS, install [Docker Desktop](https://www.docker.com/products/docker-desktop/).
 
2. **Clone the repository:**
```sh
git clone https://github.com/RayyyZen/RayCommender.git
```
 
3. **Move into the project folder:**
```sh
cd RayCommender
```
 
4. **Build and start the Docker containers:**
```sh
docker compose up -d --build
```
 
5. **Enter the dev container:**
```sh
docker compose exec dev bash
```
 
Keep in mind that:
- the first launch takes some time, because the Docker images and the sbt dependencies are downloaded. The next ones are much faster;
- the ports 3000, 4040, 7077, 8080, 8082, 9092 and 25432 must be free on your machine, otherwise `docker compose up` fails with "port is already allocated". If one of them is already used, you can change it in the docker-compose.yml file: in a `ports` entry like `"25432:5432"`, the first number is the port on your machine and can be replaced by any free port (for example `"25433:5432"`), the second one is the port inside the container and must stay the same. Keep in mind to then use the new port in the URLs and connections below.
 
To stop and remove all the containers, run from your machine (outside the dev container):
```sh
docker compose down
```
 
## Commands
 
Keep in mind that a justfile is used to simplify the commands: each keyword is bound to the actual list of commands to execute.
 
Now that you are in the dev container, which contains all the tools needed for both parts, we will dive into the different parts and the values that the arguments can take.
 
Before separating the Batch and Stream processing, it is possible to see the Spark master UI, which contains information about the workers, their cores, their memory and the state of the applications (running then completed), at the following URL:
```sh
http://localhost:8080
```
It is also possible to see the driver's application interface, with more detailed information like the jobs, stages, duration of each task, memory and execution plans, at the following URL:
```sh
http://localhost:4040
```
Keep in mind that the driver interface is only open during the Spark computations. For the batch part, the interface disappears as soon as the job is done. For the stream part, you can see it as long as you do not stop the job, because Spark keeps listening to the Kafka topics indefinitely (it also adds a Structured Streaming tab).
 
### Batch
 
In the batch part, the command that launches the batch processing of the static sessions is:
```sh
just run <input-jsonl-path>
```
 
It is also possible to use the command without a specified file, and it will use the 'data/input.jsonl' file by default:
```sh
just run
```
 
After launching the command, the batch processing starts and all the results are displayed, with the duration of each process, the memory consumption and some outputs related to the data for the 3 main parts: Analytics, Occurrence and Recommendations.
 
The Spark logs of the batch process can be found in batch.log.
 
### Stream
 
In the stream part, the command that launches the stream processing of the sessions is:
```sh
just srun <input-jsonl-path>
```
 
It is also possible to use the command without a specified file, and it will use the 'data/input.jsonl' file by default:
```sh
just srun
```
 
It is also possible to specify some arguments before the command:
- stream_size: the proportion of the input file used for the streaming part (default 0.7)
- min_sessions: the minimal number of sessions sent by the producer at the same time (default 1)
- max_sessions: the maximal number of sessions sent by the producer at the same time (default 5)
- min_sleep: the minimal duration in seconds that the producer waits between 2 sendings (default 1)
- max_sleep: the maximal duration in seconds that the producer waits between 2 sendings (default 60)
 
Examples of executions with different parameters:
```sh
just stream_size=0.5 srun
just stream_size=0.2 min_sessions=5 max_sessions=10 min_sleep=1 max_sleep=5 srun data/input.jsonl
```
 
After executing the command, the pipeline works as follows:
 
First, the prepare.py script takes the input file and divides it into a history file and a stream file, using the stream_size proportion given as argument, then creates the Kafka topics. The sessions of the history file are used to seed the recommendations model (done by Spark). The sessions of the stream file are then used by another script, producer.py, which connects to the Kafka broker and sends the sessions to a topic named "sessions" in batches (controlled by min_sessions, max_sessions, min_sleep and max_sleep, with a random integer value between each min and max). The producer runs in background, and another script, consumer.py, reads the results that Spark writes in other Kafka topics ("predictions", "summaries" and "alerts"). Each time the consumer receives results, it inserts them one by one into a PostgreSQL database, which has one table per topic. The PostgreSQL tables are then used as a data source by Grafana to display the results graphically and make them easier to understand. After seeding its model with the history sessions and updating it with the stream sessions, Spark outputs 3 different results:
 
- predictions: the top recommendations (max 5) of each incoming stream session, with their scores
- summaries: the top products (max 5) most frequently recommended across the incoming sessions, summarized in windows of summary_window_minutes, starting every summary_slide_minutes
- alerts: each product appearing in at least alert_session_threshold distinct sessions within alert_window_minutes of event time, suppressing repeat alerts for alert_cooldown_minutes of processing time (the current real-world time)
 
The configuration variables can be changed from their default values:
```json
{
  "summary_window_minutes": 60,
  "summary_slide_minutes": 30,
  "alert_window_minutes": 30,
  "alert_session_threshold": 20,
  "alert_cooldown_minutes": 10
}
```
 
To do so, create a .json file containing the modified parameters and write its path in the BDP_STREAM_CONFIG environment variable in the dev container:
```sh
export BDP_STREAM_CONFIG=example_config.json
echo $BDP_STREAM_CONFIG
```
 
An example of config file:
```json
{
  "summary_window_minutes": 120,
  "alert_cooldown_minutes": 20
}
```
 
Then you can run the execution command as usual.
 
If you want to stop the streaming process, you can run:
```sh
just sstop
```
 
### Interfaces
 
As more technologies are used here, there are many things to display.
 
The main one is Grafana, at the following URL:
```sh
http://localhost:3000
```
The dashboards are already done and you do not have to sign in to see the results. However, to modify the dashboards, you need to sign in with the username admin and the password admin. Keep in mind that the dashboard changes are lost when the Grafana container is recreated, so if you want to keep them, export the dashboard in JSON and replace the grafana/dashboards/raycommender.json file with the export. The Grafana results are not instant, so you need to wait until the streaming part finishes to see all the results (with the input.jsonl file and the default parameters, the whole stream part takes around 30 minutes; use for example `just max_sleep=10 srun` to make it faster). There are 3 tabs, predictions, summaries and alerts, one for each topic, and each one has different plots.
 
As a Kafka broker is used, we can also see the topics and the messages written in them at the URL:
```sh
http://localhost:8082
```
There are 5 different topics:
- sessions: the incoming stream of sessions
- recLog: an intermediate topic created by the recommendations stream process and used by the summaries process in the Spark part
- predictions: the top recommendations (max 5) of each incoming stream session, with their scores
- summaries: the top products (max 5) most frequently recommended across the incoming sessions for each window
- alerts: the products that appeared in at least alert_session_threshold distinct sessions within alert_window_minutes
 
You can dive into each topic and see the format of the messages, the flow of incoming ones and their exact time of reception.
 
The PostgreSQL database is not a web page, but you can connect to it with a PostgreSQL client (DBeaver, the VS Code PostgreSQL extension...) using the host localhost, the port 25432, and raycommender as database, user and password. From your machine, you can also run:
```sh
docker exec -it postgres psql -U raycommender
```
 
It is also possible to check the logs of the background scripts (prepare.log, producer.log, consumer.log and spark.log), which contain some interesting displays such as the number of sessions sent by the producer and the summaries and alerts inserted by the consumer, with the following command (Ctrl+C to quit, it does not stop the programs):
```sh
just slogs
```
 
### Compilation and documentation
 
The project.jar file is already built and committed. Keep in mind that if you modify the Scala source files and want to execute them, you first need to run the following command:
```sh
just compile
```
which internally runs
```sh
sbt assembly
```
to compile the source code into a new runnable project.jar.
 
You can also run the following command to generate the documentation of the Scala code:
```sh
just doc
```
You will find the generated documentation in the target/scala-2.13/api/ folder, then you can open the index.html page.
 
## Information
 
There is a .devcontainer/devcontainer.json file that allows to open the project directly inside the dev container with an IDE (like VS Code with the Dev Containers extension), with all the build already done. You then only have to open a terminal and launch the execution commands.
 
## Structure
 
```
.
├── .devcontainer
│   ├── Dockerfile                # image of the dev container (Java, sbt, Spark, Kafka tools, Python, just)
│   └── devcontainer.json         # opens the project inside the dev container with an IDE
├── build.sbt
├── docker-compose.yml
├── justfile
├── project.jar                   # compiled project, rebuilt with just compile
├── postgres.env                  # Postgres credentials, shared by postgres, grafana and dev
├── data
│   └── input.jsonl               # synthetic demo dataset in the OTTO format
├── documentation
│   └── report.pdf
├── grafana
│   ├── dashboards
│   │   └── raycommender.json     # exported dashboard, loaded at startup
│   └── provisioning
│       ├── dashboards
│       │   └── dashboards.yml    # where Grafana looks for the dashboards
│       └── datasources
│           └── postgres.yml      # connection to Postgres
├── project
│   ├── Dependencies.scala
│   ├── build.properties
│   └── plugins.sbt
├── python
│   ├── prepare.py                # splits the data, writes the history, creates the topics
│   ├── producer.py               # sends the sessions to Kafka
│   ├── consumer.py               # reads the output topics and fills Postgres
│   └── src
│       ├── data_processing.py
│       ├── database.py
│       ├── kafka_consumer.py
│       └── kafka_producer.py
└── src/main/scala/project
    ├── Recommend.scala           # batch entry point
    ├── Streaming.scala           # streaming entry point
    ├── analytics
    ├── data
    ├── display
    ├── occurrence
    ├── recommendations
    ├── streaming
    │   ├── KafkaWriter.scala
    │   ├── OutputLock.scala
    │   ├── OutputWriter.scala
    │   ├── business              # summaries and alerts
    │   ├── config
    │   └── recommendations
    └── time
```
 
## License
 
This project is licensed under the BSD 2-Clause License. See the [LICENSE](LICENSE) file for details.