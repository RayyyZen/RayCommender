doc :
    @sbt doc

compile:
    @sbt assembly

run input="data/input.jsonl":
    spark-submit --master spark://spark-master:7077 --class project.Recommend project.jar {{quote(input)}} 2> batch.log

stream_size  := "0.7"
min_sessions := "1"
max_sessions := "5"
min_sleep    := "1"
max_sleep    := "60"

srun input="data/input.jsonl": sstop
    python3 -u python/prepare.py {{quote(input)}} --stream-size {{stream_size}} > prepare.log 2>&1
    python3 -u python/producer.py --min-sessions {{min_sessions}} --max-sessions {{max_sessions}} --min-sleep {{min_sleep}} --max-sleep {{max_sleep}} > producer.log 2>&1 &
    python3 -u python/consumer.py > consumer.log 2>&1 &
    spark-submit --master spark://spark-master:7077 --class project.Streaming project.jar data/history/history.jsonl > stream.log 2>&1 &

slogs:
    tail -f *.log

sstop:
    -pkill -f "[p]roducer.py"
    -pkill -f "[c]onsumer.py"
    -pkill -f "[o]rg.apache.spark.deploy.SparkSubmit"