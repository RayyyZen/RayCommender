[working-directory: '.']
run input="data/otto-local.jsonl":
    @sbt assembly
    @bash -o pipefail -c 'spark-submit --master spark://spark-master:7077 --class project.Recommend ./project.jar "$1" 2>&1 | { grep -v " INFO " || true; }' -- {{quote(input)}}

srun input="data/input.jsonl": sstop
    @sbt assembly
    python3 -u python/prepare.py {{quote(input)}}
    python3 -u python/producer.py > producer.log 2>&1 &
    python3 -u python/consumer.py > consumer.log 2>&1 &
    bash -o pipefail -c 'spark-submit --master spark://spark-master:7077 --class project.Streaming project.jar "$1" 2>&1 | { grep -v " INFO " || true; }' -- data/history/history.jsonl > spark.log 2>&1 &

sstop:
    -pkill -f "[p]roducer.py"
    -pkill -f "[c]onsumer.py"
    -pkill -f "[o]rg.apache.spark.deploy.SparkSubmit"

doc :
    @sbt doc