[working-directory: '.']
verify input="data/otto-local.jsonl":
    @sbt assembly
    @bash -o pipefail -c 'spark-submit --master spark://spark-master:7077 --class project.Recommend ./project.jar "$1" | python3 scripts/check_output.py' -- {{quote(input)}}

run input="data/otto-local.jsonl":
    @sbt assembly
    @bash -o pipefail -c 'spark-submit --master spark://spark-master:7077 --class project.Recommend ./project.jar "$1" 2>&1 | { grep -v " INFO " || true; }' -- {{quote(input)}}

srun history="data/history" input="data/input" output="data/output":
    @sbt assembly
    @bash -o pipefail -c 'spark-submit --master spark://spark-master:7077 --class project.Streaming project.jar "$1" "$2" "$3" 2>&1 | { grep -v " INFO " || true; }' -- {{quote(history)}} {{quote(input)}} {{quote(output)}}

doc :
    @sbt doc