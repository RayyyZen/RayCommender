[working-directory: '.']
verify input="data/otto-local.jsonl":
    @sbt assembly
    @bash -o pipefail -c 'spark-submit --master "local[*]" ./project.jar "$1" | python3 scripts/check_output.py' -- {{quote(input)}}

run input="data/otto-local.jsonl":
    @sbt assembly
    @bash -o pipefail -c 'spark-submit --master "local[*]" ./project.jar "$1" 2>&1 | grep -v " INFO "' -- {{quote(input)}}

doc :
    @sbt doc

run2 input="data/otto-local.jsonl":
    @sbt assembly
    @bash -o pipefail -c 'spark-submit --class project.Main --master "local[*]" target/scala-2.13/myProject.jar "$1" 2>&1 | grep -v " INFO "' -- {{quote(input)}}