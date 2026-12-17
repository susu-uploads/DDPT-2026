#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

if [[ $# != 1 || ( $1 != words && $1 != products ) ]]; then
    echo "Использование: ./run.sh words | ./run.sh products" >&2
    exit 2
fi

run="/practice-2/$1-$(date +%Y%m%d-%H%M%S)"
hdfs dfs -mkdir -p "$run"
if [[ $1 == words ]]; then
    mapper=word_mapper.py
    input="$run/words.txt"
    hdfs dfs -put words.txt "$input"
else
    mapper=product_mapper.py
    input=/data/Retail_Transactions_Dataset.csv
fi

echo "Input:  $input"
echo "Output: $run/result"
mapred streaming \
    -files "$mapper,reducer.py" \
    -input "$input" -output "$run/result" \
    -mapper "python3 $mapper" -reducer "python3 reducer.py"

if [[ $1 == words ]]; then
    hdfs dfs -cat "$run/result/part-*"
else
    hdfs dfs -cat "$run/result/part-*" | LC_ALL=C sort -k1,1nr | head -n 5
fi
