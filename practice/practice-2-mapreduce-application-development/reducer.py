#!/usr/bin/env python3
import sys

# Hadoop передаёт записи с одинаковым ключом подряд.
current_key = None
total = 0

for line in sys.stdin:
    key, value = line.rstrip("\n").split("\t")
    if key != current_key:
        if current_key is not None:
            print(f"{total}\t{current_key}")
        current_key = key
        total = 0
    total += int(value)

if current_key is not None:
    print(f"{total}\t{current_key}")
