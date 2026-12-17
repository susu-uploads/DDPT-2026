#!/usr/bin/env python3
import ast
import csv
import sys

for row in csv.reader(sys.stdin):
    if not row or row[0] == "Transaction_ID":
        continue

    # Поле Product содержит список. Повторный товар в том же чеке тоже учитываем.
    for product in ast.literal_eval(row[3]):
        print(f"{product!r}\t1")
