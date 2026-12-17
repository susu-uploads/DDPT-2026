#!/usr/bin/env python3
import re
import sys

for line in sys.stdin:
    for word in re.findall(r"[^\W_]+", line.casefold()):
        print(f"{word}\t1")
