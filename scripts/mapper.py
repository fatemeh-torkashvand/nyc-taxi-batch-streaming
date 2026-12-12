#!/usr/bin/env python
import sys

for line in sys.stdin:
    zone_id = line.strip()

    if zone_id:
        try:
            zone_id = int(zone_id)
            print "%d\t1" % zone_id
        except ValueError:
            continue
