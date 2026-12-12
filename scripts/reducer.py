
#!/usr/bin/env python
import sys

# Track the current pickup zone and its accumulated trip count.
current_zone = None
current_count = 0

# Read sorted mapper output from standard input, one record at a time.
for line in sys.stdin:
    # Remove leading and trailing whitespace from the input record.
    line = line.strip()

    # Ignore empty input lines.
    if not line:
        continue

    try:
        # Split each record into its zone identifier and partial count.
        # Convert the count to an integer for numerical aggregation.
        zone_id, count = line.split("\t", 1)
        count = int(count)
    except ValueError:
        # Skip records that do not follow the expected input format.
        continue

    # Add the count when the record belongs to the current zone.
    if current_zone == zone_id:
        current_count += count
    else:
        # Output the completed total before moving to the next zone.
        if current_zone is not None:
            print "%s\t%d" % (current_zone, current_count)

        # Initialize the accumulator for the new pickup zone.
        current_zone = zone_id
        current_count = count

# Output the final zone total after all input records have been processed.
if current_zone is not None:
    print "%s\t%d" % (current_zone, current_count)
