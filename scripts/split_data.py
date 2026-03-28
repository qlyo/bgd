import csv
import time

input_file = 'data/all_reviews.csv' # Main file
history_file = 'data/history_load.csv' # Bigger file
incremental_file = 'data/incremental_load.csv' # Smaller file

cutoff_timestamp = 1672531200 

print("Starting splitting")
start_time = time.time()

csv.field_size_limit(2147483647)

with open(input_file, 'r', encoding='utf-8') as f_in, \
     open(history_file, 'w', encoding='utf-8', newline='') as f_hist, \
     open(incremental_file, 'w', encoding='utf-8', newline='') as f_inc:
    
    reader = csv.reader(f_in)
    writer_hist = csv.writer(f_hist)
    writer_inc = csv.writer(f_inc)
    
    try:
        header = next(reader)
        writer_hist.writerow(header)
        writer_inc.writerow(header)
    except StopIteration:
        print("Error: File is empty. Exiting...")
        exit()
    
    try:
        ts_index = header.index('timestamp_created')
    except ValueError:
        print("No column 'timestamp_created'!")
        print(f"File columns: {header}")
        exit()
    
    rows_processed = 0
    hist_count = 0
    inc_count = 0
    bad_rows = 0

    for row in reader:
        rows_processed += 1
        
        if rows_processed % 1000000 == 0:
            elapsed = round(time.time() - start_time, 2)
            print(f"Processed {rows_processed}. Time: {elapsed} s)")

        try:
            timestamp = int(row[ts_index]) 
            
            if timestamp < cutoff_timestamp:
                writer_hist.writerow(row)
                hist_count += 1
            else:
                writer_inc.writerow(row)
                inc_count += 1
        except (ValueError, IndexError):
            bad_rows += 1
            continue

total_time = round((time.time() - start_time) / 60, 2)
print(f"Time: {total_time} minut")
print(f"Rows processed: {rows_processed}")
print(f"Bigger file rows: {hist_count}")
print(f"Smaller file rows: {inc_count}")
print(f"Dropped rows: {bad_rows}")