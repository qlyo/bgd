import csv
import time
from pathlib import Path
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"


def locate_input_file() -> Path:
    candidates = [
        DATA_DIR / "all_reviews" / "all_reviews.csv",
        DATA_DIR / "all_reviews.csv",
    ]
    for path in candidates:
        if path.exists():
            return path

    raise FileNotFoundError(
        "Input file all_reviews.csv not found. Run kaggle_download.py first."
    )


def split_all_reviews(cutoff_timestamp: int = 1672531200) -> None:
    load_dotenv()

    input_file = locate_input_file()
    history_file = DATA_DIR / "history_load.csv"
    incremental_file = DATA_DIR / "incremental_load.csv"

    print("Starting file split...")
    start_time = time.time()

    DATA_DIR.mkdir(parents=True, exist_ok=True)
    csv.field_size_limit(2147483647)

    with open(input_file, "r", encoding="utf-8") as f_in, \
         open(history_file, "w", encoding="utf-8", newline="") as f_hist, \
         open(incremental_file, "w", encoding="utf-8", newline="") as f_inc:

        reader = csv.reader(f_in)
        writer_hist = csv.writer(f_hist)
        writer_inc = csv.writer(f_inc)

        try:
            header = next(reader)
        except StopIteration as exc:
            raise ValueError("Input CSV is empty.") from exc

        writer_hist.writerow(header)
        writer_inc.writerow(header)

        try:
            ts_index = header.index("timestamp_created")
        except ValueError as exc:
            raise ValueError(
                f"Column 'timestamp_created' not found. Available columns: {header}"
            ) from exc

        rows_processed = 0
        hist_count = 0
        inc_count = 0
        bad_rows = 0

        for row in reader:
            rows_processed += 1

            if rows_processed % 1_000_000 == 0:
                elapsed = round(time.time() - start_time, 2)
                print(f"Processed {rows_processed} rows in {elapsed}s")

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
    print(f"Splitting finished in {total_time} minutes")
    print(f"Rows processed: {rows_processed}")
    print(f"History rows: {hist_count}")
    print(f"Incremental rows: {inc_count}")
    print(f"Bad rows skipped: {bad_rows}")


if __name__ == "__main__":
    split_all_reviews()