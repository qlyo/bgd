import os
import sys
import time
from pathlib import Path

from dotenv import load_dotenv
from sqlalchemy import create_engine, text

from kaggle_download import download_data
from split_data import split_all_reviews

BASE_DIR = Path(__file__).resolve().parent.parent
INIT_SCRIPTS_DIR = BASE_DIR / "init_scripts"

load_dotenv()

engine = create_engine(
    f"postgresql+psycopg2://{os.getenv('DB_USER')}:{os.getenv('DB_PASSWORD')}"
    f"@{os.getenv('DB_HOST')}:{os.getenv('DB_PORT')}/{os.getenv('DB_NAME')}"
)


def wait_for_db(max_retries: int = 30, sleep_seconds: int = 2) -> None:
    print("Waiting for PostgreSQL...")
    for attempt in range(1, max_retries + 1):
        try:
            with engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            print("Database is ready.")
            return
        except Exception as exc:
            print(f"Attempt {attempt}/{max_retries} failed: {exc}")
            time.sleep(sleep_seconds)

    raise ConnectionError("Could not connect to PostgreSQL in time.")


def run_sql_script(step_name: str, script_path: Path) -> None:
    print(f"Running step: {step_name}")
    start_time = time.time()

    try:
        with open(script_path, "r", encoding="utf-8") as file:
            sql_content = file.read()
            statements = [stmt.strip() for stmt in sql_content.split(";") if stmt.strip()]

        with engine.connect() as conn:
            conn = conn.execution_options(isolation_level="AUTOCOMMIT")
            for statement in statements:
                conn.exec_driver_sql(statement)

        duration = round(time.time() - start_time, 2)
        print(f"{step_name} finished in {duration}s\n")

    except Exception as exc:
        print(f"Error in step {step_name}: {exc}")
        raise


if __name__ == "__main__":
    try:
        print("Starting pipeline...\n")

        wait_for_db()
        download_data(force=False)
        split_all_reviews()

        run_sql_script("Bronze", INIT_SCRIPTS_DIR / "01_bronze.sql")
        run_sql_script("Silver", INIT_SCRIPTS_DIR / "02_silver.sql")
        run_sql_script("Gold", INIT_SCRIPTS_DIR / "03_gold.sql")

        print("Pipeline finished successfully.")

    except Exception as exc:
        print(f"Pipeline failed: {exc}")
        sys.exit(1)