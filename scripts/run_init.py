import time
from sqlalchemy import create_engine, text

DB_URL = "postgresql+psycopg2://admin:admin123@localhost:5432/steam_review_db"

engine = create_engine(DB_URL)

def run_sql_script(step_name, script_path):
    print(f"Running: {step_name}...")
    start_time = time.time()
    
    try:
        with open(script_path, 'r', encoding='utf-8') as file:
            sql_query = text(file.read())
            
        with engine.connect() as conn:
            conn.execution_options(isolation_level="AUTOCOMMIT").execute(sql_query)
            
        duration = round(time.time() - start_time, 2)
        print(f"{step_name} finished in {duration}s\n")
        
    except Exception as e:
        print(f"Error in {step_name}:\n{e}\n")

if __name__ == "__main__":
    print("Running pipeline")
    
    # Bronze
    # run_sql_script("Bronze, "init_scripts/01_bronze_load.sql")
    
    # Silver
    run_sql_script("Silver", "init_scripts/02_silver.sql")
    
    # Gold
    run_sql_script("Gold", "init_scripts/03_gold.sql")
    
    print("Finished pipeline")