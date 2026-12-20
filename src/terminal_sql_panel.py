import sys
from pathlib import Path

import duckdb
import pandas as pd

# Keep tables looking nice in the terminal
pd.set_option('display.max_columns', None)
pd.set_option('display.width', 1000)
pd.set_option('display.max_rows', 50)

# Connect to your Gold database
db_path = Path(r"C:\Users\analyst\Documents\GeneralData\spend_core_engine_project\data\query_operation\spend_core_model.duckdb")
conn = duckdb.connect(str(db_path))

print("======================================================")
print(" 🦆 SPEND CORE - INTERACTIVE SQL TERMINAL")
print("======================================================")
print(" - Type your SQL query and end it with a semicolon (;)")
print(" - Type 'exit' or press Ctrl + C to close the CLI.")
print("======================================================\n")

query_buffer = ""

while True:
    prompt = "SQL> " if not query_buffer else " ...> "
    
    try:
        # 1. Wait for user to type a line
        line = input(prompt)
    except KeyboardInterrupt:
        # User pressed Ctrl+C to force close
        print("\n🛑 Force closing CLI... Disconnecting database.")
        break
    
    # 2. Check if the user wants to leave gracefully
    if line.strip().lower() in ['exit', 'quit', 'exit;', 'quit;']:
        print("Closing database connection...")
        break
        
    # Ignore empty Enters if we haven't started a query yet
    if not line.strip() and not query_buffer:
        continue
        
    # Add the new line to our buffer
    query_buffer += line + " "
    
    # 3. ONLY execute if the user typed a semicolon!
    if query_buffer.strip().endswith(';'):
        try:
            result_df = conn.execute(query_buffer).df()
            if result_df.empty:
                print("✅ Query executed successfully (0 rows returned).")
            else:
                print("\n", result_df, "\n")
        except (duckdb.Error, ValueError) as e:
            print(f"\n❌ SQL Error:\n{e}\n")
            
        # Clear the buffer so we are ready for the next query
        query_buffer = ""

conn.close()
sys.exit(0)