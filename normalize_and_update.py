import sqlite3
import pandas as pd
import os

# Paths
base_path = r"d:\Projects\mphasis\pci_project_all\api_dev"
db_path = os.path.join(base_path, "complaints.db")

def normalize_and_update():
    print(f"Connecting to database at {db_path}...")
    conn = sqlite3.connect(db_path)
    
    try:
        # Load data into pandas for easy manipulation
        print("Loading data...")
        df_against = pd.read_sql_query("SELECT * FROM against", conn)
        df_by = pd.read_sql_query("SELECT * FROM by", conn)
        
        print(f"Loaded 'against': {len(df_against)} rows")
        print(f"Loaded 'by': {len(df_by)} rows")
        
        # --- Normalization Logic ---
        
        # 1. State Normalization (Uttaranchal -> Uttarakhand)
        print("Normalizing States...")
        state_changes_against = df_against['State'].str.contains('Uttaranchal', case=False, na=False).sum()
        state_changes_by = df_by['State'].str.contains('Uttaranchal', case=False, na=False).sum()
        
        df_against['State'] = df_against['State'].replace('Uttaranchal', 'Uttarakhand', regex=True)
        df_by['State'] = df_by['State'].replace('Uttaranchal', 'Uttarakhand', regex=True)
        
        print(f"Updated {state_changes_against} rows in 'against' and {state_changes_by} rows in 'by' for State normalization.")

        # 2. Complaint Type Normalization (Facilities to the Press)
        # Target: "Facilities to the Press"
        # We want to catch variations like "Facilities provided to the Press", "Facility to Press", probaly just "Facilities to the Press"
        # The user specifically mentioned 2 occurrences of "Facilities to the Press" and "Facilities to the Press" (duplicates?) 
        # or distinct strings that look similar. We will normalize them to a single standard string.
        
        print("Normalizing Complaint Types in 'By Press'...")
        target_type = "Facilities to the Press"
        # Regex to catch variations: "Facilit... Press"
        # This covers "Facilities to the Press", "Facilities provided to the Press", etc.
        mask = df_by['ComplaintType'].str.contains(r'Facilit.*Press', case=False, na=False)
        type_changes = mask.sum()
        
        df_by.loc[mask, 'ComplaintType'] = target_type
        # Also update the normalized column if it exists, or create it/sync it. 
        # The previous script created 'ComplaintType_Normalized'. Let's update that too if it exists.
        if 'ComplaintType_Normalized' in df_by.columns:
             df_by.loc[mask, 'ComplaintType_Normalized'] = target_type
        
        print(f"Updated {type_changes} rows in 'by' for Complaint Type '{target_type}'.")

        # --- Save back to DB ---
        print("Saving updated data to database...")
        df_against.to_sql('against', conn, if_exists='replace', index=False)
        df_by.to_sql('by', conn, if_exists='replace', index=False)
        
        print("Database updated successfully!")
        
    except Exception as e:
        print(f"An error occurred: {e}")
    finally:
        conn.close()

if __name__ == "__main__":
    normalize_and_update()
