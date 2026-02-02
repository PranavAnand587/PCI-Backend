import sqlite3

DB_PATH = 'complaints.db'

def normalize_police():
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    
    print("Normalizing Police affiliations in 'by' table...")
    
    # Update 'Local PoliceAuthorities' to 'Police Authorities'
    cursor.execute("""
        UPDATE "by" 
        SET a_aff_resolved = 'Police Authorities' 
        WHERE a_aff_resolved = 'Local PoliceAuthorities'
    """)
    print(f"Updated {cursor.rowcount} rows from 'Local PoliceAuthorities' to 'Police Authorities'")
    
    # Update 'Police' to 'Police Authorities'
    cursor.execute("""
        UPDATE "by" 
        SET a_aff_resolved = 'Police Authorities' 
        WHERE a_aff_resolved = 'Police'
    """)
    print(f"Updated {cursor.rowcount} rows from 'Police' to 'Police Authorities'")

    # Update 'The Police Authorities' to 'Police Authorities'
    cursor.execute("""
        UPDATE "by" 
        SET a_aff_resolved = 'Police Authorities' 
        WHERE a_aff_resolved = 'The Police Authorities'
    """)
    print(f"Updated {cursor.rowcount} rows from 'The Police Authorities' to 'Police Authorities'")
    
    conn.commit()
    conn.close()

if __name__ == "__main__":
    normalize_police()
