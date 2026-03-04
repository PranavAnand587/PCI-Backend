import sqlite3
import json
import time
import csv
import os
import google.generativeai as genai
from typing import Dict, Any, Tuple
from tqdm import tqdm

# --- Configuration ---
DB_PATH = r"D:\Projects\mphasis\pci_project_all\api_dev\complaints.db"
OUTPUT_DIR = r"D:\Projects\mphasis\pci_project_all\analysis"
OUTPUT_PATH = os.path.join(OUTPUT_DIR, "complainant_classification_llm.csv")

# Security Note: Consider using os.environ.get("GEMINI_API_KEY") instead of hardcoding
API_KEY = "AIzaSyAIWhYYuhqxEONpJDUJNZociVFao6lzJaQ"

# Model Selection - gemini-1.5-flash is optimized for high-volume tasks like this
MODEL_NAME = "gemini-1.5-flash"
RATE_LIMIT_SECONDS = 1.0  # Adjust based on tier (RPM limit)
MAX_RETRIES = 5

ALLOWED_OCCUPATIONS = [
    "Journalist/Media", "Police", "Government Official", "Legal Professional",
    "Judiciary", "Politician", "Business/Corporate", "Academic/Education",
    "Civil Society/NGO", "Private Citizen", "Unknown"
]

ALLOWED_CATEGORIES = [
    "Government", "Political", "Media", "Law Enforcement", "Judiciary",
    "Business", "Civil Society", "Academic", "Citizen", "Unknown"
]

# Define Schema for Structured JSON Output
RESPONSE_SCHEMA = {
    "type": "object",
    "properties": {
        "occupation": {
            "type": "string",
            "enum": ALLOWED_OCCUPATIONS
        },
        "category": {
            "type": "string",
            "enum": ALLOWED_CATEGORIES
        }
    },
    "required": ["occupation", "category"]
}

# Configure Gemini
genai.configure(api_key=API_KEY)

# Initialize the model with Structured Output configuration
model = genai.GenerativeModel(
    model_name=MODEL_NAME,
    generation_config={
        "response_mime_type": "application/json",
        "response_schema": RESPONSE_SCHEMA,
    }
)

def classify_entity(name: str, affiliation: str) -> Tuple[Dict[str, Any], str]:
    """
    Calls Gemini to classify based on PCI complaint data.
    """
    prompt = f"""
    You are classifying entities in complaints filed with the Press Council of India.
    Determine the most appropriate occupation and category from the allowed lists.

    Name: {name}
    Affiliation: {affiliation}
    
    Allowed Occupations: {', '.join(ALLOWED_OCCUPATIONS)}
    Allowed Categories: {', '.join(ALLOWED_CATEGORIES)}
    """

    for attempt in range(MAX_RETRIES):
        try:
            response = model.generate_content(prompt)
            if response.text:
                return json.loads(response.text), response.text
        except Exception as e:
            # Handle rate limiting (429) specifically
            if "429" in str(e):
                wait_time = (2 ** attempt) + 10
                time.sleep(wait_time)
            else:
                time.sleep(RATE_LIMIT_SECONDS * (attempt + 1))
                
    return {"occupation": "Unknown", "category": "Unknown"}, "Error: Max retries"

def main():
    if not os.path.exists(OUTPUT_DIR):
        os.makedirs(OUTPUT_DIR, exist_ok=True)

    if not os.path.exists(DB_PATH):
        print(f"Error: Database not found at {DB_PATH}")
        return

    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    try:
        rows = cursor.execute("""
            SELECT PrimaryKey, c_name_resolved, c_aff_resolved
            FROM against
        """).fetchall()
    except sqlite3.Error as e:
        print(f"SQLite error: {e}")
        return
    finally:
        conn.close()

    total = len(rows)
    print(f"Loaded {total} rows. Starting classification...")

    with open(OUTPUT_PATH, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["PrimaryKey", "Name", "Affiliation", "Occupation", "Category", "RawModelOutput"])

        # Use tqdm for a proper progress bar
        for pk, name, aff in tqdm(rows, desc="Classifying", unit="row"):
            name = name or ""
            aff = aff or ""
            
            result, raw_text = classify_entity(name, aff)
            
            writer.writerow([
                pk,
                name,
                aff,
                result.get("occupation", "Unknown"),
                result.get("category", "Unknown"),
                raw_text
            ])

            time.sleep(RATE_LIMIT_SECONDS)

    print(f"\nDone. Results saved to: {OUTPUT_PATH}")

if __name__ == "__main__":
    main()

