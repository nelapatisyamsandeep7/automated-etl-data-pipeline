import urllib.request
import json
import csv
import os
from datetime import datetime

class DataETLPipeline:
    def __init__(self):
        # Public REST API Endpoint tracking live Bitcoin metrics
        self.api_url = "https://api.coindesk.com/v1/bpi/currentprice.json"
        self.db_file = "market_data_store.csv"
        self.initialize_storage()

    def initialize_storage(self):
        """Ensures our database schema (CSV file structure) exists."""
        if not os.path.exists(self.db_file):
            with open(self.db_file, mode='w', newline='') as file:
                writer = csv.writer(file)
                # Setting up data table columns
                writer.writerow(["Timestamp", "Asset", "USD_Price", "EUR_Price", "System_Status"])
            print(f"[INIT] Relational flat-file database initialized: {self.db_file}")

    def extract_data(self):
        """Extract: Programmatically calls the REST API to capture live JSON data."""
        print("\n[EXTRACT] Initiating network request to REST API endpoint...")
        try:
            # Using Python's network handler to fetch the live cloud stream
            with urllib.request.urlopen(self.api_url) as response:
                if response.status == 200:
                    raw_data = response.read().decode('utf-8')
                    json_data = json.loads(raw_data)
                    print("[EXTRACT] Data packet successfully ingested from cloud server.")
                    return json_data
                else:
                    print(f"[ERROR] Network node responded with status: {response.status}")
                    return None
        except Exception as e:
            print(f"[ERROR] Connection failure during extraction: {e}")
            return None

    def transform_data(self, raw_json):
        """Transform: Parses messy data structures and applies business logic."""
        if not raw_json:
            return None
        
        print("[TRANSFORM] Cleansing data and enforcing validation rules...")
        try:
            usd_price = float(raw_json["bpi"]["USD"]["rate_float"])
            eur_price = float(raw_json["bpi"]["EUR"]["rate_float"])
            asset_name = raw_json["chartName"]
            
            # Formatting timestamp to standard execution format
            iso_timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            status = "HEALTHY" if usd_price > 0 else "ANOMALY"
            
            transformed_record = [iso_timestamp, asset_name, usd_price, eur_price, status]
            print(f"[TRANSFORM] Standardized payload ready: Price updated to ${usd_price:,.2f}")
            return transformed_record
            
        except KeyError as e:
            print(f"[ERROR] Data payload structure mismatch missing key: {e}")
            return None

    def load_data(self, clean_record):
        """Load: Securely commits the clean data into our storage system."""
        if not clean_record:
            print("[LOAD] Operation aborted due to invalid transformation state.")
            return
        
        print("[LOAD] Streaming verified data records to database file...")
        try:
            with open(self.db_file, mode='a', newline='') as file:
                writer = csv.writer(file)
                writer.writerow(clean_record)
            print("[LOAD] ETL Cycle Complete! Database transaction committed securely.")
        except Exception as e:
            print(f"[ERROR] File database write operation failed: {e}")

    def run_pipeline(self):
        """Orchestrates the entire end-to-end ETL architecture pipeline."""
        raw_payload = self.extract_data()
        cleaned_payload = self.transform_data(raw_payload)
        self.load_data(cleaned_payload)

if __name__ == "__main__":
    pipeline = DataETLPipeline()
    pipeline.run_pipeline()
