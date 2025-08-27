import pandas as pd
# from src.db import 
import os, json
from datetime import datetime, timedelta
from pathlib import Path
from src.db import PostgresClient
import logging

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    handlers=[
        logging.FileHandler("checker.log"),
        logging.StreamHandler()
    ]
)

logger = logging.getLogger(__name__)

class Processor:
    def __init__(self):
        self.config_path='config.json'
        self.logger = logger or logging.getLogger(self.__class__.__name__)
        self.start_date, self.end_date = self._load_or_generate_dates()
        self.number_of_days = (datetime.strptime(self.end_date,   "%Y-%m-%d").date() - datetime.strptime(self.start_date,   "%Y-%m-%d").date()).days + 1
        self.source_client = PostgresClient(
                                        host=os.getenv("SOURCE_DB_HOST"),
                                        database=os.getenv("SOURCE_DB_NAME"),
                                        user=os.getenv("SOURCE_DB_USER"),
                                        password=os.getenv("SOURCE_DB_PASS"),
                                        port=5432,
                                    )
        self.target_client = PostgresClient(
                                        host=os.getenv("TARGET_DB_HOST"),
                                        database=os.getenv("TARGET_DB_NAME"),
                                        user=os.getenv("TARGET_DB_USER"),
                                        password=os.getenv("TARGET_DB_PASS"),
                                        port=5432,
                                    )
        self.counter=1

    def load_data_by_query(self, query:str):
        try:
            query=query.replace("start_date","'"+self.start_date+"'").replace("end_date","'"+self.end_date+"'")
            self.df=self.source_client.run_query(query)
        except Exception as e:
            self.logger.error(f"Failed to run query: {query}")
            self.logger.error(f"Error: {e}")
        return self


    def _load_or_generate_dates(self):
        config_file = Path(self.config_path)

        if config_file.exists():
            try:
                with open(config_file, "r") as f:
                    config = json.load(f)
                start_date = config.get("start_date")
                end_date = config.get("end_date")
                if start_date and end_date:
                    self.logger.info(f"Loaded dates from config: {start_date} to {end_date}")
                    return (
                        str(datetime.strptime(start_date, "%Y-%m-%d"))[:10],
                        str(datetime.strptime(end_date, "%Y-%m-%d"))[:10]
                    )
                else:
                    self.logger.warning("start_date or end_date missing in config. Regenerating...")
            except Exception as e:
                self.logger.error(f"Failed to read config file: {e}. Regenerating...")

        # Generate previous month date range
        today = datetime.today()
        first_day_this_month = today.replace(day=1)
        last_day_prev_month = first_day_this_month - timedelta(days=1)
        first_day_prev_month = last_day_prev_month.replace(day=1)

        start_date_str = first_day_prev_month.strftime("%Y-%m-%d")[:10]
        end_date_str = last_day_prev_month.strftime("%Y-%m-%d")[:10]

        config_data = {
            "start_date": start_date_str,
            "end_date": end_date_str
        }

        with open(config_file, "w") as f:
            json.dump(config_data, f, indent=2)
        self.logger.info(f"Generated and saved new date range: {start_date_str} to {end_date_str}")

        return (
            datetime.strptime(start_date_str, "%Y-%m-%d"),
            datetime.strptime(end_date_str, "%Y-%m-%d")
        )













    # def check_missing_values(self, column: str):
    #     missing = self.df[self.df[column].isnull()]
    #     if not missing.empty:
    #         self.issues.append(f"Missing values found in '{column}'")
    #         return missing
    #     return pd.DataFrame()

    # def check_unique(self, column: str):
    #     duplicates = self.df[self.df.duplicated(subset=[column])]
    #     if not duplicates.empty:
    #         self.issues.append(f"Duplicate values found in '{column}'")
    #         return duplicates
    #     return pd.DataFrame()

    # def in_a_range(self, column: str, min_val, max_val)-> bool:
    #     '''
    #     Checks if all values are within a specified range 
    #     '''
    #     filtered = self.df[(self.df[column] >= min_val) & (self.df[column] <= max_val)]
    #     return len(self.df)==len(filtered)
    
    # def out_of_a_range(self, column: str, min_val, max_val):
    #     '''
    #     Checks if all values are out of a specified range 
    #     '''
    #     filtered = self.df[(self.df[column] < min_val) | (self.df[column] > max_val)]
    #     return len(self.df)==len(filtered)
    
    # def all_days_filled(self):
    #     return len(self.df)==self.number_of_days

    # def report_issue(self, message:str, success:bool):
    #     message=str(self.counter).zfill(3) + " | " + message + " "
    #     self.counter+=1
    #     separator = "-"
    #     suffix = " Success" if success else " Fail"
    #     fixed_length = 100

    #     # Calculate the maximum length for the message part
    #     separator_length = len(separator)
    #     suffix_length = len(suffix)
    #     max_message_length = fixed_length - suffix_length - separator_length

    #     # Truncate or pad the message to fit
    #     truncated_message = message[:max_message_length]
    #     padded_message = truncated_message + separator * ((max_message_length - len(truncated_message)) // separator_length)

    #     # Combine the message with the suffix
    #     final_output = padded_message + suffix

    #     print(final_output)
    #     return bool(success)
