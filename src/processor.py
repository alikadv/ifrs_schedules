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


    # def get_abacus_active_loans(self):

    #     # Get bad loans and closed loans to exclude them
    #     bl_query = f"""select acc_number from abacus_bad_loan; """
    #     df = self.source_client.run_query(bl_query)
    #     bl_accounts_set = set(df['acc_number'])

    #     closed_account_query = f"""select distinct cu_account_id from abacus_closed_loan where close_date <= '{self.end_date}';"""
    #     df = self.source_client.run_query(closed_account_query)
    #     closed_loans_accounts_set = set(df['cu_account_id'])

    #     self.logger.info(f"Excluding {len(bl_accounts_set)} bad loan accounts and {len(closed_loans_accounts_set)} closed loan accounts.")

    #     # Now get active loans excluding bad and closed ones
    #     loan_query = f"""
    #     SELECT "CUAccount"."AccountNumber",
    #            "CULoan"."CUAccountID",
    #            "CULoan"."CULoanID",
    #            "CULoanPart"."CULoanPartID",
    #            "CULoanPart"."IssueDate",
    #            "CUAccount"."BalanceDate",
    #            "CULoan"."Paid", "CULoan"."Status"
    #     FROM "CULoan"
    #            Inner JOIN "CULoanPart" ON "CULoanPart"."CULoanID" = "CULoan"."CULoanID"
    #            Inner JOIN "CUAccount" ON "CUAccount"."CUAccountID" = "CULoan"."CUAccountID"
    #     where "CULoan"."Status" in (4, 8, 16, 32) and cast("CULoanPart"."IssueDate" as date) <= '{self.end_date}'
    #     order by "CUAccountID", "CULoan"."CULoanID"; """
    #     df = self.source_client.run_query(loan_query)
    #     initial_count = len(df)
    #     df = df[~df['AccountNumber'].isin(bl_accounts_set)] # Exclude bad loans
    #     df = df[~df['CUAccountID'].isin(closed_loans_accounts_set)] # Exclude closed loans
    #     final_count = len(df)
    #     self.logger.info(f"Filtered active loans from {initial_count} to {final_count} after excluding bad and closed loans.")

    #     active_loans_df=df
    #     active_loans_AccountNumber=set(active_loans_df['AccountNumber'])
    #     active_loans_str = ",".join("'"+str(x)+"'" for x in active_loans_AccountNumber)
    #     self.logger.info(f"Total active loans to process (after removing duplicates): {len(active_loans_AccountNumber)}")
    #     if not active_loans_str:
    #         self.logger.warning("No active loans found after filtering.")
    #         raise ValueError("No active loans found after filtering.")
    #     return active_loans_str


    def generate_schedule_table(self):

        try:
            start_time = datetime.now()
            self.logger.info("Starting schedule table generation...")

            query = f"""
WITH params AS (
    SELECT DATE '{self.end_date}' AS cutoff_date
),
T1 as (SELECT 
    abacus_loan_schedule_table.account_number,
	abacus_loan_schedule_table.cu_loan_id,
	abacus_loan_schedule_table.cu_loan_part_id
	
	FROM abacus_loan_schedule_table
	
	GROUP BY abacus_loan_schedule_table.account_number,
	abacus_loan_schedule_table.cu_loan_id,
	abacus_loan_schedule_table.cu_loan_part_id
	ORDER BY cu_loan_part_id
	),
	T2 as (
	SELECT T1.account_number AS account_number,
	T1.cu_loan_id AS loan_id,
	T1.cu_loan_part_id AS part_id,
	DATE ("CULoanPart"."IssueDate") AS issue_date
	FROM T1
	LEFT JOIN "CULoanPart" on "CULoanPart"."CULoanPartID"=T1.cu_loan_part_id
),

ranked AS ( 
    SELECT
        a.account_number,
        a.loan_id,
        a.part_id,
        a.issue_date,
        ROW_NUMBER() OVER (
            PARTITION BY a.account_number 
            ORDER BY a.issue_date DESC
        ) AS rn
    FROM T2 a
    LEFT JOIN public.abacus_bad_loan b
           ON b.acc_number = a.account_number
    CROSS JOIN params p
    WHERE a.issue_date <= p.cutoff_date
      AND b.acc_number IS NULL
),
loans AS (
    SELECT account_number, loan_id, part_id, issue_date
    FROM ranked
    WHERE rn = 1
),
last_payments AS (
    SELECT 
        cu_loan_part_id,
        MAX(repayment_date_) AS last_payment
    FROM abacus_loan_schedule_table
    GROUP BY cu_loan_part_id
),
valid_loans AS (
    SELECT 
        l.loan_id
    FROM loans l
    LEFT JOIN last_payments p 
           ON l.part_id = p.cu_loan_part_id
    CROSS JOIN params pr
    WHERE p.last_payment >= pr.cutoff_date
)
SELECT 
    s.account_number,
    s.repayment_date_,
    -- end of month based on repayment_date_
    (date_trunc('month', s.repayment_date_) + interval '1 month - 1 day')::date AS end_of_month,
    s.total_repayment,
    s.loan_repayment,
    s.interest_repayment,
	p.cutoff_date as calculated_date
FROM abacus_loan_schedule_table s
JOIN valid_loans v
  ON s.cu_loan_id = v.loan_id
 CROSS JOIN params p
            """
            df = self.source_client.run_query(query)

            if df.empty:
                self.logger.warning("No dates generated in the specified range.")
            else:
                self.logger.info(f"Selected {len(df)} schedule records.")
            self.logger.info(f"Sample data:\n{df.head()}")
            df_to_insert = df[['account_number', 'repayment_date_', 'end_of_month', 'total_repayment', 'loan_repayment', 'interest_repayment','calculated_date']].rename(
                                            columns={
                                                'account_number': 'ID_ACCOUNT',
                                                'repayment_date_': 'REAL_DATE',
                                                'end_of_month': 'DATE',
                                                'total_repayment': 'INSTALMENT_AMOUNT',
                                                'loan_repayment': 'INSTALMENT_AMOUNT_PRINCIPAL',
                                                'interest_repayment': 'INSTALMENT_AMOUNT_INTEREST'
                                            }
                                        )
            self.target_client.insert_dataframe(df_to_insert, "payment_calendar")

            end_time = datetime.now()
            elapsed = end_time - start_time
            self.logger.info(f"Schedule table generation completed in {elapsed.total_seconds():.2f} seconds.")
        except Exception as e:
            self.logger.error(f"Failed to generate schedule table: {e}")
        return self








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
