from dotenv import load_dotenv
load_dotenv()
from src import worker


worker.generate_schedule_table()
