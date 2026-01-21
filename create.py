import numpy as np
from uuid import uuid4
from clickhouse_driver import Client
from tqdm import tqdm
from datetime import datetime, date, timedelta
import os
from dotenv import load_dotenv
load_dotenv()

# =====================
# CONFIG
# =====================
TOTAL_ROWS = 6_000_000
BATCH_SIZE = 500_000


START_DATE = np.datetime64("2025-01-01")
END_DATE = np.datetime64("2025-12-31")

EVENTS = np.array(["view", "purchase", "add_to_cart"])
CITIES = np.array(["Москва", "Новосибирск", "Тула", "Казань", "Екатеринбург", "Владивосток", "Санкт-Петербург"])
OS = np.array(["Android", "iOS"])
password = os.getenv("PASSWORD")  #CHANGE PASSWORD!!!
# =====================
# CLICKHOUSE CLIENT
# =====================
client = Client(
    host="localhost",
    port=9000,
    user="default",
    password = password   #CHANGE PASSWORD!!!
)

# =====================
# CREATE TABLE
# =====================
create_table_sql = """
CREATE TABLE IF NOT EXISTS events
(
    date Date,
    event Enum8(
        'view' = 1,
        'purchase' = 2,
        'add_to_cart' = 3
    ),
    device_id UUID,
    event_time DateTime,
    city LowCardinality(String),
    device_os LowCardinality(String)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(date)
ORDER BY (date, event, event_time);
"""
client.execute(create_table_sql)
print("✅ Table created")

# =====================
# DATA GENERATOR (TRANSFORM DATA)
# =====================
def generate_batch(size: int):
    # случайные дни
    start_int = START_DATE.astype('int64')
    end_int = END_DATE.astype('int64')
    random_days = np.random.randint(start_int, end_int, size)
    dates = np.array(random_days, dtype='datetime64[D]')

    # секунды для event_time
    seconds = np.random.randint(0, 86400, size)

    # конвертируем в Python объекты
    py_dates = [date(d.astype(object).year, d.astype(object).month, d.astype(object).day) for d in dates]
    py_event_times = [
        datetime(d.astype(object).year, d.astype(object).month, d.astype(object).day) + timedelta(seconds=int(s))
        for d, s in zip(dates, seconds)
    ]

    return list(zip(
        py_dates,                          # date
        np.random.choice(EVENTS, size),    # event
        [uuid4() for _ in range(size)],    # device_id
        py_event_times,                     # event_time
        np.random.choice(CITIES, size),    # city
        np.random.choice(OS, size)         # device_os
    ))

# =====================
# LOAD DATA
# =====================
for _ in tqdm(range(TOTAL_ROWS // BATCH_SIZE), desc="Loading"):
    batch = generate_batch(BATCH_SIZE)
    client.execute("INSERT INTO events VALUES", batch)

print("✅ Data loaded successfully")
