"""STEP 1 - Prepare the data (plain Python, no Spark needed).

1. Download the Online Retail dataset from the UCI repository (only the first time).
2. Convert the Excel file to CSV.
3. Split it in two, to imitate a real company:
   - history  = all orders before 2011-12-01  -> used by the batch job and the ML model
   - December = orders of 1-9 Dec 2011        -> one CSV per day, replayed later as a LIVE stream
"""
import shutil
import urllib.request
import zipfile

import pandas as pd

from common import (CSV_COLUMNS, DATA_DIR, HISTORY_CSV, RAW_XLSX, STREAM_INPUT,
                    STREAM_STAGING)

DATA_URL = "https://archive.ics.uci.edu/static/public/352/online+retail.zip"
SPLIT_DATE = "2011-12-01"   # everything before this date is "history"


def download():
    if RAW_XLSX.exists():
        print(f"[prepare] dataset already downloaded: {RAW_XLSX}")
        return
    RAW_XLSX.parent.mkdir(parents=True, exist_ok=True)
    zip_path = RAW_XLSX.parent / "online_retail.zip"
    for attempt in range(1, 4):                      # slow internet: try up to 3 times
        try:
            print(f"[prepare] downloading {DATA_URL} (attempt {attempt}) ...")
            urllib.request.urlretrieve(DATA_URL, zip_path)
            zipfile.ZipFile(zip_path).testzip()      # fails if the file is incomplete
            break
        except Exception as error:
            print(f"[prepare] download failed: {error}")
            if attempt == 3:
                raise
    with zipfile.ZipFile(zip_path) as z:
        z.extractall(RAW_XLSX.parent)
    zip_path.unlink()
    print(f"[prepare] saved {RAW_XLSX}")


def convert_and_split():
    print("[prepare] reading the Excel file (about 30 seconds) ...")
    df = pd.read_excel(RAW_XLSX, dtype={"InvoiceNo": str, "StockCode": str, "CustomerID": "Int64"})
    df = df[CSV_COLUMNS]
    df["InvoiceDate"] = pd.to_datetime(df["InvoiceDate"]).dt.strftime("%Y-%m-%d %H:%M:%S")
    print(f"[prepare] rows in the original dataset: {len(df):,}")

    history = df[df["InvoiceDate"] < SPLIT_DATE]
    december = df[df["InvoiceDate"] >= SPLIT_DATE]

    HISTORY_CSV.parent.mkdir(parents=True, exist_ok=True)
    history.to_csv(HISTORY_CSV, index=False)
    print(f"[prepare] history  : {len(history):,} rows -> {HISTORY_CSV}")

    # One file per day: each file is one "day of live orders" for the streaming job
    shutil.rmtree(STREAM_STAGING, ignore_errors=True)
    shutil.rmtree(STREAM_INPUT, ignore_errors=True)
    STREAM_STAGING.mkdir(parents=True)
    STREAM_INPUT.mkdir(parents=True)
    days = december["InvoiceDate"].str[:10]
    for day, part in december.groupby(days):
        # no header row: the streaming job gives the schema itself
        part.to_csv(STREAM_STAGING / f"orders_{day}.csv", index=False, header=False)
    print(f"[prepare] december : {len(december):,} rows -> {days.nunique()} daily files in {STREAM_STAGING}")


if __name__ == "__main__":
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    download()
    convert_and_split()
    print("[prepare] done")
