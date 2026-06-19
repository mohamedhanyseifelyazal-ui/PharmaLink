import os
import pandas as pd

# ---------------------------
# CONFIGURATION
# ---------------------------
INPUT_DIR = r"D:/docker/data/mimic-iii"
OUTPUT_DIR = r"D:/docker/data/mimic-iii/parquet"

os.makedirs(OUTPUT_DIR, exist_ok=True)

FILES = [
    "D_ICD_DIAGNOSES.csv",
    "DIAGNOSES_ICD.csv",
    "LABEVENTS.csv",
    "PATIENTS.csv"
]

# ---------------------------
# MAIN LOOP
# ---------------------------
for file_name in FILES:

    input_path = os.path.join(INPUT_DIR, file_name)

    print(f"\nProcessing: {file_name}")

    # Read CSV
    df = pd.read_csv(input_path)

    print(f"Original rows: {len(df)}")

    # ---------------------------
    # BASIC CLEANING
    # ---------------------------

    # Remove duplicate rows
    df.drop_duplicates(inplace=True)

    # Drop rows only if critical IDs are missing
    critical_cols = []

    if 'subject_id' in df.columns:
        critical_cols.append('subject_id')

    if 'hadm_id' in df.columns:
        critical_cols.append('hadm_id')

    if critical_cols:
        df.dropna(subset=critical_cols, inplace=True)

    # Convert datetime columns automatically
    for col in df.columns:
        if 'time' in col.lower() or 'date' in col.lower():
            try:
                df[col] = pd.to_datetime(df[col], errors='coerce')
            except:
                pass

    # Optional: fill numeric NaN with 0
    numeric_cols = df.select_dtypes(include=['float64', 'int64']).columns
    df[numeric_cols] = df[numeric_cols].fillna(0)

    # ---------------------------
    # SAVE AS PARQUET
    # ---------------------------
    parquet_name = file_name.replace(".csv", ".parquet")

    output_path = os.path.join(OUTPUT_DIR, parquet_name)

    df.to_parquet(output_path, index=False)

    print(f"Cleaned rows: {len(df)}")
    print(f"Saved: {parquet_name}")

print("\nAll files converted successfully.")


import pandas as pd

df = pd.read_parquet(
    r"D:\docker\data\mimic-iii\parquet\PATIENTS.parquet"
)

print(df.head())

print(df.shape)