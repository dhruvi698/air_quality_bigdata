import csv
import zipfile
import os
from collections import defaultdict

# CONFIGURATION

ZIP_FILE = "data/raw/archive.zip"
CSV_NAME = "india_air_quality_consolidated.csv"
OUTPUT_FILE = "data/cleaned/air_quality_cleaned.csv"

POLLUTANTS = ["pm25","pm10","o3","no2","so2","co"]

# STEP 1: READ RAW DATASET
rows = []
with zipfile.ZipFile(ZIP_FILE, "r") as z:
    with z.open(CSV_NAME) as file:
        reader = csv.DictReader(
            line.decode("utf-8")
            for line in file
        )
        for row in reader:
            cleaned_row = {
                key: value.strip()
                for key, value in row.items()
            }
            rows.append(cleaned_row)


print("PREPROCESSING DATASET")
print("Raw rows:", len(rows))

# STEP 2: REMOVE ROWS WITH MISSING PM2.5

rows_with_pm25 = []
for row in rows:
    if row["pm25"] != "":
        rows_with_pm25.append(row)
print("Rows after removing missing PM2.5:",len(rows_with_pm25))

# STEP 3: CONVERT POLLUTANT VALUES TO FLOAT

for row in rows_with_pm25:
    for pollutant in POLLUTANTS:
        if row[pollutant] != "":
            row[pollutant] = float(row[pollutant])

# STEP 4: COLLECT CITY-WISE POLLUTANT VALUES

city_values = defaultdict(
    lambda: defaultdict(list)
)

for row in rows_with_pm25:
    city = row["city"]
    for pollutant in POLLUTANTS:
        value = row[pollutant]
        if value != "":
            city_values[city][pollutant].append(value)

# MEDIAN FUNCTION

def calculate_median(values):
    # If there are no values
    if not values:
        return None
    values = sorted(values)
    n = len(values)
    middle = n // 2

    # Even number of values
    if n % 2 == 0:
        return (
            values[middle - 1]
            + values[middle]
        ) / 2

    # Odd number of values
    return values[middle]

# STEP 5: CALCULATE CITY-WISE MEDIANS

city_medians = {}
for city in city_values:
    city_medians[city] = {}
    for pollutant in POLLUTANTS:
        values = city_values[city][pollutant]
        city_medians[city][pollutant] = (
            calculate_median(values)
        )

# STEP 6: CALCULATE GLOBAL MEDIANS

global_medians = {}
for pollutant in POLLUTANTS:
    values = []
    for row in rows_with_pm25:
        value = row[pollutant]
        if value != "":
            values.append(value)
    global_medians[pollutant] = (
        calculate_median(values)
    )

# STEP 7: FILL MISSING POLLUTANT VALUES

imputed_counts = defaultdict(int)
for row in rows_with_pm25:
    city = row["city"]
    for pollutant in POLLUTANTS:
        # Missing value found
        if row[pollutant] == "":
            city_median = (
                city_medians[city][pollutant]
            )
            # First preference:
            # city-wise median
            if city_median is not None:
                row[pollutant] = city_median
                imputed_counts[pollutant] += 1

            # Fallback:
            # global median
            else:
                row[pollutant] = (
                    global_medians[pollutant]
                )
                imputed_counts[pollutant] += 1


# STEP 8: STANDARDIZE DATE

for row in rows_with_pm25:
    date_parts = row["date"].split("/")
    year = date_parts[0]
    month = date_parts[1].zfill(2)
    day = date_parts[2].zfill(2)

    row["date"] = (
        f"{year}-{month}-{day}"
    )

# STEP 9: CREATE OUTPUT DIRECTORY

os.makedirs(
    os.path.dirname(OUTPUT_FILE),
    exist_ok=True
)
# STEP 10: SAVE CLEANED DATASET

fieldnames = ["city","location","date","pm25","pm10","o3","no2","so2","co"]

with open(OUTPUT_FILE,"w",newline="",encoding="utf-8") as file:
    writer = csv.DictWriter(file,fieldnames=fieldnames)
    writer.writeheader()
    for row in rows_with_pm25:
        writer.writerow(row)

print("PREPROCESSING COMPLETE")
print("Final rows:",len(rows_with_pm25))
print("\nMissing values imputed:")

for pollutant in POLLUTANTS:

    print(f"- {pollutant}: "f"{imputed_counts[pollutant]}")

print("\nOutput file:")
print(OUTPUT_FILE)