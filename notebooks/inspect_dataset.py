import csv
import zipfile
from collections import Counter

ZIP_FILE = "data/raw/archive.zip"
CSV_NAME = "india_air_quality_consolidated.csv"

with zipfile.ZipFile(ZIP_FILE, "r") as z:
    with z.open(CSV_NAME) as file:

        reader = csv.DictReader(
            line.decode("utf-8")
            for line in file
        )

        rows = list(reader)

print("DATASET INSPECTION")

print("Total rows:", len(rows))
print("\nColumns:")
print(reader.fieldnames)

cities = Counter(row["city"].strip() for row in rows)
locations = Counter(row["location"].strip() for row in rows)

dates = [
    row["date"].strip()
    for row in rows
    if row["date"].strip()
]

print("\nNumber of cities:", len(cities))
print("Number of locations:", len(locations))

print("\nCities:")
for city, count in cities.most_common():
    print(f"- {city}: {count} rows")

print("\nDate range:")
print("First date:", min(dates))
print("Last date:", max(dates))

print("\nMissing values:")

for column in reader.fieldnames:
    missing = sum(
        1
        for row in rows
        if not row[column].strip()
    )

    print(f"- {column}: {missing}")

print("DATA QUALITY CHECK")

# Check duplicate records
unique_records = set()

for row in rows:
    record = tuple(
        row[column].strip()
        for column in reader.fieldnames
    )
    unique_records.add(record)

print("Duplicate rows:", len(rows) - len(unique_records))


# Check negative pollutant values
pollutants = ["pm25","pm10","o3","no2","so2","co"]

print("\nNegative values:")
for pollutant in pollutants:
    negative_count = 0
    for row in rows:
        value = row[pollutant].strip()
        if value == "":
            continue
        try:
            if float(value) < 0:
                negative_count += 1
        except ValueError:
            pass
    print(f"- {pollutant}: {negative_count}")

# Check non-numeric values
print("\nNon-numeric values:")

for pollutant in pollutants:
    invalid_count = 0
    for row in rows:
        value = row[pollutant].strip()
        if value == "":
            continue
        try:
            float(value)
        except ValueError:
            invalid_count += 1
    print(f"- {pollutant}: {invalid_count}")

print("INSPECTION COMPLETE")