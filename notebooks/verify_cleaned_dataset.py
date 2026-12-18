import csv
FILE = "data/cleaned/air_quality_cleaned.csv"

with open(FILE, "r", encoding="utf-8") as file:
    reader = csv.DictReader(file)
    rows = list(reader)

print("CLEANED DATASET VERIFICATION")

print("Total rows:", len(rows))
print("\nColumns:")
print(reader.fieldnames)

print("\nFirst 5 records:")
for row in rows[:5]:
    print(row)

print("\nChecking missing values:")
for column in reader.fieldnames:
    missing = sum(
        1
        for row in rows
        if row[column].strip() == ""
    )
    print(f"- {column}: {missing}")

print("\nChecking pollutant data types:")
pollutants = ["pm25","pm10","o3","no2","so2","co"]

for pollutant in pollutants:
    invalid = 0
    for row in rows:
        try:
            float(row[pollutant])
        except ValueError:
            invalid += 1

    print(f"- {pollutant}: {invalid} invalid values")
print("VERIFICATION COMPLETE")