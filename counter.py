import json

unique_ids = set()
count = 0
with open("dataset.json", "r") as file:
    
    for line in file:
        try:
            doc = json.loads(line)
            unique_ids.add(doc["_id"])
            count += 1
            if count % 100000 == 0:
                print(f"Processed {count} documents...")
        except KeyError:
            continue
print(f"Total unique IDs: {len(unique_ids)}")