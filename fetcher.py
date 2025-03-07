import requests
import json
import os
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

# Configuration
OPENSEARCH_ENDPOINT = os.getenv('OPENSEARCH_ENDPOINT')
INDEX_NAME = os.getenv('INDEX_NAME', 'caselawexplorer_rechtspraak')
SCROLL_TIMEOUT = "5m"
BATCH_SIZE = 1000
OUTPUT_FILE = "all_data.json"
SCROLL_ID_FILE = "last_scroll_id.txt"
MAX_WORKERS = 2  # Reduce workers to prevent rate-limiting

# Initialize session for requests
session = requests.Session()
session.headers.update({
    "Content-Type": "application/json",
    "Authorization": f"ApiKey {os.getenv('ES_API_KEY')}"
})


def start_scroll():
    """Initial request to start the scroll context."""
    url = f"{OPENSEARCH_ENDPOINT}/{INDEX_NAME}/_search?scroll={SCROLL_TIMEOUT}"
    query = {"size": BATCH_SIZE, "query": {"match_all": {}}}
    response = session.post(url, json=query)
    response.raise_for_status()
    return response.json()


def fetch_batch(scroll_id):
    """Fetch a batch of documents with retry logic."""
    url = f"{OPENSEARCH_ENDPOINT}/_search/scroll"
    payload = {"scroll": SCROLL_TIMEOUT, "scroll_id": scroll_id}
    for attempt in range(5):  # Retry up to 5 times
        try:
            response = session.post(url, json=payload)
            response.raise_for_status()
            return response.json()
        except requests.exceptions.HTTPError as e:
            if response.status_code == 429:
                wait_time = 2 ** attempt  # Exponential backoff
                print(f"Rate limited. Retrying in {wait_time} seconds...")
                time.sleep(wait_time)
            else:
                raise e
    raise Exception("Failed to fetch batch after multiple retries.")


def save_batch(data, file_name):
    """Append batch of valid data to the output file."""
    if "hits" in data and "hits" in data["hits"]:
        with open(file_name, "a") as f:
            for hit in data["hits"]["hits"]:
                f.write(json.dumps(hit) + "\n")
    else:
        print("Invalid batch detected. Skipping...")


def save_scroll_id(scroll_id):
    """Save the current scroll ID to a file for resumption."""
    with open(SCROLL_ID_FILE, "w") as f:
        f.write(scroll_id)


def load_scroll_id():
    """Load the last saved scroll ID from a file."""
    if os.path.exists(SCROLL_ID_FILE):
        with open(SCROLL_ID_FILE, "r") as f:
            return f.read().strip()
    return None


def main():
    print("Starting data export from OpenSearch...")

    # Load the last saved scroll ID or start a new scroll session
    scroll_id = load_scroll_id()
    if scroll_id:
        print(f"Resuming from saved scroll ID: {scroll_id}")
    else:
        print("Starting a new scroll session...")
        initial_response = start_scroll()
        scroll_id = initial_response["_scroll_id"]
        save_scroll_id(scroll_id)
        save_batch(initial_response, OUTPUT_FILE)
        print(f"Fetched first batch of {len(initial_response['hits']['hits'])} documents.")

    # Fetch remaining batches
    batch_count = 1
    total_docs = 0
    if not scroll_id:
        print("Error: Scroll ID not found. Cannot proceed.")
        return

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = []
        while scroll_id:
            future = executor.submit(fetch_batch, scroll_id)
            futures.append(future)

            for future in as_completed(futures):
                try:
                    result = future.result()
                    hits = result["hits"]["hits"]
                    if not hits:
                        print("No more documents to fetch. Ending export.")
                        scroll_id = None
                        break
                    save_batch(result, OUTPUT_FILE)
                    scroll_id = result["_scroll_id"]
                    save_scroll_id(scroll_id)
                    batch_count += 1
                    total_docs += len(hits)
                    print(f"Fetched batch #{batch_count} with {len(hits)} documents. Total so far: {total_docs}")

                    # Add a delay to prevent rate-limiting
                    time.sleep(0.5)
                except Exception as e:
                    print(f"Error fetching batch: {e}")
                    break

    print(f"Data export completed. Total documents fetched: {total_docs}")
    print(f"Output saved to {OUTPUT_FILE}")


if __name__ == "__main__":
    main()
