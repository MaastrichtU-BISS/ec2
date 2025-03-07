import boto3
import requests
import json
from datetime import datetime
import time
from typing import Dict, Any
import logging
import os
from dotenv import load_dotenv
from concurrent.futures import ThreadPoolExecutor

# Load environment variables
load_dotenv()

# Configure logging with timestamp
log_filename = f"logs/reindex_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"

# Create formatter
formatter = logging.Formatter('%(asctime)s - %(levelname)s - %(message)s')

# Create file handler
file_handler = logging.FileHandler(log_filename)
file_handler.setLevel(logging.INFO)
file_handler.setFormatter(formatter)

# Create console handler
console_handler = logging.StreamHandler()
console_handler.setLevel(logging.INFO)
console_handler.setFormatter(formatter)

# Configure logger
logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)
logger.addHandler(file_handler)
logger.addHandler(console_handler)

# Configuration
ES_HOST = os.getenv('ES_HOST', 'http://localhost:9200')
ES_API_KEY = os.getenv('ES_API_KEY')
AWS_ACCESS_KEY_ID = os.getenv('AWS_ACCESS_KEY_ID')
AWS_SECRET_ACCESS_KEY = os.getenv('AWS_SECRET_ACCESS_KEY')
AWS_REGION = os.getenv('AWS_REGION')
INDEX_NAME = "caselawexplorer_rechtspraak"
BATCH_SIZE = 100
DYNAMO_TABLE = os.getenv('DYNAMO_TABLE')
DYNAMO_ENDPOINT = os.getenv('DYNAMO_ENDPOINT')

# Headers for Elasticsearch requests
ES_HEADERS = {
    'Content-Type': 'application/json',
    'Authorization': f'ApiKey {ES_API_KEY}'
}

# Initialize clients
dynamodb = boto3.resource('dynamodb',
    aws_access_key_id=AWS_ACCESS_KEY_ID,
    aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
    region_name=AWS_REGION,
    endpoint_url=DYNAMO_ENDPOINT
)
table = dynamodb.Table(DYNAMO_TABLE)

def load_mappings() -> Dict[str, Any]:
    logger.info("Loading Elasticsearch mappings from file")
    try:
        with open('mappings.json', 'r') as f:
            mappings = json.load(f)
        logger.debug("Mappings loaded successfully")
        return mappings['caselawexplorer_rechtspraak']['mappings']
    except Exception as e:
        logger.error(f"Failed to load mappings: {e}")
        raise

def format_date(date_str: str) -> str:
    """Convert various date formats to yyyy-MM-dd"""
    if not date_str:
        return None
    
    try:
        if date_str.startswith('RS_DEC_'):
            logger.debug(f"Converting RS_DEC date format: {date_str}")
            date_str = date_str.replace('RS_DEC_', '')
        
        parsed_date = datetime.strptime(date_str, '%Y-%m-%d')
        return parsed_date.strftime('%Y-%m-%d')
    except ValueError as e:
        logger.warning(f"Failed to parse date {date_str}: {e}")
        return None

def process_document(item: Dict[str, Any]) -> Dict[str, Any]:
    """Process and clean DynamoDB item for Elasticsearch"""
    logger.debug(f"Processing document with ECLI: {item.get('ecli', 'NO_ECLI')}")
    doc = {}
    
    field_mappings = {
        'ecli': 'ecli',
        'ItemType': 'ItemType',
        'alternative_publications': 'alternative_publications',
        'case_number': 'case_number',
        'cites': 'cites',
        'date_decision': 'date_decision',
        'date_publication': 'date_publication',
        'document_type': 'document_type',
        'domain': 'domains',  # Note: handling both domain and domains
        'domains': 'domains',
        'ecli_opinion': 'ecli_opinion',
        'full_text': 'full_text',
        'info': 'info',
        'instance': 'instance',
        'jurisdiction_city': 'jurisdiction_city',
        'jurisdiction_country': 'jurisdiction_country',
        'language': 'language',
        'legal_provisions': 'legal_provisions',
        'predecessor_successor_cases': 'predecessor_successor_cases',
        'procedure_type': 'procedure_type',
        'source': 'source',
        'SourceDocDate': 'SourceDocDate',
        'summary': 'summary',
        'title': 'title',
        'url_publication': 'url_publication'
    }

    for dynamo_field, es_field in field_mappings.items():
        if dynamo_field in item:
            try:
                if dynamo_field in ['date_decision', 'date_publication']:
                    doc[es_field] = format_date(item[dynamo_field])
                elif dynamo_field in ['domain', 'domains']:
                    # Initialize domains as a list if it doesn't exist
                    if 'domains' not in doc:
                        doc['domains'] = []
                    
                    # Handle the value based on its type
                    value = item[dynamo_field]
                    if isinstance(value, list):
                        doc['domains'].extend(value)
                    elif isinstance(value, set):
                        doc['domains'].extend(list(value))
                    else:
                        doc['domains'].append(value)
                    
                    # Remove duplicates while preserving order
                    doc['domains'] = list(dict.fromkeys(doc['domains']))
                else:
                    doc[es_field] = item[dynamo_field]
            except Exception as e:
                logger.error(f"Error processing field {dynamo_field} with value {str(item[dynamo_field])[:100]}: {e}")

    return doc

def create_index():
    """Create index with mappings if it doesn't exist"""
    logger.info(f"Checking if index {INDEX_NAME} exists")
    mappings = load_mappings()
    
    try:
        response = requests.head(
            f"{ES_HOST}/{INDEX_NAME}",
            headers=ES_HEADERS
        )
        
        if response.status_code == 404:
            logger.info(f"Creating new index: {INDEX_NAME}")
            response = requests.put(
                f"{ES_HOST}/{INDEX_NAME}",
                json={'mappings': mappings},
                headers=ES_HEADERS
            )
            response.raise_for_status()
            logger.info(f"Successfully created index {INDEX_NAME}")
        else:
            logger.info(f"Index {INDEX_NAME} already exists")
    except Exception as e:
        logger.error(f"Error during index creation: {e}")
        raise

def get_total_count():
    """Get total count of items in DynamoDB table using parallel scanning"""
    logger.info("Getting total count of documents in DynamoDB...")
    total = 0
    segment_totals = [0] * 10  # Track totals for each segment
    start_time = time.time()

    def scan_segment(segment):
        """Scan a single segment and return its count"""
        segment_total = 0
        scan_kwargs = {
            'TableName': DYNAMO_TABLE,
            'Select': 'COUNT',
            'Segment': segment,
            'TotalSegments': 10,
            'ReturnConsumedCapacity': 'TOTAL'
        }
        
        while True:
            response = table.scan(**scan_kwargs)
            segment_total += response['Count']
            segment_totals[segment] = segment_total
            
            # Log combined progress
            current_total = sum(segment_totals)
            elapsed = time.time() - start_time
            rate = current_total / elapsed if elapsed > 0 else 0
            logger.info(f"Progress: {current_total:,} total items, {rate:.0f} items/sec, Segment {segment}: {segment_total:,}")
            
            if 'LastEvaluatedKey' not in response:
                break
            scan_kwargs['ExclusiveStartKey'] = response['LastEvaluatedKey']
            time.sleep(0.05)
        
        return segment_total

    try:
        # Use ThreadPoolExecutor for parallel scanning
        with ThreadPoolExecutor(max_workers=10) as executor:
            futures = [executor.submit(scan_segment, i) for i in range(10)]
            segment_results = [f.result() for f in futures]
            total = sum(segment_results)
            
    except Exception as e:
        logger.error(f"Error during count: {e}")
        raise
        
    elapsed = time.time() - start_time
    rate = total / elapsed if elapsed > 0 else 0
    logger.info(f"Count completed in {elapsed:.2f} seconds. Total items: {total:,} ({rate:.0f} items/sec)")
    
    return total

def mask_sensitive_value(value: str) -> str:
    """Mask sensitive values for logging"""
    if not value:
        return "not set"
    return f"{value[:4]}...{value[-4:]}" if len(value) > 8 else "****"

def bulk_index_documents():
    """Index documents in batches"""
    logger.info("Starting bulk indexing process")
    create_index()
    
    # Ask if user wants to skip counting
    skip_count = input("\nDo you want to skip initial document count? (yes/no): ").lower() in ['y', 'yes']
    
    if skip_count:
        logger.info("Skipping initial document count")
        total_documents = "unknown"
    else:
        logger.info("Counting total documents...")
        total_documents = get_total_count()
    
    # Show configuration and request confirmation
    print("\nScan Results:")
    print(f"Found {total_documents} total documents in DynamoDB")
    print("\nConfiguration:")
    print(f"Elasticsearch Host: {ES_HOST.split('://')[0]}://*****")  # Only show protocol
    print(f"DynamoDB Table: {mask_sensitive_value(DYNAMO_TABLE)}")
    print(f"AWS Region: {mask_sensitive_value(os.getenv('AWS_REGION'))}")
    print(f"Index Name: {mask_sensitive_value(INDEX_NAME)}")
    print(f"Batch Size: {BATCH_SIZE}")
    
    confirmation = input("\nDo you want to proceed with indexing these documents? (yes/no): ")
    if confirmation.lower() not in ['yes', 'y']:
        logger.info("Indexing cancelled by user")
        return
    
    processed = 0
    failed = 0
    
    def process_batch(items):
        nonlocal processed, failed
        batch = []
        for item in items:
            doc = process_document(item)
            batch.extend([
                json.dumps({"index": {"_index": INDEX_NAME, "_id": doc['ecli']}}),
                json.dumps(doc)
            ])
        
        try:
            bulk_data = '\n'.join(batch) + '\n'
            bulk_headers = {
                'Content-Type': 'application/x-ndjson',
                'Authorization': f'ApiKey {ES_API_KEY}'
            }
            response = requests.post(
                f"{ES_HOST}/_bulk",
                data=bulk_data,
                headers=bulk_headers
            )
            response.raise_for_status()
            
            result = response.json()
            if result.get('errors', False):
                for item in result['items']:
                    if item['index'].get('error'):
                        failed += 1
                        logger.error(f"Indexing error: {item['index']['error']}")
            
            processed += len(items)
            logger.info(f"Successfully indexed batch. Processed: {processed}, Failed: {failed}")
            
        except Exception as e:
            logger.error(f"Error indexing batch: {e}")
            failed += len(items)
    
    # Process items with ThreadPoolExecutor
    try:
        scan_kwargs = {
            'TableName': DYNAMO_TABLE,
            'ReturnConsumedCapacity': 'TOTAL'
        }
        
        with ThreadPoolExecutor(max_workers=3) as executor:
            while True:
                # Check metrics every N batches
                if processed % (BATCH_SIZE * 10) == 0:
                    check_cluster_health()
                    get_nodes_stats()
                
                response = table.scan(**scan_kwargs)
                items = response.get('Items', [])
                
                # Process items in chunks
                for i in range(0, len(items), BATCH_SIZE):
                    chunk = items[i:i + BATCH_SIZE]
                    executor.submit(process_batch, chunk)
                    time.sleep(0.1)  # Rate limiting
                
                if 'LastEvaluatedKey' not in response:
                    break
                scan_kwargs['ExclusiveStartKey'] = response['LastEvaluatedKey']
        
        logger.info(f"Indexing complete. Total documents processed: {processed}, Failed: {failed}")
    
    except Exception as e:
        logger.error(f"Fatal error during indexing: {e}")
        raise

# Add this function to check cluster health
def check_cluster_health():
    try:
        response = requests.get(
            f"{ES_HOST}/_cluster/health",
            headers=ES_HEADERS
        )
        health = response.json()
        logger.info(f"Cluster status: {health['status']}, "
                   f"Active shards: {health['active_shards']}, "
                   f"Pending tasks: {health['number_of_pending_tasks']}")
        return health
    except Exception as e:
        logger.error(f"Failed to check cluster health: {mask_sensitive_value(str(e))}")
        return None

# Add this to monitor nodes stats
def get_nodes_stats():
    try:
        response = requests.get(
            f"{ES_HOST}/_nodes/stats/os,jvm,thread_pool",
            headers=ES_HEADERS
        )
        stats = response.json()
        for node_id, node in stats['nodes'].items():
            logger.info(f"Node {mask_sensitive_value(node_id)}")
        return stats
    except Exception as e:
        logger.error(f"Failed to get nodes stats: {mask_sensitive_value(str(e))}")
        return None

if __name__ == "__main__":
    logger.info("Starting reindexing script")
    try:
        bulk_index_documents()
    except Exception as e:
        logger.error(f"Script failed: {e}")
        raise