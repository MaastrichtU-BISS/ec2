import boto3
import requests
import json
from datetime import datetime
import time
from typing import Dict, Any
import logging
import os
from dotenv import load_dotenv
from concurrent.futures import ThreadPoolExecutor, as_completed
import sqlite3
from pathlib import Path
import traceback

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
INDEX_NAME = "rechtspraak"
BATCH_SIZE = 5000
MAX_WORKERS = 8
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
        'cited_by': 'cited_by',
        'date_decision': 'date_decision',
        'date_publication': 'date_publication',
        'document_type': 'document_type',
        'domain': 'domains',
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
                value = item[dynamo_field]
                
                # Convert sets to lists for JSON serialization
                if isinstance(value, set):
                    value = list(value)
                
                # Handle special cases
                if dynamo_field in ['date_decision', 'date_publication']:
                    doc[es_field] = format_date(value)
                elif dynamo_field in ['domain', 'domains']:
                    # Initialize domains as a list if it doesn't exist
                    if 'domains' not in doc:
                        doc['domains'] = []
                    
                    # Handle different value types
                    if isinstance(value, (list, set)):
                        doc['domains'].extend(list(value))
                    else:
                        doc['domains'].append(value)
                    
                    # Remove duplicates while preserving order
                    doc['domains'] = list(dict.fromkeys(doc['domains']))
                else:
                    doc[es_field] = value
                    
            except Exception as e:
                logger.error(f"Error processing field {dynamo_field}: {str(e)}")
                continue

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
            'ReturnConsumedCapacity': 'TOTAL',
            'FilterExpression': 'ItemType = :data_type',
            'ExpressionAttributeValues': {':data_type': 'DATA'}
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

def verify_index_count():
    """Verify the actual number of documents in the index"""
    try:
        response = requests.get(
            f"{ES_HOST}/{INDEX_NAME}/_count",
            headers=ES_HEADERS
        )
        response.raise_for_status()
        return response.json()['count']
    except Exception as e:
        logger.error(f"Error verifying index count: {mask_sensitive_value(str(e))}")
        return None

def setup_failed_docs_db():
    """Setup SQLite database to track failed documents"""
    try:
        # Create a 'failed_docs' directory if it doesn't exist
        Path('failed_docs').mkdir(exist_ok=True)
        
        db_name = f"failed_docs/failed_{datetime.now().strftime('%Y%m%d_%H%M%S')}.db"
        conn = sqlite3.connect(db_name)
        
        # Enable foreign keys and better error handling
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA journal_mode = WAL")
        
        c = conn.cursor()
        c.execute('''CREATE TABLE IF NOT EXISTS failed_documents
                     (id INTEGER PRIMARY KEY AUTOINCREMENT,
                      ecli TEXT,
                      error_message TEXT,
                      timestamp DATETIME DEFAULT CURRENT_TIMESTAMP,
                      document_data TEXT)''')
        conn.commit()
        logger.info(f"Created failed documents database: {db_name}")
        return conn
    except Exception as e:
        logger.error(f"Failed to setup database: {str(e)}")
        return None

def save_failed_document(conn, ecli, error_message, document_data):
    """Save failed document to SQLite database"""
    if conn is None:
        logger.error("No database connection available")
        return
        
    try:
        c = conn.cursor()
        c.execute('''INSERT INTO failed_documents (ecli, error_message, document_data)
                     VALUES (?, ?, ?)''',
                  (str(ecli), str(error_message), json.dumps(document_data)))
        conn.commit()
    except sqlite3.Error as e:
        logger.error(f"SQLite error saving document {ecli}: {str(e)}")
    except Exception as e:
        logger.error(f"Unexpected error saving document {ecli}: {str(e)}")

def process_batch(items):
    """Process and index a batch of items"""
    batch = []
    batch_size = len(items)
    failed_docs = []  # Store failed documents in memory
    
    for item in items:
        try:
            doc = process_document(item)
            batch.extend([
                json.dumps({"index": {"_index": INDEX_NAME, "_id": doc['ecli']}}),
                json.dumps(doc)
            ])
        except Exception as e:
            failed_docs.append({
                'ecli': item.get('ecli', 'NO_ECLI'),
                'error': str(e),
                'document': item
            })
            continue
    
    if not batch:
        logger.warning("No valid documents in batch to index")
        return 0, batch_size, failed_docs
    
    try:
        bulk_data = '\n'.join(batch) + '\n'
        response = requests.post(
            f"{ES_HOST}/_bulk",
            data=bulk_data,
            headers=ES_HEADERS
        )
        response.raise_for_status()
        
        result = response.json()
        success_count = 0
        
        if result.get('errors', False):
            for i, item in enumerate(result['items']):
                if item['index'].get('error'):
                    # Get the original document that failed
                    original_doc = json.loads(batch[i*2 + 1])
                    failed_docs.append({
                        'ecli': original_doc.get('ecli', 'NO_ECLI'),
                        'error': str(item['index'].get('error')),
                        'document': original_doc
                    })
                else:
                    success_count += 1
        else:
            success_count = len(batch) // 2
        
        actual_count = verify_index_count()
        logger.info(f"Batch results - Successfully indexed: {success_count}, "
                   f"Failed: {len(failed_docs)}, Batch size: {batch_size}, "
                   f"Total documents in index: {actual_count}")
        
        return success_count, len(failed_docs), failed_docs
        
    except Exception as e:
        logger.error(f"Error indexing batch: {str(e)}")
        return 0, batch_size, failed_docs

def bulk_index_documents():
    """Index documents in batches"""
    logger.info("Starting bulk indexing process")
    create_index()
    
    logger.info("\nChecking cluster specifications...")
    check_cluster_specs()
    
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
    print(f"Elasticsearch Host: {ES_HOST.split('://')[0]}://*****")
    print(f"DynamoDB Table: {mask_sensitive_value(DYNAMO_TABLE)}")
    print(f"AWS Region: {mask_sensitive_value(os.getenv('AWS_REGION'))}")
    print(f"Index Name: {mask_sensitive_value(INDEX_NAME)}")
    print(f"Batch Size: {BATCH_SIZE}")
    print(f"Worker Threads: {MAX_WORKERS}")
    
    confirmation = input("\nDo you want to proceed with indexing these documents? (yes/no): ")
    if confirmation.lower() not in ['yes', 'y']:
        logger.info("Indexing cancelled by user")
        return
    
    optimize_index_for_ingestion()
    
    # Create failed_docs directory if it doesn't exist
    Path('failed_docs').mkdir(exist_ok=True)
    failed_docs_file = f"failed_docs/failed_docs_{datetime.now().strftime('%Y%m%d_%H%M%S')}.jsonl"
    
    processed = 0
    failed = 0
    start_time = time.time()
    
    try:
        with open(failed_docs_file, 'a') as f, ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            futures = []
            
            # Submit parallel scan tasks
            for thread_id in range(MAX_WORKERS):
                scan_kwargs = {
                    'TableName': DYNAMO_TABLE,
                    'ReturnConsumedCapacity': 'TOTAL',
                    'Segment': thread_id,
                    'TotalSegments': MAX_WORKERS,
                    'Limit': BATCH_SIZE,
                    'FilterExpression': 'ItemType = :data_type',
                    'ExpressionAttributeValues': {':data_type': 'DATA'}
                }
                futures.append(executor.submit(process_segment, scan_kwargs))
            
            # Process results as they complete
            for future in as_completed(futures):
                try:
                    success_count, failed_docs, seen_eclis = future.result()
                    processed += success_count
                    
                    for doc in failed_docs:
                        f.write(json.dumps(doc) + '\n')
                        failed += 1
                    
                    elapsed_time = time.time() - start_time
                    rate = processed / elapsed_time if elapsed_time > 0 else 0
                    
                    logger.info(f"Progress - Processed: {processed:,d}, Failed: {failed:,d}")
                    logger.info(f"Processing rate: {rate:.2f} docs/second")
                    logger.info(f"Elapsed time: {elapsed_time/3600:.2f} hours")
                    
                    if processed % (BATCH_SIZE * 10) == 0:
                        check_cluster_health()
                        actual_count = verify_index_count()
                        logger.info(f"Documents in index: {actual_count:,d}")
                        
                except Exception as e:
                    logger.error(f"Worker thread failed: {str(e)}")
                    
    except Exception as e:
        logger.error(f"Bulk indexing failed: {str(e)}")
        raise
    finally:
        restore_index_settings()
        final_count = verify_index_count()
        logger.info(f"\nIndexing complete:")
        logger.info(f"Total processed: {processed:,d}")
        logger.info(f"Failed: {failed:,d}")
        logger.info(f"Documents in index: {final_count:,d}")
        logger.info(f"Total runtime: {(time.time() - start_time)/3600:.2f} hours")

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

def optimize_index_for_ingestion():
    """Configure index for optimal bulk ingestion"""
    logger.info("Optimizing index settings for bulk ingestion")
    try:
        settings = {
            "index": {
                "refresh_interval": "120s",
                "number_of_replicas": 0,
                "translog.durability": "async",
                "translog.sync_interval": "120s",
                "translog.flush_threshold_size": "512MB",
                "unassigned.node_left.delayed_timeout": "0",
                "max_result_window": "10000"
            }
        }
        
        # First, update basic settings
        response = requests.put(
            f"{ES_HOST}/{INDEX_NAME}/_settings",
            json=settings,
            headers=ES_HEADERS
        )
        response.raise_for_status()
        
        # Then, update cluster settings temporarily
        cluster_settings = {
            "persistent": {
                "indices.recovery.max_bytes_per_sec": "1gb",
                "cluster.routing.allocation.node_concurrent_recoveries": 8,
                "cluster.routing.allocation.cluster_concurrent_rebalance": 8
            }
        }
        response = requests.put(
            f"{ES_HOST}/_cluster/settings",
            json=cluster_settings,
            headers=ES_HEADERS
        )
        response.raise_for_status()
        logger.info("Successfully optimized index and cluster settings")
    except Exception as e:
        logger.error(f"Failed to optimize index: {str(e)}")

def restore_index_settings():
    """Restore index settings to normal operation values"""
    logger.info("Restoring index settings to normal values")
    try:
        settings = {
            "index": {
                "refresh_interval": "1s",
                "number_of_replicas": 1,
                "translog.durability": "request",
                "translog.sync_interval": "5s",
                "translog.flush_threshold_size": "256mb"
            }
        }
        
        response = requests.put(
            f"{ES_HOST}/{INDEX_NAME}/_settings",
            json=settings,
            headers=ES_HEADERS
        )
        response.raise_for_status()
        logger.info("Successfully restored index settings")
    except Exception as e:
        logger.error(f"Failed to restore index settings: {str(e)}")

# Add this function to reindex.py
def check_cluster_specs():
    """Check Elasticsearch cluster specifications"""
    try:
        # Get node stats
        response = requests.get(
            f"{ES_HOST}/_nodes/stats/os,process,jvm,fs",
            headers=ES_HEADERS
        )
        response.raise_for_status()
        stats = response.json()
        
        for node_id, node in stats['nodes'].items():
            logger.info(f"\nNode {mask_sensitive_value(node_id)} specs:")
            
            # CPU info (if available)
            if 'os' in node and 'cpu' in node['os']:
                logger.info(f"CPU percent: {node['os']['cpu'].get('percent', 'N/A')}%")
            
            # Memory info
            if 'os' in node and 'mem' in node['os']:
                mem = node['os']['mem']
                free_mem_gb = mem.get('free_in_bytes', 0) / (1024**3)
                total_mem_gb = mem.get('total_in_bytes', 0) / (1024**3)
                logger.info(f"Memory: {free_mem_gb:.2f}GB free of {total_mem_gb:.2f}GB total")
            
            # JVM info
            if 'jvm' in node and 'mem' in node['jvm']:
                heap = node['jvm']['mem']
                heap_used_gb = heap.get('heap_used_in_bytes', 0) / (1024**3)
                heap_max_gb = heap.get('heap_max_in_bytes', 0) / (1024**3)
                logger.info(f"JVM Heap: {heap_used_gb:.2f}GB used of {heap_max_gb:.2f}GB max")
            
            # Disk info
            if 'fs' in node and 'total' in node['fs']:
                fs = node['fs']['total']
                free_disk_gb = fs.get('free_in_bytes', 0) / (1024**3)
                total_disk_gb = fs.get('total_in_bytes', 0) / (1024**3)
                logger.info(f"Disk: {free_disk_gb:.2f}GB free of {total_disk_gb:.2f}GB total")
        
        return stats
    except Exception as e:
        logger.error(f"Failed to get cluster specs: {str(e)}")
        return None

def process_segment(scan_kwargs):
    processed = 0
    failed_docs = []
    batch = []
    seen_eclis = set()  # Track unique ECLIs in this segment
    
    try:
        while True:  # Continue until all items in segment are processed
            scan_response = table.scan(**scan_kwargs)
            if not scan_response.get('Items'):
                logger.error(f"Scan response returned no items for segment {scan_kwargs['Segment']}")
                break

            for item in scan_response.get('Items', []):
                ecli = item.get('ecli')
                if ecli in seen_eclis:
                    logger.warning(f"Duplicate ECLI {ecli} found in segment {scan_kwargs['Segment']}")
                else:
                    seen_eclis.add(ecli)
                
                batch.append(item)
                
                if len(batch) >= BATCH_SIZE:
                    success_count, failed_count, failed = process_batch(batch)
                    processed += success_count
                    failed_docs.extend(failed)
                    batch = []
                    
                    # Log progress
                    logger.info(f"Segment {scan_kwargs['Segment']} progress: {processed:,d} documents processed")

            # Process any remaining items in the batch
            if batch:
                success_count, failed_count, failed = process_batch(batch)
                processed += success_count
                failed_docs.extend(failed)
                batch = []

            # Check if there are more items to scan
            if 'LastEvaluatedKey' not in scan_response:
                break
            scan_kwargs['ExclusiveStartKey'] = scan_response['LastEvaluatedKey']
        
        logger.info(f"Segment {scan_kwargs['Segment']} processed {processed:,d} documents, saw {len(seen_eclis):,d} unique ECLIs")
    
    except Exception as e:
        logger.error(f"Error processing segment: {str(e)}")
        logger.error(traceback.format_exc())
        input("\nPress Enter to continue after segment processing failure...")
    
    return processed, failed_docs, len(seen_eclis)

if __name__ == "__main__":
    logger.info("Starting reindexing script")
    try:
        bulk_index_documents()
    except Exception as e:
        logger.error(f"Script failed: {e}")
        raise
