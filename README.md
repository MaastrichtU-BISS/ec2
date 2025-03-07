# Legal Document Indexing System

A collection of Python scripts for managing, indexing, and fetching legal documents between DynamoDB and Elasticsearch.

## Scripts Overview

### [reindex.py](reindex.py)

Main script for indexing documents from DynamoDB to Elasticsearch. Features include:

- Parallel processing with configurable worker threads
- Optimized bulk indexing with automatic cluster optimization
- Comprehensive error handling and logging
- Failed document tracking in SQLite database
- Cluster health monitoring

Key components:

- Document processing: [View Code](reindex.py#L94-L159)
- Bulk indexing: [View Code](reindex.py#L368-L464)
- Cluster optimization: [View Code](reindex.py#L497-L538)

**Environment Variables Required:**

```env
ES_HOST=your_elasticsearch_host
ES_API_KEY=your_api_key
AWS_ACCESS_KEY_ID=your_aws_key
AWS_SECRET_ACCESS_KEY=your_aws_secret
AWS_REGION=your_aws_region
DYNAMO_TABLE=your_table_name
DYNAMO_ENDPOINT=your_dynamo_endpoint
```

#### Logging

- Log files are stored in the `logs/` directory with timestamps
- Failed documents are stored in `failed_docs/` directory
- Each run creates a new log file with format: `reindex_YYYYMMDD_HHMMSS.log`

#### Error Handling

- Failed documents are logged to SQLite database in `failed_docs/`
- Comprehensive error logging in log files
- Retry mechanism for API calls with exponential backoff
- Rate limiting protection

#### Performance Configuration

- Batch size: 5000 documents
- Max workers: 8 threads (configurable)
- Configurable scroll timeout: 5m
- Rate limiting protection with exponential backoff
- Optimized index settings during bulk operations:
  - Refresh interval: 120s
  - No replicas during indexing
  - Async translog
  - Increased recovery speed

### [fetcher.py](fetcher.py)

Script for exporting data from OpenSearch/Elasticsearch using scroll API. Features:

- Resumable exports with scroll ID tracking
- Multi-threaded batch processing
- Rate limiting protection
- Progress tracking

Key components:

- Scroll implementation: [View Code](fetcher.py#L28-L34)
- Batch processing: [View Code](fetcher.py#L80-L130)

**Environment Variables Required:**

```env
OPENSEARCH_ENDPOINT=your_opensearch_endpoint
ES_API_KEY=your_api_key
INDEX_NAME=your_index_name
```

### [count-db.py](count-db.py)

Script for counting unique ECLIs in DynamoDB. Features:

- Efficient scanning with projection expressions
- Progress tracking
- Memory-efficient unique ECLI tracking

Key implementation: [View Code](count-db.py#L36-L55)

**Environment Variables Required:**

```env
ES_HOST=your_elasticsearch_host
ES_API_KEY=your_api_key
AWS_ACCESS_KEY_ID=your_aws_key
AWS_SECRET_ACCESS_KEY=your_aws_secret
AWS_REGION=your_aws_region
DYNAMO_TABLE=your_table_name
DYNAMO_ENDPOINT=your_dynamo_endpoint
```

### [counter.py](counter.py)

Simple script for counting unique IDs in a dataset JSON file. Features:

- Memory-efficient processing using sets
- Progress reporting every 100,000 documents
- Basic error handling

Implementation: [View Code](counter.py#L1-L16)

**Usage:**

```bash
python counter.py
```

## Setup

1. Install dependencies:

```bash
pip install -r requirements.txt
```

2. Create a `.env` file with the required environment variables (see above)

3. Ensure you have the `mappings.json` file in your root directory for Elasticsearch mapping configuration

## Directory Structure

```
.
├── reindex.py          # Main indexing script
├── fetcher.py          # Data export script
├── count-db.py         # DynamoDB counter
├── counter.py          # Dataset counter
├── mappings.json       # Elasticsearch mappings
├── requirements.txt    # Python dependencies
├── logs/               # Log files directory
└── failed_docs/        # Failed documents storage
```
