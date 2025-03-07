import boto3, os
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv()


# Initialize DynamoDB client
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

# Scan the table and get all ECLIs
ecli_set = set()
total_scanned = 0
scan_kwargs = {
    'ProjectionExpression': 'ecli'
}

while True:
    response = table.scan(**scan_kwargs)
    for item in response.get('Items', []):
        ecli_set.add(item['ecli'])
    total_scanned += len(response.get('Items', []))
    print(f"Scanned {total_scanned} items, found {len(ecli_set)} unique ECLIs")

    if 'LastEvaluatedKey' not in response:
        break
    scan_kwargs['ExclusiveStartKey'] = response['LastEvaluatedKey']

# Print the number of unique ECLIs
print(f"Total unique ECLIs: {len(ecli_set)}")
