import os
import time
from statistics import median
from dotenv import load_dotenv
from azure.cosmos import CosmosClient

load_dotenv()

client = CosmosClient(os.environ["COSMOS_ENDPOINT"], credential=os.environ["COSMOS_KEY"])
container = client.get_database_client("ElectronicsDB").get_container_client("products")

test_id = "ODD-5990"
test_pid = "5990"

def last_charge():
    return float(container.client_connection.last_response_headers["x-ms-request-charge"])

# point read: id + partition key, no query engine
def point_read():
    container.read_item(item=test_id, partition_key=test_pid)
    return last_charge(), 1

# Runs a query and adds up the RU charge of every page
def run_query(query, params, **options):
    total_ru, count = 0.0, 0
    for page in container.query_items(query=query, parameters=params, **options).by_page():
        count += len(list(page))
        total_ru += last_charge()
    return total_ru, count

# Projected single-partition query
def single_partition():
    return run_query(
        "SELECT c.id, c.category, c.primary_metric " \
        "FROM c " \
        "WHERE c.product_id = @pid",
        [{"name": "@pid", "value": test_pid}],
        partition_key=test_pid
    )

# cross-partition query on secondary_metric
def cross_partition():
    return run_query(
        "SELECT c.product_id, c.secondary_metric " \
        "FROM c " \
        "WHERE c.secondary_metric <= @sat",
        [{"name": "@sat", "value":2}],
        enable_cross_partition_query=True
    )

# Run each test 3 times and report the median
tests = [("(a) point read", point_read),
         ("(b) projected single-partition", single_partition),
         ("(c) cross-partition secondary_metric <= 2", cross_partition)]

for name, test in tests:
    rus, times = [], []
    for _ in range(3):
        start = time.perf_counter()
        ru, count = test()
        times.append((time.perf_counter() - start) * 1000)
        rus.append(ru)
    print(f"{name}: median {median(rus):.2f} RU, median {median(times):.1f} ms, "
          f"{count} docs returned, runs {[round(r, 2) for r in rus]}")