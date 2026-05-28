import time
import urllib.request
import urllib.error
from concurrent.futures import ThreadPoolExecutor, as_completed
import threading

# ==============================================================================
# CONFIGURATION OPTIONS
# ==============================================================================
TARGET_URL = "https://aivoa.ai/"  # Replace with your technical target URL
CONCURRENT_USERS = 10                      # Number of simultaneous worker threads
TOTAL_REQUESTS = 50                        # Total number of HTTP requests to send
TIMEOUT_SECONDS = 10                         # Request timeout limit in seconds
# ==============================================================================

# Thread-safe metrics aggregator
class MetricsTracker:
    def __init__(self):
        self.lock = threading.Lock()
        self.successful_requests = 0
        self.failed_requests = 0
        self.latencies = []
        self.status_codes = {}
        self.exceptions = {}

    def record_success(self, latency, status_code):
        with self.lock:
            self.successful_requests += 1
            self.latencies.append(latency)
            self.status_codes[status_code] = self.status_codes.get(status_code, 0) + 1

    def record_failure(self, latency=None, status_code=None, exception_name=None):
        with self.lock:
            self.failed_requests += 1
            if latency is not None:
                self.latencies.append(latency)
            if status_code is not None:
                self.status_codes[status_code] = self.status_codes.get(status_code, 0) + 1
            if exception_name is not None:
                self.exceptions[exception_name] = self.exceptions.get(exception_name, 0) + 1

def send_single_request(url, timeout, tracker):
    start_time = time.perf_counter()
    req = urllib.request.Request(
        url, 
        headers={"User-Agent": "Mozilla/5.0 AntigravityLoadTester/1.0"}
    )
    
    try:
        with urllib.request.urlopen(req, timeout=timeout) as response:
            status = response.status
            # Read response body to ensure complete transmission
            response.read()
            latency = (time.perf_counter() - start_time) * 1000  # Convert to ms
            tracker.record_success(latency, status)
            
    except urllib.error.HTTPError as e:
        latency = (time.perf_counter() - start_time) * 1000
        tracker.record_failure(latency=latency, status_code=e.code)
        
    except urllib.error.URLError as e:
        # e.reason can be socket.timeout or connection refused
        exception_name = type(e.reason).__name__ if isinstance(e.reason, Exception) else str(e.reason)
        tracker.record_failure(exception_name=f"URLError: {exception_name}")
        
    except Exception as e:
        tracker.record_failure(exception_name=type(e).__name__)

def run_load_test():
    tracker = MetricsTracker()
    
    print("=" * 80)
    print("                      MULTITHREADED LOAD TESTER")
    print("=" * 80)
    print(f"Target URL:         {TARGET_URL}")
    print(f"Concurrent Users:   {CONCURRENT_USERS} (Threads)")
    print(f"Total Requests:     {TOTAL_REQUESTS}")
    print(f"Timeout Duration:   {TIMEOUT_SECONDS}s")
    print("-" * 80)
    print("Executing load test... Please wait...")
    
    global_start_time = time.perf_counter()
    
    # Execute requests concurrently using ThreadPoolExecutor
    with ThreadPoolExecutor(max_workers=CONCURRENT_USERS) as executor:
        futures = [
            executor.submit(send_single_request, TARGET_URL, TIMEOUT_SECONDS, tracker)
            for _ in range(TOTAL_REQUESTS)
        ]
        # Wait for all futures to complete
        for _ in as_completed(futures):
            pass
            
    global_end_time = time.perf_counter()
    total_execution_time = global_end_time - global_start_time
    
    # Calculate performance metrics
    total_completed = tracker.successful_requests + tracker.failed_requests
    throughput = total_completed / total_execution_time if total_execution_time > 0 else 0
    
    avg_latency = (
        sum(tracker.latencies) / len(tracker.latencies)
        if tracker.latencies else 0.0
    )
    
    error_rate = (
        (tracker.failed_requests / total_completed) * 100
        if total_completed > 0 else 0.0
    )
    
    # Terminal UI Dashboard Output
    print("\n" + "=" * 80)
    print("                                PERFORMANCE RESULTS")
    print("=" * 80)
    print(f"  Total Execution Time:      {total_execution_time:.3f} seconds")
    print(f"  Throughput (RPS):          {throughput:.2f} req/sec")
    print(f"  Average Latency:           {avg_latency:.2f} ms")
    print(f"  Successful Requests:       {tracker.successful_requests}")
    print(f"  Failed Requests:           {tracker.failed_requests}")
    print(f"  Overall Error Rate:        {error_rate:.2f}%")
    print("-" * 80)
    
    if tracker.status_codes:
        print("  HTTP Status Code Breakdowns:")
        for code, count in sorted(tracker.status_codes.items()):
            status_desc = "OK" if 200 <= code < 300 else "Error/Redirect"
            print(f"    - HTTP {code} ({status_desc}): {count} occurrence(s)")
            
    if tracker.exceptions:
        print("\n  Client-Side Exception Breakdowns:")
        for exc_name, count in sorted(tracker.exceptions.items()):
            print(f"    - {exc_name}: {count} occurrence(s)")
            
    print("=" * 80)

if __name__ == "__main__":
    run_load_test()
