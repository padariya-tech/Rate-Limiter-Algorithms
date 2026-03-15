# The sliding window log algorithm maintains a log of timestamps for each request received.
# Requests older than a predefined time interval are removed from the log, and new requests are added.
# The rate of requests is calculated based on the number of requests within the sliding window.
# This algorithm allows for more precise rate limiting and better handling of bursts of traffic compared to fixed window counting.

import time
import threading
import logging
from collections import deque

from fastapi import FastAPI
from fastapi.responses import JSONResponse


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s.%(msecs)03d | %(message)s",
    datefmt="%H:%M:%S"
)


class SlidingWindowLimiter:

    def __init__(self, limit: int, window_size: int):
        self.limit = limit
        self.window_size = window_size
        self.requests = deque()   # stores timestamps
        self.lock = threading.Lock()

    def allow_request(self):

        with self.lock:

            now = time.time()

            # remove expired timestamps
            while self.requests and now - self.requests[0] > self.window_size:
                expired = self.requests.popleft()
                logging.info(f"Removed expired request {expired}")

            logging.info(f"Current window size={len(self.requests)}")

            if len(self.requests) < self.limit:
                self.requests.append(now)

                logging.info(
                    f"Request allowed | stored timestamps={len(self.requests)}"
                )

                return True

            logging.info("Request rejected | window full")
            return False


app = FastAPI()

# Example: max 10 requests in last 5 seconds
limiter = SlidingWindowLimiter(limit=10, window_size=5)


@app.middleware("http")
async def rate_limit_middleware(request, call_next):

    logging.info("Incoming request")

    if not limiter.allow_request():
        return JSONResponse(
            status_code=429,
            content={"error": "Too Many Requests"}
        )

    response = await call_next(request)
    return response


@app.get("/")
def home():
    return {"message": "Request Accepted"}


@app.get("/data")
def get_data():
    return {"data": "sample response"}