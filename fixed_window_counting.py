# The fixed window counting algorithm tracks the number of requests within a fixed time window (e.g., one minute, one hour).
# Requests exceeding a predefined threshold within the window are rejected or delayed until the window resets.
# This algorithm provides a straightforward way to limit the rate of requests over short periods, but it may not handle bursts of traffic well.

# 1. Boundary Burst Problem (Biggest Issue)

# The biggest problem is burst traffic at window boundaries.

# Example configuration:

# limit = 10 requests
# window = 5 seconds

# Timeline:

# Time →
# 0s                    5s                    10s
# |---------------------|---------------------|

# Scenario:

# 4.99s → 10 requests
# 5.01s → 10 requests

# So effectively:

# 20 requests within ~0.02 seconds

# Even though the system is supposed to allow:

# 10 requests per 5 seconds

# This creates a traffic spike.



import time
import threading
import logging

from fastapi import FastAPI
from fastapi.responses import JSONResponse


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s.%(msecs)03d | %(message)s",
    datefmt="%H:%M:%S"
)


class FixedWindowCounter:

    def __init__(self, limit: int, window_size: int):
        self.limit = limit                # max requests per window
        self.window_size = window_size    # window duration in seconds
        self.current_window = int(time.time())
        self.request_count = 0
        self.lock = threading.Lock()

    def allow_request(self):

        with self.lock:

            now = int(time.time())

            # check if new window started
            if now - self.current_window >= self.window_size:
                logging.info(
                    f"Window reset | old_count={self.request_count}"
                )

                self.current_window = now
                self.request_count = 0

            self.request_count += 1

            logging.info(
                f"Request count={self.request_count} | window={self.current_window}"
            )

            if self.request_count <= self.limit:
                logging.info("Request allowed")
                return True

            logging.info("Request rejected")
            return False


app = FastAPI()

# Example: max 10 requests per second
limiter = FixedWindowCounter(limit=10, window_size=5)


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