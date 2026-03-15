# The token bucket algorithm allocates tokens at a fixed rate into a "bucket."
# Each request consumes a token from the bucket, and requests are only allowed if there are sufficient tokens available.
# Unused tokens are stored in the bucket, up to a maximum capacity.
# This algorithm provides a simple and flexible way to control the rate of requests and smooth out bursts of traffic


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


class TokenBucket:

    def __init__(self, capacity: int, refill_rate: float):
        self.capacity = capacity
        self.refill_rate = refill_rate
        self.tokens = capacity
        self.last_refill = time.time()
        self.lock = threading.Lock()

    def allow_request(self) -> bool:

        with self.lock:

            now = time.time()
            elapsed = now - self.last_refill

            refill_tokens = elapsed * self.refill_rate
            old_tokens = self.tokens

            self.tokens = min(self.capacity, self.tokens + refill_tokens)
            self.last_refill = now

            logging.info(
                f"Refill: +{refill_tokens:.2f} tokens | "
                f"before={old_tokens:.2f} after={self.tokens:.2f}"
            )

            if self.tokens >= 1:
                self.tokens -= 1

                logging.info(
                    f"Request allowed | remaining tokens={self.tokens:.2f}"
                )

                return True

            logging.info(
                f"Request rejected | tokens={self.tokens:.2f}"
            )

            return False


app = FastAPI()

bucket = TokenBucket(capacity=10, refill_rate=5)


@app.middleware("http")
async def rate_limit_middleware(request, call_next):

    logging.info("Incoming request")

    if not bucket.allow_request():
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