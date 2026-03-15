# The leaky bucket algorithm models a bucket with a leaky hole, where requests are added at a constant rate and leak out at a controlled rate.
# Incoming requests are added to the bucket, and if the bucket exceeds a certain capacity, excess requests are either delayed or rejected.
# This algorithm provides a way to enforce a maximum request rate while allowing some burstiness in traffic.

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


class LeakyBucket:

    def __init__(self, capacity: int, leak_rate: float):
        self.capacity = capacity          # max queue size
        self.leak_rate = leak_rate        # requests processed per second
        self.water = 0                    # current requests in bucket
        self.last_check = time.time()
        self.lock = threading.Lock()

    def allow_request(self):

        with self.lock:

            now = time.time()
            elapsed = now - self.last_check

            leaked = elapsed * self.leak_rate
            old_water = self.water

            # leak water
            self.water = max(0, self.water - leaked)
            self.last_check = now

            logging.info(
                f"Leak: -{leaked:.2f} | before={old_water:.2f} after={self.water:.2f}"
            )

            if self.water < self.capacity:
                self.water += 1

                logging.info(
                    f"Request accepted | bucket level={self.water:.2f}"
                )

                return True

            logging.info(
                f"Bucket full | request rejected | level={self.water:.2f}"
            )

            return False


app = FastAPI()

bucket = LeakyBucket(capacity=10, leak_rate=5)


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