"""Measure sequential updates and concurrent health checks with separate SDK workers."""

import argparse
import asyncio
import json
import math
import sys
import time
import urllib.error
import urllib.request
import uuid
from contextlib import AsyncExitStack

from temporalio import workflow
from temporalio.client import Client
from temporalio.worker import Worker


@workflow.defn
class Counter:
    def __init__(self):
        self.balance = 0
        self.done = False

    @workflow.run
    async def run(self) -> int:
        await workflow.wait_condition(lambda: self.done)
        return self.balance

    @workflow.update
    def credit(self, amount: int) -> int:
        self.balance += amount
        return self.balance

    @workflow.signal
    def finish(self):
        self.done = True

    @workflow.query
    def value(self) -> int:
        return self.balance


async def run_worker(target, queue):
    client = await Client.connect(target)
    async with Worker(client, task_queue=queue, workflows=[Counter]):
        print("ready", flush=True)
        await asyncio.to_thread(sys.stdin.readline)


async def stop_worker(process):
    process.stdin.close()
    try:
        await asyncio.wait_for(process.wait(), timeout=10)
    except TimeoutError:
        process.kill()
        await process.wait()


def health_check(url):
    start = time.perf_counter()
    try:
        with urllib.request.urlopen(url, timeout=15) as response:
            response.read()
            status = response.status
    except urllib.error.HTTPError as error:
        status = error.code
        error.close()
    return (time.perf_counter() - start) * 1000, status


def summary(samples):
    ordered = sorted(samples)
    return {f"p{p}": round(ordered[math.ceil(len(samples) * p / 100) - 1], 2)
            for p in (50, 95, 100)}


async def benchmark(args):
    queue = f"updates-{uuid.uuid4()}"
    client = await Client.connect(args.target)
    async with AsyncExitStack() as stack:
        workers = []
        for _ in range(args.workers):
            worker = await asyncio.create_subprocess_exec(
                sys.executable, "-B", __file__, "--target", args.target, "--worker-queue", queue,
                stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
            )
            stack.push_async_callback(stop_worker, worker)
            workers.append(worker)
        for worker in workers:
            if await asyncio.wait_for(worker.stdout.readline(), 30) != b"ready\n":
                raise RuntimeError("Worker failed to start")

        handle = await client.start_workflow(Counter.run, id=queue, task_queue=queue)
        if await asyncio.wait_for(handle.query(Counter.value), 30) != 0:
            raise RuntimeError("Unexpected initial balance")
        # Let the pollers replenish after the initial Workflow Task.
        await asyncio.sleep(0.5)
        updates, health = [], []

        async def update():
            start = time.perf_counter()
            result = await handle.execute_update(Counter.credit, 1)
            updates.append((time.perf_counter() - start) * 1000)
            return result

        async def probe():
            await asyncio.sleep(0.01)
            health.append(await asyncio.to_thread(health_check, args.health_url))

        for expected in range(1, args.updates + 1):
            calls = [update()]
            if args.health_url:
                calls.append(probe())
            result = await asyncio.wait_for(asyncio.gather(*calls), 30)
            if result[0] != expected:
                raise RuntimeError(f"Expected {expected}, got {result[0]}")
        await handle.signal(Counter.finish)
        balance = await asyncio.wait_for(handle.result(), 30)
        if balance != args.updates:
            raise RuntimeError(f"Unexpected final balance {balance}")
        print(json.dumps({"workers": args.workers, "updates": args.updates,
                          "balance": balance, "update_ms": summary(updates),
                          "health_ms": summary([ms for ms, _ in health]) if health else None,
                          "health_errors": sum(code != 200 for _, code in health)}))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", default="127.0.0.1:7233")
    parser.add_argument("--health-url", help="Optional HTTP readiness URL")
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--updates", type=int, default=20)
    parser.add_argument("--worker-queue", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.workers < 1 or args.updates < 1:
        parser.error("workers and updates must be positive")
    asyncio.run(run_worker(args.target, args.worker_queue) if args.worker_queue else benchmark(args))
