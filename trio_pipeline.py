#!/usr/bin/env python3
"""
Async data-fetching and processing pipeline using Trio.
Demonstrates nurseries, memory channels, and error handling.
"""

import trio

# ─── SECTION 1: Coroutine Definitions ─────────────────────────────────────
# Coroutines are async functions. Calling them returns a coroutine object;
# you must "await" that object to run it. If you don't, you get:
#   RuntimeWarning: coroutine 'fetch_record' was never awaited
# Example of the WRONG way (do not uncomment):
#   fetch_record(1, 0.1)   # Creates coroutine but never runs it; warning at exit.


async def fetch_record(record_id: int, delay: float) -> dict:
    """
    Simulates fetching a remote record after a delay.
    Uses trio.sleep() so other tasks can run; time.sleep() would block the
    entire thread and defeat concurrency.
    """
    await trio.sleep(delay)  # await yields control; other tasks run during the wait
    # Simulate a failure for one record so we can demonstrate error handling.
    if record_id == 3:
        raise ValueError("Simulated fetch failure for record 3")
    return {"id": record_id, "data": f"record-{record_id}"}


async def process_record(record: dict) -> dict:
    """
    Simulates a processing step: transforms the record (e.g. uppercase data).
    """
    processed = {**record, "data": record["data"].upper()}
    await trio.sleep(0.05)  # Simulate a small amount of work
    return processed


# ─── SECTION 2: Memory Channel Setup ───────────────────────────────────────
# start_soon() does not return a value; we cannot get results from a task we
# only "started". Memory channels are Trio's idiom for passing data between
# task groups: producers send(), consumers receive(). open_memory_channel(0)
# means no buffer—send blocks until a receiver takes the item (backpressure).
# open_memory_channel(5) would let up to 5 items sit in the channel.


# ─── SECTION 3: Nursery and Concurrency ───────────────────────────────────
# A nursery is a scope in which child tasks run. You MUST use:
#   async with trio.open_nursery() as nursery:
# Using "with" without "async" is wrong: open_nursery() returns an async
# context manager; "with" (without async) would not await it and would fail.
# Sequential vs concurrent: if we ran 5 fetches of 0.2s each sequentially,
# total time would be 1.0s; concurrently, all sleep in parallel so total ~0.2s.


async def pipeline(record_ids: list[int]) -> list[dict]:
    send_chan, recv_chan = trio.open_memory_channel(0)

    # Shared list for processed results (Trio is single-threaded; one task runs
    # at a time, so list.append from multiple tasks is safe).
    results: list[dict] = []

    # ─── SECTION 4: Error Handling ─────────────────────────────────────────
    # Catching inside the task prevents the exception from escaping. If we let it propagate, the nursery would
    # cancel all sibling tasks (Trio's cancel scope behavior).
    async def fetch_and_send(rid: int) -> None:
        try:
            record = await fetch_record(rid, 0.2)
            await send_chan.send(record)
        except ValueError:
            pass  # Skip failed record; other fetches continue

    async def process_worker() -> None:
        async for record in recv_chan:
            out = await process_record(record)
            results.append(out)

    async def producer() -> None:
        # Sub-nursery: run all fetches concurrently; when they're done, close
        # the send channel so process_worker's async for recv_chan will end.
        async with trio.open_nursery() as fetch_nursery:
            for rid in record_ids:
                fetch_nursery.start_soon(fetch_and_send, rid)
        await send_chan.aclose()

    async with trio.open_nursery() as nursery:
        # start_soon() schedules the coroutine to run concurrently. If we
        # wrote "fetch_and_send(rid)" without start_soon, we'd create a
        # coroutine but never run it; we must either await it (sequential)
        # or start_soon it (concurrent).
        for _ in range(2):
            nursery.start_soon(process_worker)
        nursery.start_soon(producer)

    return results


# ─── SECTION 5: Entry Point ────────────────────────────────────────────────


def main() -> None:
    # trio.run() drives the async event loop until the given coroutine
    # completes; it's the bridge from synchronous Python to async code.
    record_ids = [1, 2, 3, 4, 5]  # Record 3 will simulate a fetch failure.
    results = trio.run(pipeline, record_ids)
    print("Processed results:")
    for r in results:
        print(f"  {r}")


if __name__ == "__main__":
    main()