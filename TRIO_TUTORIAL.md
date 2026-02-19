# Trio Async Programming Tutorial

This tutorial explains the concepts behind the `trio_pipeline.py` project. It is organized by idea, not by line of code. Read it after skimming the script so the examples feel concrete.

---

## Introduction: What Problem Does Async Solve?

In a normal Python program, when you call a function that waits for something—a network response, a timer, disk I/O—the whole program sits there until that call returns. Only one thing happens at a time. If you need to wait for five slow operations, you wait for the first to finish, then the second, and so on. The total time is the sum of all the waits.

**Analogy:** Imagine a kitchen with one chef. If the chef must stand at the oven until the timer goes off, they cannot chop vegetables at the same time. The only way to get more done is to have the chef switch tasks: start the timer, chop while waiting, check the oven when the timer rings. Async programming is like that: one “chef” (the event loop) runs many logical tasks. When one task hits a wait (e.g. `await trio.sleep(1)`), the runtime pauses that task and runs others. When the wait is over, it can resume the first task. So you get the effect of many things happening “at once” without multiple threads.

The pipeline in this project does exactly that: it “fetches” several records concurrently (each fetch is a simulated delay), passes them through a channel, and processes them concurrently. One thread, many logical tasks.

---

## Concept 1 – async/await

**What is a coroutine?**  
An `async def` function is a coroutine function. When you *call* it, you get a **coroutine object**—a value that represents “this computation, not yet run.” No code inside the function runs until something *drives* that coroutine. The way you drive it is to **await** it (from inside another async function) or to hand it to Trio (e.g. `nursery.start_soon(coro)` or `trio.run(coro)`).

**What does `await` actually do?**  
When you write `await something`, you are saying: “Run `something` until it finishes or yields. If it yields (e.g. waiting on I/O or sleep), pause *me* and let other tasks run. When `something` is done, give me its result and resume me.” So `await` is the point where your task voluntarily gives up control so others can run. Without it, you would never yield, and concurrency would not happen.

**What goes wrong without `await`?**  
If you call an async function and never await it (and never pass it to `start_soon` or `trio.run`), the coroutine is never executed. Python will later warn you: “coroutine was never awaited.” So any time you call an async function and care about running it, you must either `await` it (if you’re in an async function) or schedule it (e.g. with `start_soon`).

---

## Concept 2 – Nurseries

**The nursery metaphor**  
In Trio, you don’t “fire and forget” tasks. Every task is started inside a **nursery**: a block of code that is responsible for a set of child tasks. The rule is: when you leave the nursery block, Trio waits for *all* children to finish (or be cancelled). So the nursery is like a supervised playroom: you don’t leave until every child is accounted for. That gives you **structured concurrency**: the lifetime of every task is clearly tied to a block in your code.

**Why not just spawn tasks and leave?**  
If you could spawn a task and walk away, you’d have no guarantee it ever finishes, and errors could get lost. Trio’s design forces you to keep tasks under a nursery so that when the nursery block exits, you know all those tasks are done (or cancelled). That makes reasoning about cleanup and errors much easier.

**Canonical pattern**

```python
async with trio.open_nursery() as nursery:
    nursery.start_soon(some_async_func, arg1, arg2)
    nursery.start_soon(another_func)
# When we get here, both tasks have finished (or been cancelled).
```

**Anti-pattern**  
Calling a coroutine without awaiting or starting it does nothing useful: `some_async_func(arg1)` only creates a coroutine object; it doesn’t run it. You must either `await some_async_func(arg1)` (sequential) or `nursery.start_soon(some_async_func, arg1)` (concurrent).

---

## Concept 3 – Concurrent vs Sequential

If you have five “fetches,” each taking one second:

- **Sequential:** do fetch 1 (1 s), then fetch 2 (1 s), … Total time = 1 + 1 + 1 + 1 + 1 = **5 seconds**.
- **Concurrent:** start all five “at once”; each waits 1 s in parallel. Total time ≈ **1 second** (the maximum of the delays).

A simple timing view:

```
Sequential:
  Fetch1: [====1s====]
  Fetch2:            [====1s====]
  Fetch3:                       [====1s====]
  ...
  Total:  [====================5s====================]

Concurrent:
  Fetch1: [====1s====]
  Fetch2: [====1s====]
  Fetch3: [====1s====]
  ...
  Total:  [====1s====]
```

The pipeline demonstrates this: several `fetch_record` calls run inside a nursery, so their sleeps overlap and total time is roughly one delay (plus processing), not the sum of all delays.

---

## Concept 4 – Memory Channels

**Producer/consumer**  
One group of tasks produces items (e.g. fetched records); another group consumes them (e.g. processes them). They need a way to pass items safely. A **memory channel** is a Trio primitive: one side sends, the other receives. Many tasks can share the same sender or receiver (depending on the API).

**Why not a regular Python list?**  
A list is not designed for concurrent put/get with clear “done” semantics. With a channel, when the sender is closed, receivers know no more items will appear and can exit cleanly. Channels also give you **backpressure**: if the receiver is slow, the sender can block instead of unbounded growth.

**Buffer size: `open_memory_channel(0)` vs `open_memory_channel(5)`**

- **`open_memory_channel(0)`** — No buffer. Each `send()` blocks until a receiver takes the item. Producers cannot get ahead of consumers; you get backpressure.
- **`open_memory_channel(5)`** — Buffer of 5. Senders can put up to 5 items before blocking. Receivers can lag a bit before producers slow down.

In the pipeline we use 0 so that fetch tasks don’t pile up items if the process workers are slow.

---

## Concept 5 – Error Handling

**Structured concurrency and failures**  
If a child task raises an exception that is *not* caught inside that task, the nursery catches it, **cancels all sibling tasks** in that nursery, and then re-raises the exception. So one failing task can bring down the whole nursery unless you handle the error.

**Why cancel siblings?**  
So you don’t leave tasks running in the background when you’ve already decided to abort or handle an error. Trio keeps the rule: when you leave the nursery block, every child is finished (normally or by cancellation).

**Pattern: catch inside the task**  
If you want one failing fetch not to cancel the others, catch the exception *inside* the task that might fail (e.g. in `fetch_and_send`). Then that task returns normally, the nursery stays healthy, and you can skip or log the failed record. In the pipeline we do exactly that for the simulated failure on record 3.

---

## Mental Model Summary

**Trio is like** a single-threaded coordinator: you write async functions and schedule them in nurseries. When one task hits `await` (e.g. sleep or I/O), it yields and others run. Data between task groups flows through channels. If a task raises and you don’t catch it, the nursery cancels its siblings and propagates the error, so you always know who is still running and who has stopped.

---

## What to Try Next

These exercises use only what the tutorial and script already cover; they don’t require new concepts, but they do require understanding the code.

1. **Process in batches of 2**  
   Change the pipeline so that processing happens in batches of two records at a time (e.g. only two process workers, or a cap of two “in flight” at once). Observe how that affects ordering or throughput.

2. **Second deliberate failure**  
   Simulate a failure for another record ID (e.g. 5). Handle both in your `try/except` and confirm you still get the other three (or four) results.

3. **Channel buffer size**  
   Change `open_memory_channel(0)` to `open_memory_channel(5)`. Run the script and, if you add a bit of logging or timing, see how producers can get ahead of consumers.

4. **Time the pipeline**  
   Use `trio.current_time()` or a wall-clock timer before and after `trio.run(pipeline, ...)`. Compare with a version that “fetches” sequentially (e.g. a simple loop that awaits each fetch one by one) to see the speedup.

5. **Slow record**  
   Give one record_id a longer delay (e.g. 0.5 s) and keep others at 0.2 s. Watch the order of printed results; it should reflect completion order, not input order.
