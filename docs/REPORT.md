# CrawlX — Project Report

**Course:** Parallel & Distributed Computing
**Project:** CrawlX — Parallel Web Crawler & Intelligent Search Engine

## 1. Problem

A web crawler spends most of its time **waiting for the network**. A sequential crawler that fetches 240 pages with about 60 ms of latency each needs at least 240 × 60 ms ≈ 14.4 s, while the CPU sits idle. CrawlX splits the crawl among many independent workers so that those waits overlap. It then stores and indexes the pages so they can be searched.

## 2. System design

### 2.1 Components

1. **URL frontier** (`frontier.py`): the shared pool of URLs waiting to be crawled.
2. **Workers** (`engine.py`): each worker repeatedly takes a URL, fetches it, parses it, reports the new links and stores the page.
3. **Storage writer** (`storage.py`): a single thread that writes batches into SQLite and the FTS5 index.
4. **Search engine** (`search.py`): BM25 relevance from FTS5 combined with PageRank computed from the link graph.
5. **Web application** (`web/`): starts crawls, monitors them live, runs searches and benchmarks.

### 2.2 Execution modes

| Mode | Parallelism | Communication |
|---|---|---|
| sequential | none (the baseline T(1)) | — |
| threads | N threads in one process; Python releases the GIL while waiting on sockets | shared memory guarded by a lock and a condition variable |
| processes | N OS processes, which can parse on separate cores | **message passing**: a coordinator sends tasks on per-worker queues and collects results on one result queue |

## 3. PDC concepts

### 3.1 Task distribution (data partitioning)
Each URL goes to partition `crc32(host) mod P`. All URLs of one host land in the same partition, so with **static** distribution a single worker owns each host. That worker can then enforce politeness for its hosts without coordinating with anyone. CRC32 is used rather than Python's `hash()` because it gives the same result in every process.

### 3.2 Load balancing
* **Static:** worker *i* only takes work from partition *i*. This is cheap, but how balanced it is depends on the hash. Several large hosts can map to one partition while other partitions stay empty.
* **Dynamic (work stealing):** when a worker's own partition has nothing ready, it takes work from the *fullest* other partition (`Frontier._try_pop`). Stolen tasks are counted per worker and shown on the dashboard.

### 3.3 Synchronization
* **Mutual exclusion:** one lock protects the frontier, covering the queues, the dedup set, politeness state and counters.
* **Condition variable:** idle workers `wait()` instead of spinning. `add_links()` and `task_done()` call `notify_all()`.
* **Double-checked locking:** each host's robots.txt is downloaded only once, even when many threads ask for it at the same moment (`RobotsCache`).
* **Single writer / producer–consumer:** SQLite allows one writer at a time, so workers never write to the database. They push records onto a bounded queue, and one writer thread commits them in batches of 64 or every 0.5 s.
* **Ordering rule:** a worker adds a page's links *before* calling `task_done()`. Otherwise another worker could see an empty frontier with nothing in flight and wrongly decide the crawl is over.

### 3.4 Termination detection
The crawl ends only when **all partitions are empty and no task is in flight**, or when the page budget is used and nothing is in flight. An empty queue alone is not enough, because a page that is still being fetched may add new URLs. `test_termination_waits_for_in_flight_tasks` checks exactly this case.

### 3.5 Politeness as a constraint
Each host has a minimum delay between request starts and a cap on parallel requests. This limits parallelism: with *H* hosts and at most *k* requests per host, no more than *H·k* workers can be useful.

### 3.6 Backpressure and fault tolerance
* The frontier has a maximum size, and the storage queue is bounded, so fast producers block instead of using unbounded memory.
* Network errors, HTTP errors, robots.txt refusals and malformed HTML become error records instead of crashing a worker.
* In process mode, the coordinator detects a worker process that has died, fails its outstanding tasks and carries on with the remaining workers.

## 4. Search engine

* **Indexing:** the FTS5 virtual table covers title, description, headings, text and url, using the Porter stemmer. Triggers keep it in sync with the `pages` table, including re-crawls.
* **Relevance:** BM25 with column weights title 10, headings 5, description 4, url 3, body 1.
* **Authority:** PageRank by power iteration (damping 0.85), with dangling-node mass spread evenly.
* **Final score:** `bm25 × (1 + 0.35 · ln(1 + PR · N))`. The query requires all words first and falls back to any word if nothing matches. It supports prefix terms, quoted phrases and `site:host`.

## 5. Experiments

**Setup:** 4-core Linux container, Python 3.13. Target: 6 local demo websites with 60 ± 15 ms latency, where site 0 is 3× bigger than the others. Each run crawls 240 pages with depth limit 6, no delay, and at most 8 parallel requests per host. Every run uses a fresh database, so storage time is included. Raw data is in `results/benchmark.json`, and charts are in `results/charts/`.

The sequential baseline was T(1) = 14.72 s (16.3 pages/s).

| Series | p | Time (s) | Pages/s | Speedup | Efficiency | Karp–Flatt e | Imbalance | Steals |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| threads/static | 2 | 7.36 | 32.6 | 2.00 | 1.00 | 0.000 | 1.01 | 0 |
| threads/static | 4 | 5.66 | 42.4 | 2.60 | 0.65 | 0.179 | 1.53 | 0 |
| threads/static | 8 | 4.36 | 55.0 | 3.38 | 0.42 | 0.196 | 2.23 | 0 |
| threads/static | 16 | 4.30 | 55.8 | 3.42 | 0.21 | 0.245 | 4.60 | 0 |
| threads/dynamic | 2 | 7.45 | 32.2 | 1.98 | 0.99 | 0.012 | 1.01 | 0 |
| threads/dynamic | 4 | 4.27 | 56.2 | 3.45 | 0.86 | 0.053 | 1.15 | 69 |
| threads/dynamic | 8 | 2.80 | 85.7 | 5.26 | 0.66 | 0.075 | 1.17 | 100 |
| threads/dynamic | 16 | 1.40 | 172.0 | **10.55** | 0.66 | 0.035 | 1.27 | 173 |
| processes/static | 2 | 7.60 | 31.6 | 1.94 | 0.97 | 0.033 | 1.00 | 0 |
| processes/static | 4 | 5.95 | 40.3 | 2.48 | 0.62 | 0.205 | 1.53 | 0 |
| processes/static | 8 | 4.71 | 51.0 | 3.13 | 0.39 | 0.223 | 2.20 | 0 |
| processes/static | 16 | 5.00 | 48.0 | 2.95 | 0.18 | 0.295 | 4.47 | 0 |
| processes/dynamic | 2 | 7.57 | 31.7 | 1.94 | 0.97 | 0.029 | 1.00 | 0 |
| processes/dynamic | 4 | 4.67 | 51.4 | 3.15 | 0.79 | 0.089 | 1.18 | 59 |
| processes/dynamic | 8 | 3.21 | 74.7 | 4.58 | 0.57 | 0.106 | 1.17 | 103 |
| processes/dynamic | 16 | 2.02 | 118.6 | 7.28 | 0.46 | 0.080 | 1.20 | 180 |

Serial fractions estimated with Karp–Flatt, and the Amdahl limits 1/f that follow:

| Series | f | Amdahl limit |
|---|---:|---:|
| threads/static | 0.155 | 6.5× |
| threads/dynamic | 0.043 | 23.0× |
| processes/static | 0.189 | 5.3× |
| processes/dynamic | 0.076 | 13.1× |

![speedup](results/charts/speedup.png)
![efficiency](results/charts/efficiency.png)
![imbalance](results/charts/imbalance.png)

## 6. Analysis

1. **Close to linear at p = 2.** All series reach about 2× speedup (efficiency about 1.0). The work is almost perfectly parallel because time goes into waiting for the network, not into shared resources.
2. **More workers than cores still helps.** Dynamic threads reach 10.55× on only 4 cores. While one thread waits for a reply, others run, so for I/O-bound work the useful number of workers depends on latency, not on core count.
3. **Load imbalance limits static partitioning.** The static series flattens at about 3.4×. With only 6 hosts, at most 6 of 16 partitions ever have work, and the large site (3× more pages) loads its owner the most. The imbalance metric (max/mean pages per worker) rises to 4.6 at p = 16. Its Karp–Flatt value *grows* with p (0.18 → 0.25), which means the overhead comes from imbalance rather than from a fixed serial part.
4. **Work stealing fixes this.** Dynamic balancing keeps imbalance at 1.15–1.27 and efficiency at 0.66–0.86, and its serial fraction stays low and roughly flat (about 0.04–0.08). The remaining overhead is the frontier lock, the single storage writer and politeness waits.
5. **Processes vs threads.** For this I/O-bound load, processes are slower (7.28× vs 10.55× at p = 16). Each process takes about 0.1–0.5 s to start (spawn), every task and result is pickled and passed through queues, and a single coordinator thread serves all workers. Processes pay off when parsing is CPU-heavy, for example on large pages, because they avoid Python's GIL.
6. **Amdahl's law.** Using the measured f, dynamic threads cannot go beyond about 23× however many workers are added. The real ceiling is lower still, set by politeness (*H · k* = 6 · 8 = 48 parallel requests) and by the size of the site.

## 7. Conclusion

CrawlX shows that parallelism turns a latency-bound crawl into a throughput-bound one, reaching **10.5× speedup with 16 workers on 4 cores**. It also shows that **how work is distributed matters as much as how many workers there are**: identical workers with static hash partitioning stop at 3.4×, while dynamic work stealing keeps scaling. Synchronization (locks, condition variables, a single writer, correct termination detection) keeps the parallel crawl correct. The tests check that every mode crawls exactly the same number of pages and stores all of them.

## 8. Reproduce

```bash
pip install -r requirements-dev.txt
python -m crawlx benchmark --modes threads processes -w 1 2 4 8 16 --out docs/results
python -m pytest -q
```

Results vary with the machine, but the shape of the curves stays the same.
