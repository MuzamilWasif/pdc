# CrawlX — Parallel Web Crawler & Intelligent Search Engine

CrawlX collects pages from many websites at the same time, using independent parallel workers. It extracts each page's title, description, headings, text and links, and stores everything in a SQLite database. A search engine on top ranks pages by **BM25 text relevance combined with PageRank**.

It was built as a **Parallel & Distributed Computing (PDC)** project. Every important concept can be seen, measured and switched on or off from the web dashboard: parallel processing, task distribution, synchronization, load balancing, speedup and performance analysis.

![Dashboard](docs/images/dashboard.png)

## Highlights

| ⚡ Speed race | 🕸️ Link graph |
|---|---|
| ![Race](docs/images/race.png) | ![Graph](docs/images/graph.png) |
| A sequential crawler and a parallel crawler start together on identical websites, and the speedup updates as they run. | A force-directed map of the crawled pages. Size shows PageRank, colour shows the website; you can drag, zoom and click through to pages. |
| **📊 Insights** | **📈 Performance lab** |
| ![Insights](docs/images/insights.png) | ![Performance](docs/images/performance.png) |
| Per-site statistics, response codes, link depth, a fetch-time histogram, top pages and a topic cloud. | Speedup, efficiency, Karp–Flatt and imbalance charts, plus an interactive **Amdahl / Gustafson simulator**. |

## Features

| | |
|---|---|
| **3 execution modes** | `sequential` (baseline), `threads` (overlaps network I/O), `processes` (true multi-core, message passing) |
| **2 load-balancing strategies** | `static` hash partitioning by host vs. `dynamic` work stealing |
| **Polite crawling** | robots.txt, per-host delay, max parallel requests per host, depth and same-site limits |
| **Extraction** | title, meta description, h1–h3, visible text (scripts/styles removed), links + anchor text, redirects |
| **Storage** | SQLite (WAL) with an FTS5 full-text index; a single batched writer thread |
| **Search engine** | BM25 (title ×10, headings ×5, description ×4, url ×3, body ×1) × PageRank boost, prefix matching, `"phrases"`, `site:host`, highlighted snippets, per-site filters, pagination |
| **Live dashboard** | **worker lanes** showing what each worker is fetching, pages/s, frontier size, per-worker work and steals, partition sizes, live feed |
| **Speed race** | 1 worker vs N workers on identical sites, with live progress bars and the speedup |
| **Link graph** | interactive force-directed map of the crawled web (PageRank-sized nodes) |
| **Insights** | site analytics, status codes, depth, fetch-time histogram, top pages, topic cloud |
| **Smart search** | autocomplete, “did you mean” spelling correction, a “why this result?” score breakdown, related pages |
| **Export** | download any crawl as CSV or JSON |
| **Design** | dark/light themes, animated hero, crawl presets, works on phones |
| **Performance lab** | speedup, efficiency, Karp–Flatt serial fraction, Amdahl fit, utilisation, load imbalance, with charts |
| **Demo websites** | 10 topic websites built in (Parallel Computing Hub, Databases Hub, …) on fixed ports 8101–8110, with set latency, for offline and repeatable experiments; shown by name everywhere |
| **Interfaces** | web app, REST API, command line |

## Quick start

```bash
git clone https://github.com/MuzamilWasif/pdc.git
cd pdc
python -m venv .venv && source .venv/bin/activate      # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt
python -m crawlx serve                                  # open http://127.0.0.1:8000
```

On the dashboard, tick **“Add the built-in demo websites”** and press **Start crawl**. That run works without internet. You can also enter real seed URLs, for example `https://quotes.toscrape.com/` or `https://books.toscrape.com/`.

### Command line

```bash
python -m crawlx crawl --demo -w 8 -m threads -s dynamic -n 300          # crawl demo sites
python -m crawlx crawl https://quotes.toscrape.com/ -w 4 -n 100          # crawl a real site
python -m crawlx search "consensus raft"                                 # search the index
python -m crawlx benchmark --modes threads processes -w 1 2 4 8 16       # performance analysis
python -m crawlx stats                                                   # database statistics
python -m crawlx demo-sites                                              # run the 10 demo sites on ports 8101-8110
```

Use `--db file.db` to pick a database, and `python -m crawlx <command> -h` to see all options.

### Tests

```bash
python -m pytest -q        # 45 tests: units, frontier concurrency, end-to-end crawls in all modes, web app, benchmark
```

## Architecture

```
seed URLs ──► URL FRONTIER (one lock + condition variable)
              ├─ P partitions, URL → crc32(host) % P          ← task distribution
              ├─ per-host queues, delay, max-in-flight         ← politeness
              ├─ SHA-1 dedup · depth/scope filters · max size  ← backpressure
              └─ done = all partitions empty AND nothing in flight   ← termination detection
                    │ pop(worker)  (own partition, or steal from the fullest one)
        ┌───────────┼───────────┐
     worker 0    worker 1 …   worker N      threads, or processes fed by a coordinator over queues
     fetch→parse fetch→parse  fetch→parse
        │ links → frontier.add_links() → frontier.task_done()
        ▼
  bounded queue → single StorageWriter thread → SQLite: pages · links · FTS5
                                               after the crawl: PageRank (power iteration)
```

| File | Responsibility |
|---|---|
| `crawlx/frontier.py` | shared work pool: partitioning, work stealing, politeness, dedup, termination |
| `crawlx/engine.py` | sequential / thread / process execution, result handling, metrics, fault tolerance |
| `crawlx/fetcher.py` | HTTP fetching, thread-safe robots.txt cache |
| `crawlx/parser.py` | HTML → title, description, headings, text, links |
| `crawlx/storage.py` | SQLite schema, FTS5 triggers, batched single-writer thread |
| `crawlx/search.py` | query parsing, BM25 + PageRank ranking, snippets, PageRank computation |
| `crawlx/insights.py` | analytics, link graph, autocomplete, spelling suggestions, related pages, export |
| `crawlx/race.py` | sequential-vs-parallel race |
| `crawlx/metrics.py`, `benchmark.py` | speedup, efficiency, Karp–Flatt, Amdahl, imbalance; benchmark runner and charts |
| `crawlx/demosite.py` | local demo websites with set latency |
| `crawlx/web/` | FastAPI app, templates, charts |

## Results

The measurements below were taken on a 4-core machine. Each run crawls 240 pages from 6 demo sites with 60 ms latency, and site 0 is 3× bigger than the others. Full details are in [`docs/REPORT.md`](docs/REPORT.md).

| p | threads / static | threads / dynamic | processes / static | processes / dynamic |
|---:|---:|---:|---:|---:|
| 1 | 0.99× | 0.98× | 0.98× | 0.98× |
| 2 | 2.00× | 1.98× | 1.94× | 1.94× |
| 4 | 2.60× | 3.45× | 2.48× | 3.15× |
| 8 | 3.38× | 5.26× | 3.13× | 4.58× |
| 16 | 3.42× | **10.55×** | 2.95× | 7.28× |

![Speedup](docs/results/charts/speedup.png)

* Crawling is **I/O bound**, so 16 threads reach a 10.5× speedup even on 4 cores.
* **Static partitioning stops scaling at about 3.4×.** With 6 hosts, at most 6 partitions ever have work, and the large site overloads its owner (imbalance 4.6 at p=16). **Work stealing** keeps imbalance at about 1.2.
* **Processes** pay extra for start-up and for the coordinator's message passing, so they trail threads for this I/O-bound work.

## Deploying on Vercel

The repo includes `vercel.json` and `api/index.py`. Import the GitHub repository on [vercel.com/new](https://vercel.com/new) with the default settings, or run `vercel --prod` with the Vercel CLI.

Vercel runs **serverless functions**, which has these effects:

* crawls refuse private and internal network addresses (the built-in demo sites are allowed), and resetting the database is disabled;
* the database starts as a copy of the pre-crawled demo index `deploy/crawlx-demo.db`, kept in `/tmp`, so new data is temporary;
* a crawl runs inside a single request: at most 120 pages, 16 workers and 40 s, and process mode falls back to threads;
* benchmarks are turned off there; the page shows the results that come with the demo index;
* a race finishes on the server first, and the page then replays it at real speed.

To run CrawlX without these limits, use a host that keeps a process running (Render, Railway, a VPS or your own PC) and start it with `python -m crawlx serve --host 0.0.0.0 --port $PORT`. To rebuild the demo index, run `python deploy/build_demo_db.py`.

## Credits

The partitioned-frontier design was inspired by [Frontera](https://github.com/scrapinghub/frontera) (BSD-3-Clause, Scrapinghub): hash partitioning by host, per-host politeness, batching and backpressure. CrawlX is an independent implementation written for this project. The bundled Chart.js is MIT licensed (`crawlx/web/static/chart.js.LICENSE.md`).
