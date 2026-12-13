# Lab 7 — Pattern: Special Indexes & Proximity Search

## 1. The Problem & Trigger
Standard relational B-Tree indexes (`WHERE col = ?` or `BETWEEN`) break down completely on three ubiquitous product features:
1. **Full-Text Search:** `WHERE body LIKE '%distributed cache%'` forces a full-table scan ($O(N)$) and cannot rank relevance by term rarity (**TF-IDF / BM25**).
2. **Search Autocomplete / Typeahead:** Prefix queries across millions of terms need sub-20ms **Top-K** completion (`"sys"` → `"system design"`, `"systemd"`), which B-Tree scans struggle to rank by popularity dynamically.
3. **Proximity / Geospatial Search ("Nearby Drivers / Restaurants"):** Updating `(lat, lon)` every 4 seconds for 1M drivers (`250k writes/sec`) while querying `WHERE lat BETWEEN ... AND lon BETWEEN ...` thrashes 2D B-Tree indexes and misses boundary wrap-around.

---

## 2. Requirements (FRs & NFRs)

### Functional Requirements (FRs)
* **Inverted Index + BM25:** Index documents into `term -> postings(doc_id, tf)` and rank multi-term queries via **BM25** (with Boolean intersection/union).
* **Typeahead Trie:** Insert weighted terms (`query, freq`) and return **Top-K** completions per prefix in `< 5 ms` using precomputed/cached top-K lists at Trie nodes.
* **Spatial Proximity Search (Geohash vs. Quadtree + Redis GEO):**
  * Index moving drivers `(driver_id, lat, lon)` and query `nearby(lat, lon, radius_km)`.
  * Handle **Geohash 8-neighbor expansion** (avoiding cell-boundary misses) and compare against **Quadtree** (adaptive density) and **H3** hexagonal grid intuition + **Redis `GEOADD`/`GEOSEARCH`**.

### Non-Functional Requirements (NFRs)
* **Query Latency:** Typeahead `< 20 ms` p99, Geo nearby `< 20 ms` p99, Full-text search `< 50 ms` p99.
* **Write Rate (Geo):** Support rapid moving-object location updates (`O(1)` Geohash cell swap vs. Quadtree node rebalance).

---

## 3. Capacity Estimation (Uber / Google Search Scale)
* **Uber Geo Writes:** `1M` active drivers sending `(lat, lon)` every `4s` = **250,000 writes/sec** (`~100 B/msg` = `25 MB/s` = `200 Mbps`).
  * Entire active driver index: `1M * 128 B` $\approx 128\text{ MB}$ → fits completely in RAM (sharded by city/region)!
* **Typeahead Trie RAM:** `10M` popular prefixes, storing top-10 strings per node ($\approx 200\text{ B/node}$) $\approx 2\text{ GB}$ RAM.

---

## 4. Data Model & Index Structures
* **Inverted Index:** `postings[token] -> list[(doc_id, term_freq)]`, `doc_len[doc_id]`, `avg_doc_len` for BM25 scoring.
* **Cached-TopK Trie:** Each `TrieNode` holds `children[char]` and `top_k: list[(freq, term)]` (maintained on insert or offline rebuild → $O(\text{prefix\_len})$ lookup!).
* **Geohash Grid (`precision=6` $\approx 1.2\text{ km} \times 0.6\text{ km}$):** Maps `(lat, lon)` to a base-32 string; query checks target cell + its **8 adjacent neighbors** + exact Haversine distance filter!
* **Quadtree:** Recursively splits 2D bounding box into 4 quadrants once bucket capacity (`cap=4`) is exceeded (dense cities split deeper than oceans/deserts).

---

## 5. Architecture
```text
  [1] FULL-TEXT: Query ──► Tokenize ──► [Inverted Index Postings] ──► BM25 Ranker ──► Top Docs
  [2] TYPEAHEAD: "sys" ──► Walk 3 Trie Edges ──► Read Precomputed Top-K List (O(prefix_len)!)
  [3] PROXIMITY: Driver Ping ──► Geohash(lat,lon) ──► Redis GEO / Geohash Cell Buckets
                 Rider Query ──► Target Cell + 8 Neighbors ──► Exact Haversine Filter
                                 (vs. Quadtree adaptive cells & H3 uniform-area hexagons)
```

---

## 6. Design Decisions & Tradeoffs (Why Each Choice?)

| Decision | Why We Chose It | Tradeoff / Alternative Rejected |
| :--- | :--- | :--- |
| **Inverted Index + BM25** vs. SQL `LIKE` | $O(\text{postings})$ lookup instead of scanning every row, with IDF length-normalized relevance ranking. | Write amplification on index updates; real systems buffer into immutable Lucene segments + periodic merge. |
| **Precomputed Top-K Trie** vs. DFS at Query Time | Lookup is $O(\text{len(prefix)})$ (`<1ms`), avoiding subtree traversal on short prefixes like `"a"`. | Higher RAM per node and slower updates (rebuild Trie asynchronously from search logs). |
| **Geohash + 8 Neighbors** vs. Quadtree | $O(1)$ hash update when a driver moves (`250k writes/s`), zero tree rebalancing, trivial to shard/store in Redis. | Fixed grid size (dense cities hold too many drivers per cell unless precision tunes, and square cells have corner distance distortion vs. **H3 hexagons**). |
| **Quadtree** | Adapts cell resolution automatically to population density (NYC vs. desert). | Tree rebalancing/locking under 250k location updates/sec is expensive → better for static POIs (Yelp restaurants) than moving Uber drivers. |

---

## 7. Implementation & How to Run
* **Stack:** `redis:7-alpine` (`GEOADD`/`GEOSEARCH`), Python runner (`src/inverted_index.py`, `src/trie.py`, `src/geo_index.py`).
```bash
docker compose -f labs/lab-07-special-indexes-geo/docker-compose.yml --profile tools run --rm --build runner python run_demo.py
docker compose -f labs/lab-07-special-indexes-geo/docker-compose.yml down -v
```

---

## 8. Observed Results ("Break It on Purpose" Output)
```text
[1] INVERTED INDEX + BM25 RANKING VS NAIVE LINEAR SCAN (10,000 DOCS)
  Naive scan ('singleflight cache') -> 18.45 ms | hits=[10001, 10003]
  BM25 index ('singleflight cache') -> 1.32 ms (13.9x faster)
    doc=10003 score=11.055 -> Singleflight prevents duplicate database queries during cache misses
    doc=10001 score=10.577 -> Prevent cache stampede using singleflight coalescing and jittered TTL
    doc=10002 score=1.565 -> Distributed cache architecture with consistent hashing

[2] TYPEAHEAD AUTOCOMPLETE: CACHED TOP-K TRIE VS SUBTREE DFS (15,000 TERMS)
  DFS traversal ('sy')  -> 9.43 ms
  Cached Top-K ('sy')   -> 0.0036 ms (2631x faster)
  Top-5 completions     -> [('system design', 9500), ('system design interview', 8200), ('systemd service', 4100), ('symmetric encryption', 2900), ('synthetic data', 1800)]

[3] BREAK IT: GEOHASH BOUNDARY BUG + 8-NEIGHBOR FIX, QUADTREE DEPTH & REDIS GEO
  Rider cell=dr5ru7 vs Driver cell=dr5rue (only ~68m apart!)
  Naive single-cell query   -> [] (BOUNDARY MISS!)
  With 8-neighbor expansion -> [('driver-near-edge', 0.067)] (FOUND!)
  Quadtree adaptive max_depth (500 clustered NYC + 10 sparse): depth=12
  Redis GEOSEARCH (1km)     -> [['driver-near-edge', 0.0675]]
```

### Key Takeaways From What We Observed
1. **Inverted Index + BM25:** Scanning `10,000` docs took `18.45 ms` without ranking, while the Inverted Index finished in **`1.32 ms`** (**13.9x faster**) and ranked rare multi-term matches highest via IDF + length normalization.
2. **Cached Top-K Trie:** Storing pre-sorted Top-K lists at each Trie node turned prefix `"sy"` lookup from `9.43 ms` DFS traversal into **`0.0036 ms`** (**2,631x faster**).
3. **Geohash Boundary Fix:** A driver `67m` across a Geohash boundary (`dr5ru7` vs `dr5rue`) was completely invisible to a single-cell lookup (`[]`) until **8-neighbor cell expansion** recovered it (`0.067 km`), matching Redis `GEOSEARCH` (`0.0675 km`).

---

## 9. Interview Debrief
* **When to Use:** Full-text product search (Amazon), Search Typeahead (Google), Proximity dispatch (Uber/DoorDash/Yelp).
* **Real-World Equivalents:** Elasticsearch / OpenSearch / Apache Lucene (Inverted Index + BM25 + FSTs), Redis `GEOADD`/`GEOSEARCH` (52-bit Geohash sorted sets), Uber **H3** (hierarchical hexagons).
* **Common Interview Trap Questions:**
  1. *"Why does Uber use H3 hexagons instead of square Geohashes?"* → Squares have **4 edge-neighbors** (distance $d$) and **4 corner-neighbors** (distance $\sqrt{2}d$), distorting radius coverage; **hexagons** have 6 equidistant neighbors at equal center-to-center spacing!
  2. *"Why not update the Typeahead Trie synchronously on every search keystroke?"* → Write contention on Trie nodes would slow down reads; log searches asynchronously to Kafka, aggregate frequencies in sliding windows, and rebuild/swap Trie snapshots periodically.
  3. *"How do you handle 1,000,000 active drivers moving simultaneously in Redis GEO?"* → Shard by **city/region ID** (`drivers:nyc`, `drivers:sf`) and set TTLs or expire inactive drivers so stale coordinates don't pollute searches.

