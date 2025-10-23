# Teaching Guide: Sharding & Scaling - Become a Better System Designer

## Table of Contents
- [Mental Models & Analogies](#mental-models--analogies)
- [The Storytelling Framework](#the-storytelling-framework)
- [Visual Teaching Aids](#visual-teaching-aids)
- [Interview Question Breakdown](#interview-question-breakdown)
- [Common Misconceptions](#common-misconceptions)
- [Real-World Case Studies](#real-world-case-studies)
- [Practice Problems](#practice-problems)

---

## 🧠 Mental Models & Analogies

### Analogy 1: Sharding = Restaurant with Multiple Kitchens

**Teaching Script:**

> Imagine a restaurant that's so popular it can't handle all the orders with just one kitchen.
>
> **Single Kitchen (No Sharding):**
> - One chef receives all 1000 orders/hour
> - Bottleneck: Chef is exhausted, customers wait 2 hours
> - Max capacity: ~100 orders/hour
>
> **Multiple Kitchens (Sharding):**
> - Build 10 kitchens, each with 1 chef
> - Distribute customers across kitchens
> - **How do you decide which kitchen serves which customer?**
>
> **Option 1: Range-Based (Bad)**
> - Customers A-F → Kitchen 1
> - Customers G-M → Kitchen 2
> - Customers N-Z → Kitchen 3
> - **Problem:** Kitchen 2 gets way more customers (most names are G-M)
>
> **Option 2: Hash-Based Modulo (Better but...)**
> - hash(customer_name) % 10 → Kitchen number
> - Even distribution ✓
> - **Problem:** Adding Kitchen 11 changes EVERYTHING
>   - Customer "Alice" was Kitchen 5, now Kitchen 7
>   - Must retrain all customers!
>
> **Option 3: Consistent Hashing (Best)**
> - Imagine a circular table with 10 seats (kitchens)
> - Customer walks clockwise until they find the next available seat
> - Adding Kitchen 11? Only customers between Kitchen 10 and 11 affected
> - **Only 1/11 of customers need to change kitchens!**

**Key Takeaway to Emphasize:**
"The goal is to distribute load evenly while minimizing disruption when scaling."

---

### Analogy 2: Virtual Nodes = Load Balancing with Multiple Cashiers

**Teaching Script:**

> **Problem:** Some kitchens might still get more customers than others by chance.
>
> **Solution:** Each physical kitchen gets multiple "virtual entrances"
>
> Kitchen 1 has 3 entrances:
> - Entrance A (position 10 on the circle)
> - Entrance B (position 45 on the circle)
> - Entrance C (position 87 on the circle)
>
> Now customers are MORE evenly distributed because:
> - Kitchen 1 can "catch" customers from 3 different parts of the circle
> - Reduces variance from ~30% to ~2%
>
> **Real Implementation:**
> - 150 virtual nodes per physical node
> - Distribution variance < 2% (near perfect!)

---

### Analogy 3: Scaling = Building a Highway System

**Vertical Scaling (Making lanes wider):**
```
1-lane highway → 4-lane highway
Pro: Simple, same road
Con: Eventually you can't make it wider (physical limit)
Cost: $$$$ (exponentially expensive)
Max: 8 lanes (there's a limit)
```

**Horizontal Scaling (Adding more highways):**
```
1 highway → 10 parallel highways
Pro: Can add infinitely
Con: Need to route traffic (which highway for which car?)
Cost: $ (linearly expensive)
Max: Unlimited
```

**Teaching Point:**
"Vertical scaling hits a ceiling. Horizontal scaling is the only way to true infinite scale, but requires smart routing (sharding)."

---

## 📖 The Storytelling Framework

### How to Explain Sharding in an Interview (5-Minute Structure)

**1. Start with the Problem (30 seconds)**
```
"Let's say we're building YouTube's view counter. We receive
700,000 view events per second. A single database can handle
maybe 50,000 writes/sec. We have a 14x shortage. What do we do?"
```

**2. Introduce Naive Solutions (1 minute)**
```
"First instinct: Buy a bigger machine (vertical scaling).
- Current machine: 50K writes/sec → $500/month
- 10x bigger machine: Maybe 100K writes/sec → $8,000/month
- Problem: Still only 100K, and machines have limits.
- There's no machine that can do 700K writes/sec alone."
```

**3. Introduce Sharding (1 minute)**
```
"Solution: Instead of one giant database, use 10 smaller databases.
- Each handles 70K writes/sec (within capacity)
- Total: 700K writes/sec ✓
- Cost: 10 × $200 = $2,000/month (cheaper than vertical!)
- But now we need to solve: Which video goes to which database?"
```

**4. Explain the Routing Strategy (2 minutes)**
```
"We have 3 options:

Option 1: Range Sharding (A-F, G-M, N-Z)
- Problem: Uneven distribution. What if most video IDs start with 'G'?

Option 2: Hash Modulo (hash(video_id) % 10)
- Good: Even distribution
- Problem: Adding an 11th shard remaps 90% of data!
  - hash('video-123') % 10 = 3 → Shard 3
  - hash('video-123') % 11 = 2 → Shard 2 (different!)

Option 3: Consistent Hashing (our choice)
- Imagine a circle with 10 positions (one per shard)
- Video hashes to a point on the circle
- Walks clockwise to the nearest shard
- Adding Shard 11? Only data between Shard 10 and 11 moves (~9%)
- This is the industry standard (used by Cassandra, DynamoDB, etc.)"
```

**5. Address the Trade-offs (30 seconds)**
```
"Trade-off: Now a global Top-K query requires querying all 10 shards
(scatter-gather), which is slower. But we solve this with caching
and pre-computation, which I can explain next."
```

---

## 🎨 Visual Teaching Aids

### Visual 1: Hash Ring (Draw This on Whiteboard)

```
Step-by-step drawing instructions:

1. Draw a circle
   ⭕

2. Mark 4 positions for shards
        0°
        S1
         │
   S4────┼────S2
         │
        S3
       180°

3. Show a video_id being hashed
   video_id: "abc-123"
   hash("abc-123") = 1,234,567
   Normalize to 0-360° = 45°

4. Walk clockwise from 45°
        0°
        S1 ← lands here!
       ╱ │
     ╱   │
   45°   │
   ●────→│
   S4────┼────S2
         │
        S3

5. Show adding a 5th shard
   - Add S5 at 90°
   - Only videos between S1 (0°) and S5 (90°) move
   - Videos at S2, S3, S4 stay put!
```

**Teaching Tip:**
Draw this live in front of the interviewer/audience. The act of drawing makes it more memorable than just describing it.

---

### Visual 2: Data Movement Comparison

```
MODULO HASHING (90% data movement):
Before (3 shards):          After (4 shards):
video-1 → 1 % 3 = 1 (S1)    video-1 → 1 % 4 = 1 (S1) ✓ Same
video-2 → 2 % 3 = 2 (S2)    video-2 → 2 % 4 = 2 (S2) ✓ Same
video-3 → 3 % 3 = 0 (S0)    video-3 → 3 % 4 = 3 (S3) ✗ Moved
video-4 → 4 % 3 = 1 (S1)    video-4 → 4 % 4 = 0 (S0) ✗ Moved
video-5 → 5 % 3 = 2 (S2)    video-5 → 5 % 4 = 1 (S1) ✗ Moved
video-6 → 6 % 3 = 0 (S0)    video-6 → 6 % 4 = 2 (S2) ✗ Moved

Result: 4 out of 6 moved (67%)

CONSISTENT HASHING (10% data movement):
Before:                      After:
Ring positions:              Ring positions:
0° - S1                      0° - S1
120° - S2                    90° - S4 ← New!
240° - S3                    120° - S2
                             240° - S3

Videos between 0° and 120°:  Videos between 0° and 90°:
video-1 (45°) → S2          video-1 (45°) → S4 ✗ Moved

Videos between 0° and 120°:  Videos between 90° and 120°:
video-7 (100°) → S2         video-7 (100°) → S2 ✓ Same

Result: Only videos in 0°-90° range moved (~25%)
```

---

### Visual 3: Scatter-Gather Explained

```
Query: "Get Top 100 videos in last hour"

STEP 1: SCATTER (Parallel queries)
┌─────────────────────────────────────────────┐
│            Query Coordinator                 │
└─────────────┬───────────────────────────────┘
              │
    ┌─────────┼─────────┬─────────┐
    │         │         │         │
  Query     Query     Query     Query
    │         │         │         │
    ▼         ▼         ▼         ▼
┌──────┐  ┌──────┐  ┌──────┐  ┌──────┐
│Shard1│  │Shard2│  │Shard3│  │Shard4│
│      │  │      │  │      │  │      │
│Top100│  │Top100│  │Top100│  │Top100│
└──┬───┘  └──┬───┘  └──┬───┘  └──┬───┘
   │         │         │         │
   └─────────┼─────────┴─────────┘
             │
    ┌────────▼────────┐
    │ 400 videos total│
    └────────┬────────┘

STEP 2: GATHER (Merge & Sort)
    ┌────────▼────────────────┐
    │ Sort all 400 by views   │
    │ Take top 100            │
    └────────┬────────────────┘
             │
    ┌────────▼────────┐
    │  Final Top 100  │
    └─────────────────┘

Time Complexity:
- Each shard query: O(N log N) where N = videos per shard
- Merge: O(K log K) where K = 4 × 100 = 400
- Total: O(N log N) + O(K log K)
- With 4 shards in parallel: ~same time as single shard!
```

---

## 🎯 Interview Question Breakdown

### Question 1: "Why not just use a bigger database?"

**Bad Answer:**
> "Because it's expensive."

**Good Answer:**
> "Let me break this down with numbers:
>
> 1. **Cost Efficiency:**
>    - 1 machine @ 100K writes/sec = $8,000/month
>    - 10 machines @ 10K writes/sec each = $2,000/month
>    - Sharding is 4x cheaper for same throughput
>
> 2. **Physical Limits:**
>    - Even the biggest machine has limits (maybe 200K writes/sec)
>    - But we need 700K writes/sec
>    - Sharding is the ONLY solution for true infinite scale
>
> 3. **Fault Tolerance:**
>    - One big machine fails → entire system down
>    - 10 sharded machines, one fails → only 10% impact
>
> 4. **Geographic Distribution:**
>    - Can't put one machine in US and Europe simultaneously
>    - But can put shards in different regions for lower latency"

---

### Question 2: "How do you handle hot shards (viral videos)?"

**Framework: Problem → Detection → Solutions**

**Problem:**
> "A viral video (like Super Bowl) gets 10M views/hour, all hitting one shard.
> That shard becomes a bottleneck while others are idle."

**Detection:**
```typescript
// Monitor per-shard load
if (shard.qps > threshold * averageQPS) {
  alert("Hot shard detected!");
}
```

**Solution 1: Replication**
```
Normal video: 1 copy on 1 shard
Viral video: 3 copies on 3 shards

Write: Replicate to all 3
Read: Random shard (load balancing)

Example:
video-123 (viral):
  - Write to shard-1, shard-2, shard-3
  - Read from random(shard-1, shard-2, shard-3)
  - Distributes load 3x
```

**Solution 2: Caching**
```
Most viral videos are READ-heavy, not WRITE-heavy
- Cache Top-K in Redis (in-memory, 1M reads/sec)
- Only writes hit Cassandra
- Reads hit Redis (99% cache hit rate)
```

**Solution 3: Application-level Batching**
```
Don't write every single view immediately
- Batch 1000 views → 1 database write
- Reduces database load by 1000x
- Trade-off: Slight delay in count accuracy (acceptable)
```

---

### Question 3: "How does consistent hashing actually work?"

**Step-by-Step Teaching Approach:**

**1. Set the Stage**
> "Consistent hashing solves this problem:
> How do we distribute data across N servers such that
> adding/removing a server only affects 1/N of the data?"

**2. Explain the Algorithm**

```
Step 1: Create a hash ring (circle with 2^32 positions)

Step 2: Hash each server to a position on the ring
  hash("server-1") = 1,000,000  → Position on ring
  hash("server-2") = 2,500,000  → Position on ring
  hash("server-3") = 3,800,000  → Position on ring

Step 3: Hash each key to a position
  hash("video-123") = 1,200,000  → Position on ring

Step 4: Walk clockwise to find the next server
  1,200,000 → Walk clockwise → First server is server-2 at 2,500,000

  Therefore: video-123 → server-2
```

**3. Demonstrate with Example**

```
Ring:
    0
    │
  S1(1M)
    │
    ├── video-123 (1.2M)
    │   └→ Walks to S2
    │
  S2(2.5M)
    │
    ├── video-456 (3.0M)
    │   └→ Walks to S3
    │
  S3(3.8M)
    │
   2^32
```

**4. Show Adding a Server**

```
Before (3 servers):
video-123 (1.2M) → S2 (2.5M)
video-456 (3.0M) → S3 (3.8M)
video-789 (0.5M) → S1 (1.0M)

Add S4 at position 2.0M:

After (4 servers):
video-123 (1.2M) → S4 (2.0M)  ← MOVED (was S2)
video-456 (3.0M) → S3 (3.8M)  ← SAME
video-789 (0.5M) → S1 (1.0M)  ← SAME

Only videos between S1 (1M) and S4 (2M) moved!
That's ~1/4 of the data (1M out of 4M range)
```

**5. Explain Virtual Nodes**

> "Problem: With only 3 physical servers, distribution is uneven (33%, 40%, 27%)
>
> Solution: Each physical server gets 150 virtual nodes
> - Server-1: S1-v0, S1-v1, ..., S1-v149 (150 positions on ring)
> - Server-2: S2-v0, S2-v1, ..., S2-v149 (150 positions on ring)
> - Server-3: S3-v0, S3-v1, ..., S3-v149 (150 positions on ring)
>
> Now distribution is near-perfect: 33.2%, 33.5%, 33.3% (variance < 2%)"

---

## ⚠️ Common Misconceptions

### Misconception 1: "Sharding and Replication are the same"

**Correction:**
```
SHARDING:
- Splits DATA across servers
- Each server has DIFFERENT data
- Purpose: Increase CAPACITY & THROUGHPUT
- Example: Server-1 has videos A-M, Server-2 has N-Z

REPLICATION:
- Copies SAME data to multiple servers
- Each server has IDENTICAL data
- Purpose: Increase AVAILABILITY & FAULT TOLERANCE
- Example: Both Server-1 and Server-2 have all videos

BOTH TOGETHER (Best Practice):
- Shard data across 3 servers
- Replicate each shard 3x
- Total: 9 servers (3 shards × 3 replicas)
```

---

### Misconception 2: "Consistent hashing is always better than modulo"

**Correction:**
```
Modulo is better when:
✓ Number of servers is FIXED (never changes)
✓ Need O(1) lookup instead of O(log N)
✓ Simpler implementation

Consistent hashing is better when:
✓ Number of servers changes frequently (auto-scaling)
✓ Want to minimize data movement
✓ Need weighted distribution (some servers stronger)

Example:
- Memcached: Often uses modulo (cache, can rebuild)
- Cassandra/DynamoDB: Uses consistent hashing (persistent data)
```

---

### Misconception 3: "Sharding makes queries faster"

**Correction:**
```
Sharding makes WRITES faster (distributed load)
But can make READS slower (scatter-gather overhead)

Single Server:
- Query Top-K: 500ms (one query)

10 Sharded Servers:
- Query Top-K: 600ms (10 parallel queries + merge)
  - Each shard: 500ms
  - Merge: 100ms
  - Total: 600ms (slower!)

Solution:
- Pre-compute Top-K (cron job every minute)
- Cache result in Redis
- Query Redis: 5ms (100x faster!)

Takeaway: Sharding is for SCALE, not SPEED
         Use CACHING for speed
```

---

## 🏢 Real-World Case Studies

### Case Study 1: Discord (Sharding Migration)

**Problem:**
- 2016: All messages in one MongoDB server
- Server maxed out at 100K writes/sec
- Growth stalled

**Solution:**
```
Phase 1: Vertical Scaling (Failed)
- Bought bigger server ($20K/month)
- Still hit limits at 200K writes/sec

Phase 2: Sharding with Cassandra
- Migrated to Cassandra (built-in sharding)
- Partition key: (channel_id, message_id)
- Scaled to 10 nodes → 1M writes/sec
- Cost: $8K/month (cheaper + faster!)

Key Decision:
- Chose Cassandra over sharded MongoDB
- Why? Cassandra has built-in consistent hashing
- Don't reinvent the wheel
```

**Learning:**
> "Choose databases with built-in sharding (Cassandra, DynamoDB, MongoDB)
> rather than manually sharding a single-node database (PostgreSQL)."

---

### Case Study 2: Instagram (User ID Sharding)

**Problem:**
- Billions of users
- Need to query photos by user_id
- Single database can't hold all photos

**Solution:**
```
Sharding Strategy:
- Shard key: user_id
- 100 shards
- hash(user_id) % 100 → shard number

Example:
user_id: 12345
hash(12345) % 100 = 45
→ All photos for user 12345 on shard-45

Why this works:
- User's timeline query: Hit only 1 shard (fast!)
- Balanced load: Users evenly distributed

Why modulo here (not consistent hashing)?
- Number of shards is relatively stable
- Timeline queries must be fast (O(1) lookup)
- Okay to migrate data when re-sharding (rare event)
```

---

### Case Study 3: YouTube (The 10B Video Problem)

**Problem:**
- 10 billion videos
- Viral videos get 10M views/hour
- Need Top-K across all videos

**Solution (Multi-tier):**
```
Tier 1: Write Path (Cassandra)
- 20 Cassandra nodes
- Consistent hashing on video_id
- 1M writes/sec capacity

Tier 2: Aggregation (Spark)
- Spark job runs every 5 minutes
- Reads from Cassandra (scatter-gather)
- Computes Top-K per time window
- Writes to ClickHouse

Tier 3: Read Path (ClickHouse + Redis)
- ClickHouse: Pre-computed Top-K (50ms queries)
- Redis: Cached top 1000 videos (1ms queries)
- 99% cache hit rate

Result:
- Write: 1M events/sec ✓
- Read: <10ms latency ✓
- Cost: $50K/month (vs $500K with vertical scaling)
```

**Key Insight:**
> "Don't use the same database for writes and reads.
> Cassandra for writes, ClickHouse for analytics, Redis for caching."

---

## 🎓 Practice Problems

### Problem 1: Design URL Shortener Sharding

**Scenario:**
- 1000 new URLs per second
- 100M total URLs
- Requirement: Given short URL, redirect to long URL (< 10ms)

**Question:** How would you shard this system?

<details>
<summary>Click for Answer</summary>

**Shard Key Options:**

**Option 1: Shard by short_url**
```
Pros:
✓ Reads are fast (single shard lookup)
✓ Even distribution (short_url is random)

Cons:
✗ Writes are random across shards (okay for 1000/sec)

Verdict: ✓ Good choice
```

**Option 2: Shard by user_id**
```
Pros:
✓ User's URLs are on same shard (good for analytics)

Cons:
✗ Popular users create hot shards
✗ Redirect doesn't know user_id (requires join)

Verdict: ✗ Bad choice
```

**Recommended:**
```sql
-- Partition key: short_url (ensures single shard lookup)
CREATE TABLE urls (
  short_url TEXT,
  long_url TEXT,
  user_id INT,
  created_at TIMESTAMP,
  PRIMARY KEY (short_url)
);

-- 10 shards, consistent hashing
-- Redirect query: 1 shard only (fast!)
```

</details>

---

### Problem 2: Hot Shard in Analytics System

**Scenario:**
- E-commerce site tracks product views
- Product #12345 goes viral (10M views/day)
- Shard with product #12345 is overloaded
- Other shards are idle

**Question:** How do you fix this without re-sharding?

<details>
<summary>Click for Answer</summary>

**Solution 1: Replicate Hot Product**
```typescript
// Detect hot product
if (product.viewsPerHour > 100000) {
  replicateToShards(product, 5);
}

// Write to all replicas
for (const shard of replicas) {
  shard.increment(product);
}

// Read from random replica (load balance)
const shard = random(replicas);
return shard.getViewCount(product);
```

**Solution 2: Cache Aggressively**
```typescript
// Hot products → Redis (in-memory)
// TTL: 60 seconds
if (redis.exists(`product:${productId}`)) {
  return redis.get(`product:${productId}`); // 1ms
}

// Cold products → Cassandra
return cassandra.get(productId); // 50ms
```

**Solution 3: Application-level Batching**
```typescript
// Don't write every view immediately
// Batch 1000 views → 1 write

const batch = new Map();
onView(productId) {
  batch.set(productId, (batch.get(productId) || 0) + 1);

  if (batch.size >= 1000) {
    flushBatch();
  }
}

// Reduces database writes by 1000x!
```

</details>

---

### Problem 3: Migrating from 5 to 10 Shards

**Scenario:**
- Current: 5 Cassandra shards (consistent hashing)
- Need to add 5 more shards (growth)
- 1TB of data per shard (5TB total)
- Requirement: Zero downtime

**Question:** Design the migration plan.

<details>
<summary>Click for Answer</summary>

**Phase 1: Add New Empty Shards**
```bash
# Add 5 new shards to consistent hash ring
shardManager.addShard(shard-6);
shardManager.addShard(shard-7);
shardManager.addShard(shard-8);
shardManager.addShard(shard-9);
shardManager.addShard(shard-10);

# New writes automatically go to new shards
# Old shards still have old data
```

**Phase 2: Background Data Migration**
```typescript
// For each old shard
for (const oldShard of oldShards) {
  // Scan all keys
  for (const key of oldShard.keys()) {
    // Check if key should move
    const newShard = hashRing.getNode(key);

    if (newShard !== oldShard) {
      // Copy data to new shard
      await newShard.write(key, oldShard.read(key));

      // Delete from old shard (after confirmation)
      await oldShard.delete(key);
    }
  }
}

// Estimated time: ~20% of data moves = 1TB
// At 100MB/sec → ~3 hours
```

**Phase 3: Dual-Read During Migration**
```typescript
// Handle case where data might be on old OR new shard
async function read(key) {
  const newShard = hashRing.getNode(key);
  let data = await newShard.read(key);

  if (!data) {
    // Fallback to old shard (might not be migrated yet)
    const oldShard = oldHashRing.getNode(key);
    data = await oldShard.read(key);

    // Opportunistic migration
    if (data) {
      await newShard.write(key, data);
    }
  }

  return data;
}
```

**Phase 4: Verify and Cleanup**
```bash
# After migration completes
# 1. Verify all keys migrated
# 2. Run consistency check
# 3. Remove old hash ring mapping
# 4. Monitor for errors
```

**Zero Downtime Achieved:**
- New writes → New shards (from Phase 1)
- Old reads → Old shards (still there)
- Gradual migration (Phase 2)
- Dual-read handles edge cases (Phase 3)

</details>

---

## 🎬 Summary: Teaching Checklist

When explaining sharding to others, follow this checklist:

- [ ] **Start with the problem** (single node bottleneck)
- [ ] **Use analogies** (restaurant kitchens, highways)
- [ ] **Show numbers** (50K vs 500K writes/sec)
- [ ] **Draw diagrams** (hash ring, scatter-gather)
- [ ] **Compare alternatives** (modulo vs consistent hashing)
- [ ] **Address trade-offs** (faster writes, slower reads)
- [ ] **Give real examples** (Discord, Instagram, YouTube)
- [ ] **Handle edge cases** (hot shards, failures)
- [ ] **End with action items** (which database to use)

**Remember:**
> "A good system designer doesn't just understand the concepts—
> they can teach them clearly to others. Teaching is the ultimate test of understanding."

---

## 📚 Further Learning

**Practice:**
1. Explain sharding to a friend (non-technical)
2. Draw the hash ring from memory
3. Answer these 3 questions out loud without notes
4. Write a blog post explaining consistent hashing

**Advanced Topics:**
- Rendezvous hashing (alternative to consistent hashing)
- Jump consistent hashing (Google's variant)
- Range partitioning vs hash partitioning
- Multi-dimensional sharding
- Geographic sharding

**Books:**
- "Designing Data-Intensive Applications" by Martin Kleppmann (Chapter 6: Partitioning)
- "Database Internals" by Alex Petrov (Chapter 12: Distributed Systems)
