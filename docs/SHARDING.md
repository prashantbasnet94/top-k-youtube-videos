# Sharding Deep Dive - Top-K YouTube Videos System

## Table of Contents
- [What is Sharding?](#what-is-sharding)
- [Why Sharding is Required](#why-sharding-is-required)
- [Sharding Strategies Comparison](#sharding-strategies-comparison)
- [Consistent Hashing Implementation](#consistent-hashing-implementation)
- [Practical Examples](#practical-examples)
- [Troubleshooting & Operations](#troubleshooting--operations)

---

## What is Sharding?

**Sharding** (horizontal partitioning) is a database architecture pattern where data is distributed across multiple servers (shards). Each shard contains a subset of the total data.

### Visual Representation

```
WITHOUT SHARDING:
┌─────────────────────────────────────┐
│      Single Database Node           │
│                                     │
│  video-1: 1000 views               │
│  video-2: 2000 views               │
│  video-3: 1500 views               │
│  ...                                │
│  video-1B: 500 views               │
│                                     │
│  Bottleneck: 50K writes/sec max    │
└─────────────────────────────────────┘

WITH SHARDING (3 nodes):
┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐
│   Shard 1       │  │   Shard 2       │  │   Shard 3       │
│                 │  │                 │  │                 │
│ video-1: 1000   │  │ video-2: 2000   │  │ video-3: 1500   │
│ video-4: 800    │  │ video-5: 1200   │  │ video-6: 900    │
│ video-7: 600    │  │ video-8: 1100   │  │ video-9: 700    │
│ ...             │  │ ...             │  │ ...             │
│                 │  │                 │  │                 │
│ ~333M videos    │  │ ~333M videos    │  │ ~334M videos    │
│ 150K writes/sec │  │ 150K writes/sec │  │ 150K writes/sec │
└─────────────────┘  └─────────────────┘  └─────────────────┘
      33.3%                 33.3%                33.4%
  Total Capacity: 450K writes/sec
```

---

## Why Sharding is Required

### Problem: Single Node Bottleneck

**Scenario:** YouTube receives 700,000 view events per second

| Approach | Max Throughput | Can Handle Load? | Cost |
|----------|---------------|-----------------|------|
| Single Cassandra Node | ~50K writes/sec | ❌ NO (14x shortage) | $500/mo |
| Vertical Scaling (Bigger Machine) | ~100K writes/sec | ❌ NO (7x shortage) | $5,000/mo |
| **Sharding (10 nodes)** | **500K writes/sec** | **✅ YES** | **$2,000/mo** |

### Benefits of Sharding

1. **Linear Scalability**
   ```
   1 node  = 50K writes/sec
   2 nodes = 100K writes/sec   (2x)
   5 nodes = 250K writes/sec   (5x)
   10 nodes = 500K writes/sec  (10x)
   ```

2. **Fault Isolation**
   - If shard-3 fails, shards 1, 2, 4-10 continue working
   - Only 10% of videos affected

3. **Geographic Distribution**
   - Shard 1-3: US-East datacenter (low latency for US users)
   - Shard 4-6: Europe datacenter
   - Shard 7-10: Asia datacenter

4. **Cost Efficiency**
   - 10× $200 machines = $2,000/mo
   - vs 1× $8,000 machine = $8,000/mo

---

## Sharding Strategies Comparison

### 1. Range-Based Sharding

```typescript
// Shard by first letter of video_id
if (videoId.startsWith('a-f'))  → Shard 1
if (videoId.startsWith('g-m'))  → Shard 2
if (videoId.startsWith('n-z'))  → Shard 3
```

**Pros:**
- Simple to implement
- Range queries are fast (all data on one shard)

**Cons:**
- ❌ Uneven distribution (hot spots)
- ❌ Popular videos cluster together
- ❌ Hard to rebalance

**Example of Failure:**
```
Shard 1 (a-f): 10M videos → Overloaded 🔥
Shard 2 (g-m): 500M videos → Overloaded 🔥🔥🔥
Shard 3 (n-z): 100M videos → Underutilized
```

### 2. Hash-Based Sharding (Modulo)

```typescript
const shardId = hash(videoId) % numShards;

hash('video-123') % 3 = 1 → Shard 1
hash('video-456') % 3 = 0 → Shard 0
hash('video-789') % 3 = 2 → Shard 2
```

**Pros:**
- ✅ Even distribution
- ✅ Simple to implement

**Cons:**
- ❌ **Adding/removing nodes remaps ALL data**

**The Problem:**
```
# Current: 3 shards
hash('video-123') % 3 = 1  → Shard 1 ✅

# Add 4th shard
hash('video-123') % 4 = 3  → Shard 3 ❌
                             ^
                        Different shard!

Result: Must move ~75% of data when scaling
```

### 3. Consistent Hashing (Our Choice ✅)

```typescript
const ring = new ConsistentHash();
const shard = ring.getNode(videoId);
```

**Pros:**
- ✅ Even distribution
- ✅ **Only 1/N data moves when adding node**
- ✅ Virtual nodes prevent hot spots
- ✅ Supports replication

**Cons:**
- Slightly more complex (O(log N) vs O(1))
- Range queries require scatter-gather

**The Solution:**
```
# Current: 3 shards, 1000 videos
Each shard has ~333 videos

# Add 4th shard
Only ~250 videos move (25%)
  - Shard 1: loses 83 videos
  - Shard 2: loses 83 videos
  - Shard 3: loses 84 videos
  → Shard 4: gains 250 videos

Result: 75% of data stays in place!
```

---

## Consistent Hashing Implementation

### Core Concept: Hash Ring

Imagine a circular ring with 2^32 positions (0 to 4,294,967,295):

```
                    0 / 2^32
                       │
                       │
         Shard-3 ──────┼────── Shard-1
         (pos: 3B)     │     (pos: 1B)
                       │
                       │
                    Shard-2
                   (pos: 2B)
```

### Adding Virtual Nodes

Each **physical node** gets **150 virtual nodes**:

```
Shard-1 creates:
  - shard-1:vnode:0   → hash → position 12,345
  - shard-1:vnode:1   → hash → position 98,765
  - shard-1:vnode:2   → hash → position 1,234,567
  ...
  - shard-1:vnode:149 → hash → position 4,000,000

Total ring positions: 3 shards × 150 vnodes = 450 positions
```

### Lookup Algorithm

```typescript
// Step 1: Hash the key
const videoId = 'video-123';
const keyHash = hash(videoId);  // → 1,500,000

// Step 2: Find the first node clockwise from keyHash
Ring positions:
  98,765   → shard-1:vnode:1
  1,234,567 → shard-1:vnode:2   ← First position >= 1,500,000
  3,456,789 → shard-2:vnode:5

// Step 3: Return the physical node
shard-1:vnode:2 → Shard-1
```

**Time Complexity:** O(log N) using binary search on sorted ring positions

### Code Walkthrough

```typescript
class ConsistentHash {
  private ring: Map<number, ShardNode>;       // Hash → Node mapping
  private sortedKeys: number[];               // Sorted ring positions
  private virtualNodesPerNode = 150;

  // Add a physical node
  addNode(node: ShardNode): void {
    for (let i = 0; i < this.virtualNodesPerNode; i++) {
      const virtualKey = `${node.id}:vnode:${i}`;
      const hash = this.hash(virtualKey);
      this.ring.set(hash, node);
    }
    this.sortedKeys = Array.from(this.ring.keys()).sort();
  }

  // Find the node for a key
  getNode(key: string): ShardNode {
    const keyHash = this.hash(key);

    // Binary search for first position >= keyHash
    const index = this.binarySearch(keyHash);
    const nodeHash = this.sortedKeys[index];

    return this.ring.get(nodeHash);
  }

  private hash(key: string): number {
    // MurmurHash3 (fast, good distribution)
    return murmur3(key) >>> 0;  // 32-bit unsigned int
  }
}
```

### Distribution Quality

**Variance Test:**
```typescript
const hash = new ConsistentHash();
hash.addNode({ id: 'shard-1', ... });
hash.addNode({ id: 'shard-2', ... });
hash.addNode({ id: 'shard-3', ... });

// Test with 10,000 random keys
const distribution = {};
for (let i = 0; i < 10000; i++) {
  const node = hash.getNode(`video-${i}`);
  distribution[node.id] = (distribution[node.id] || 0) + 1;
}

// Expected: 3,333 per shard
// Actual:
//   shard-1: 3,315 (99.5%)
//   shard-2: 3,342 (100.3%)
//   shard-3: 3,343 (100.4%)
// Variance: 0.5% ✅ Excellent!
```

---

## Practical Examples

### Example 1: Write Operation

```typescript
// User watches video-123
const viewEvent = {
  videoId: 'video-123',
  userId: 'user-456',
  timestamp: new Date()
};

// Step 1: Determine shard using consistent hashing
const shard = shardRouter.getShardForKey('video-123');
// Result: shard-2 (based on hash ring position)

// Step 2: Write to that shard only
await cassandraClient[shard.id].execute(`
  UPDATE video_views
  SET view_count = view_count + 1
  WHERE video_id = ? AND time_bucket = ?
`, [viewEvent.videoId, getHourBucket(viewEvent.timestamp)]);

// Only shard-2 is affected, others are idle
```

### Example 2: Batch Write (High Throughput)

```typescript
// 1000 view events arrive
const events = [
  { videoId: 'video-1', ... },   // → shard-1
  { videoId: 'video-2', ... },   // → shard-3
  { videoId: 'video-3', ... },   // → shard-2
  ...                             // 1000 total
];

// Group by shard
const byShard = {};
for (const event of events) {
  const shardId = shardRouter.getShardId(event.videoId);
  if (!byShard[shardId]) byShard[shardId] = [];
  byShard[shardId].push(event);
}

// Parallel batch writes per shard
await Promise.all(
  Object.entries(byShard).map(async ([shardId, events]) => {
    await cassandraClient[shardId].batch(
      events.map(e => ({
        query: 'UPDATE video_views SET view_count = view_count + 1 ...',
        params: [e.videoId, getHourBucket(e.timestamp)]
      }))
    );
  })
);

// Result:
// - Shard-1: 335 events (1 batch)
// - Shard-2: 330 events (1 batch)
// - Shard-3: 335 events (1 batch)
// Total time: Same as single write (parallel execution)
```

### Example 3: Read - Top-K (Scatter-Gather)

```typescript
// Query: Get Top 100 videos in last hour

// Step 1: SCATTER - Query all shards in parallel
const shardResults = await Promise.all([
  queryTopK(shard1, 100),  // → [video-1: 5000, video-4: 3000, ...]
  queryTopK(shard2, 100),  // → [video-2: 4500, video-5: 2800, ...]
  queryTopK(shard3, 100),  // → [video-3: 4800, video-6: 2500, ...]
]);

// Step 2: GATHER - Merge results
const allResults = [
  ...shardResults[0],  // 100 videos
  ...shardResults[1],  // 100 videos
  ...shardResults[2],  // 100 videos
]; // Total: 300 videos

// Step 3: Sort globally and take Top 100
const globalTopK = allResults
  .sort((a, b) => b.views - a.views)
  .slice(0, 100);

// Result:
// [
//   { videoId: 'video-1', views: 5000, rank: 1 },
//   { videoId: 'video-3', views: 4800, rank: 2 },
//   { videoId: 'video-2', views: 4500, rank: 3 },
//   ...
// ]
```

### Example 4: Adding a New Shard

```typescript
// Current: 3 shards, 1M videos
// Need to add shard-4 to increase capacity

// Step 1: Add new node to consistent hash
shardManager.addShard({
  id: 'shard-4',
  host: 'cassandra-4.example.com',
  port: 9042
});

// Step 2: Consistent hash automatically rebalances
// NO explicit data migration needed!
// Videos that hash closer to shard-4 will route there

// Step 3: (Optional) Background data migration
// Move existing data that should now be on shard-4
const keysToMove = identifyKeysForShard('shard-4');
for (const key of keysToMove) {
  const data = await oldShard.read(key);
  await newShard.write(key, data);
  await oldShard.delete(key);
}

// Result:
// - Shard-1: 333K videos → 250K videos (lost 83K)
// - Shard-2: 333K videos → 250K videos (lost 83K)
// - Shard-3: 334K videos → 250K videos (lost 84K)
// - Shard-4: 0 videos → 250K videos (gained 250K)
// Only 25% of data moved!
```

---

## Troubleshooting & Operations

### Problem 1: Uneven Distribution

**Symptom:**
```
shard-1: 10% of data
shard-2: 60% of data  ← Overloaded
shard-3: 30% of data
```

**Causes:**
- Too few virtual nodes
- Bad hash function

**Solutions:**
```typescript
// Increase virtual nodes
const hash = new ConsistentHash({
  virtualNodesPerNode: 300  // Up from 150
});

// Use better hash function
hashFunction: 'murmur3'  // Instead of md5
```

### Problem 2: Hot Shard (Viral Video)

**Symptom:**
```
shard-2 has video-123 (10M views/hour) → Overloaded
Other shards: Normal load
```

**Solution: Replication**
```typescript
// Replicate viral videos across multiple shards
const replicaShards = shardRouter.getReplicaShards('video-123', 3);

// Write to all 3 shards
for (const shard of replicaShards) {
  await shard.write(viewEvent);
}

// Read from random replica (load balancing)
const randomReplica = replicaShards[Math.floor(Math.random() * 3)];
```

### Problem 3: Shard Failure

**Symptom:**
```
shard-2 is down
Writes to videos on shard-2 are failing
```

**Solution: Failover**
```typescript
// Health check detects failure
shardManager.markUnhealthy('shard-2');

// Automatic failover to replica
const shard = shardRouter.getShardForKey('video-123');
if (!shard.isHealthy) {
  // Get next healthy shard clockwise
  const backupShard = shardRouter.getNextHealthyShard('video-123');
  await backupShard.write(viewEvent);
}
```

### Problem 4: Slow Scatter-Gather

**Symptom:**
```
Top-K query takes 2000ms
Most time spent waiting for slowest shard
```

**Solution: Timeout + Partial Results**
```typescript
// Set aggressive timeout
const promises = shards.map(shard =>
  Promise.race([
    queryShard(shard),
    timeout(500)  // 500ms max
  ])
);

const results = await Promise.allSettled(promises);

// Use partial results from fast shards
const validResults = results
  .filter(r => r.status === 'fulfilled')
  .map(r => r.value);

// Log slow shards
const slowShards = results
  .filter(r => r.status === 'rejected')
  .map((r, i) => shards[i].id);

logger.warn('Slow shards', { slowShards });
```

### Monitoring Checklist

```typescript
// 1. Distribution variance
const distribution = shardManager.getDistribution();
const variance = calculateVariance(distribution);
if (variance > 0.15) {  // 15% threshold
  alert('Uneven shard distribution');
}

// 2. Shard health
for (const shard of shards) {
  const latency = await pingShard(shard);
  if (latency > 100) {  // 100ms threshold
    alert(`Shard ${shard.id} is slow`);
  }
}

// 3. Throughput per shard
const metrics = await getShardMetrics();
for (const [shardId, qps] of Object.entries(metrics)) {
  if (qps > 100000) {  // 100K queries/sec threshold
    alert(`Shard ${shardId} is overloaded`);
  }
}
```

---

## Summary

**Key Takeaways:**

1. **Sharding is essential** for scaling beyond single-node limits
2. **Consistent hashing** minimizes data movement when scaling
3. **Virtual nodes** ensure even distribution
4. **Scatter-gather** is required for global queries across shards
5. **Monitor distribution** to detect and fix hot spots
6. **Plan for failures** with replication and failover

**Performance Numbers:**

| Metric | Single Node | 10 Shards (Consistent Hash) |
|--------|-------------|----------------------------|
| Write Throughput | 50K/sec | 500K/sec (10x) |
| Storage Capacity | 10TB | 100TB (10x) |
| Data Movement (add node) | 100% | 10% |
| Query Latency (Top-K) | 500ms | 600ms (scatter-gather) |

Sharding unlocks **linear scalability** at the cost of **distributed query complexity**.
