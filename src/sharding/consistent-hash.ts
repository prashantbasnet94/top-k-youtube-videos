import crypto from 'crypto';
import { ShardNode, ConsistentHashConfig } from '../common/types/shard.type';
import logger from '../common/utils/logger';

/**
 * Consistent Hashing Implementation
 *
 * This class implements consistent hashing to distribute data evenly across shards.
 * Key features:
 * - Virtual nodes for better distribution
 * - Support for adding/removing nodes with minimal data movement
 * - Multiple hash functions (murmur3, md5, sha256)
 *
 * How it works:
 * 1. Each physical node gets N virtual nodes on the hash ring
 * 2. Keys are hashed and mapped to the nearest virtual node clockwise
 * 3. This ensures ~1/N data movement when nodes are added/removed
 */
export class ConsistentHash {
  private ring: Map<number, ShardNode>;
  private sortedKeys: number[];
  private nodes: Map<string, ShardNode>;
  private config: ConsistentHashConfig;
  private virtualNodeCount: number;

  constructor(config?: Partial<ConsistentHashConfig>) {
    this.ring = new Map();
    this.sortedKeys = [];
    this.nodes = new Map();
    this.config = {
      virtualNodesPerNode: config?.virtualNodesPerNode || 150,
      hashFunction: config?.hashFunction || 'md5',
    };
    this.virtualNodeCount = this.config.virtualNodesPerNode;

    logger.info('ConsistentHash initialized', {
      virtualNodesPerNode: this.virtualNodeCount,
      hashFunction: this.config.hashFunction,
    });
  }

  /**
   * Add a node to the consistent hash ring
   */
  public addNode(node: ShardNode): void {
    if (this.nodes.has(node.id)) {
      logger.warn(`Node ${node.id} already exists in the ring`);
      return;
    }

    this.nodes.set(node.id, node);

    // Add virtual nodes to the ring
    for (let i = 0; i < this.virtualNodeCount; i++) {
      const virtualKey = `${node.id}:vnode:${i}`;
      const hash = this.hash(virtualKey);
      this.ring.set(hash, node);
    }

    // Re-sort keys after adding nodes
    this.sortedKeys = Array.from(this.ring.keys()).sort((a, b) => a - b);

    logger.info(`Added node ${node.id} with ${this.virtualNodeCount} virtual nodes`, {
      nodeId: node.id,
      host: node.host,
      totalNodes: this.nodes.size,
      totalVirtualNodes: this.ring.size,
    });
  }

  /**
   * Remove a node from the consistent hash ring
   */
  public removeNode(nodeId: string): void {
    const node = this.nodes.get(nodeId);
    if (!node) {
      logger.warn(`Node ${nodeId} not found in the ring`);
      return;
    }

    // Remove all virtual nodes
    for (let i = 0; i < this.virtualNodeCount; i++) {
      const virtualKey = `${nodeId}:vnode:${i}`;
      const hash = this.hash(virtualKey);
      this.ring.delete(hash);
    }

    this.nodes.delete(nodeId);

    // Re-sort keys after removing nodes
    this.sortedKeys = Array.from(this.ring.keys()).sort((a, b) => a - b);

    logger.info(`Removed node ${nodeId}`, {
      remainingNodes: this.nodes.size,
      totalVirtualNodes: this.ring.size,
    });
  }

  /**
   * Get the node responsible for a given key
   */
  public getNode(key: string): ShardNode | undefined {
    if (this.ring.size === 0) {
      logger.error('No nodes available in the ring');
      return undefined;
    }

    const keyHash = this.hash(key);

    // Binary search to find the first node clockwise from the key
    const index = this.findNodeIndex(keyHash);
    const nodeHash = this.sortedKeys[index];
    const node = this.ring.get(nodeHash);

    if (!node) {
      logger.error(`No node found for key ${key}`);
      return undefined;
    }

    return node;
  }

  /**
   * Get N nodes responsible for a key (for replication)
   */
  public getNodes(key: string, count: number): ShardNode[] {
    if (this.ring.size === 0 || count <= 0) {
      return [];
    }

    const keyHash = this.hash(key);
    const nodes: ShardNode[] = [];
    const seen = new Set<string>();

    let index = this.findNodeIndex(keyHash);

    while (nodes.length < count && seen.size < this.nodes.size) {
      const nodeHash = this.sortedKeys[index];
      const node = this.ring.get(nodeHash);

      if (node && !seen.has(node.id)) {
        nodes.push(node);
        seen.add(node.id);
      }

      index = (index + 1) % this.sortedKeys.length;
    }

    return nodes;
  }

  /**
   * Get all nodes in the ring
   */
  public getAllNodes(): ShardNode[] {
    return Array.from(this.nodes.values());
  }

  /**
   * Get the number of physical nodes
   */
  public getNodeCount(): number {
    return this.nodes.size;
  }

  /**
   * Get distribution statistics
   */
  public getDistributionStats(sampleKeys: string[]): Map<string, number> {
    const distribution = new Map<string, number>();

    for (const node of this.nodes.values()) {
      distribution.set(node.id, 0);
    }

    for (const key of sampleKeys) {
      const node = this.getNode(key);
      if (node) {
        distribution.set(node.id, (distribution.get(node.id) || 0) + 1);
      }
    }

    return distribution;
  }

  /**
   * Find the index of the node in sorted keys using binary search
   */
  private findNodeIndex(keyHash: number): number {
    // Binary search for the first key >= keyHash
    let left = 0;
    let right = this.sortedKeys.length - 1;

    if (keyHash > this.sortedKeys[right]) {
      // Wrap around to the beginning
      return 0;
    }

    while (left < right) {
      const mid = Math.floor((left + right) / 2);
      if (this.sortedKeys[mid] < keyHash) {
        left = mid + 1;
      } else {
        right = mid;
      }
    }

    return left;
  }

  /**
   * Hash a string to a 32-bit integer
   */
  private hash(key: string): number {
    switch (this.config.hashFunction) {
      case 'murmur3':
        return this.murmur3Hash(key);
      case 'md5':
        return this.md5Hash(key);
      case 'sha256':
        return this.sha256Hash(key);
      default:
        return this.md5Hash(key);
    }
  }

  /**
   * MurmurHash3 (32-bit)
   * Fast, non-cryptographic hash function
   */
  private murmur3Hash(key: string): number {
    const data = Buffer.from(key, 'utf-8');
    const c1 = 0xcc9e2d51;
    const c2 = 0x1b873593;
    const seed = 0;

    let h1 = seed;
    const roundedEnd = data.length & ~0x3;

    for (let i = 0; i < roundedEnd; i += 4) {
      let k1 =
        (data[i] & 0xff) |
        ((data[i + 1] & 0xff) << 8) |
        ((data[i + 2] & 0xff) << 16) |
        ((data[i + 3] & 0xff) << 24);

      k1 = Math.imul(k1, c1);
      k1 = (k1 << 15) | (k1 >>> 17);
      k1 = Math.imul(k1, c2);

      h1 ^= k1;
      h1 = (h1 << 13) | (h1 >>> 19);
      h1 = Math.imul(h1, 5) + 0xe6546b64;
    }

    // Tail
    let k1 = 0;
    switch (data.length & 0x3) {
      case 3:
        k1 ^= (data[roundedEnd + 2] & 0xff) << 16;
      // fallthrough
      case 2:
        k1 ^= (data[roundedEnd + 1] & 0xff) << 8;
      // fallthrough
      case 1:
        k1 ^= data[roundedEnd] & 0xff;
        k1 = Math.imul(k1, c1);
        k1 = (k1 << 15) | (k1 >>> 17);
        k1 = Math.imul(k1, c2);
        h1 ^= k1;
    }

    // Finalization
    h1 ^= data.length;
    h1 ^= h1 >>> 16;
    h1 = Math.imul(h1, 0x85ebca6b);
    h1 ^= h1 >>> 13;
    h1 = Math.imul(h1, 0xc2b2ae35);
    h1 ^= h1 >>> 16;

    return h1 >>> 0; // Convert to unsigned 32-bit integer
  }

  /**
   * MD5 hash (first 32 bits)
   */
  private md5Hash(key: string): number {
    const hash = crypto.createHash('md5').update(key).digest();
    return hash.readUInt32BE(0);
  }

  /**
   * SHA256 hash (first 32 bits)
   */
  private sha256Hash(key: string): number {
    const hash = crypto.createHash('sha256').update(key).digest();
    return hash.readUInt32BE(0);
  }
}

export default ConsistentHash;
