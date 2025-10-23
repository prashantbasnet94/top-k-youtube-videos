import { Registry, Counter, Histogram, Gauge } from 'prom-client';
import { appConfig } from '../config/app.config';

export class MetricsCollector {
  private registry: Registry;
  private prefix: string;

  // Counters
  public viewEventsReceived: Counter;
  public viewEventsProcessed: Counter;
  public viewEventsErrors: Counter;
  public topKRequests: Counter;
  public cacheHits: Counter;
  public cacheMisses: Counter;

  // Histograms
  public kafkaConsumeDuration: Histogram;
  public databaseWriteDuration: Histogram;
  public topKQueryDuration: Histogram;
  public aggregationDuration: Histogram;

  // Gauges
  public activeConsumers: Gauge;
  public queueSize: Gauge;
  public cacheSize: Gauge;

  constructor() {
    this.registry = new Registry();
    this.prefix = appConfig.monitoring.prefix;

    // Initialize Counters
    this.viewEventsReceived = new Counter({
      name: `${this.prefix}view_events_received_total`,
      help: 'Total number of view events received',
      labelNames: ['source'],
      registers: [this.registry],
    });

    this.viewEventsProcessed = new Counter({
      name: `${this.prefix}view_events_processed_total`,
      help: 'Total number of view events processed',
      labelNames: ['status'],
      registers: [this.registry],
    });

    this.viewEventsErrors = new Counter({
      name: `${this.prefix}view_events_errors_total`,
      help: 'Total number of view event processing errors',
      labelNames: ['error_type'],
      registers: [this.registry],
    });

    this.topKRequests = new Counter({
      name: `${this.prefix}topk_requests_total`,
      help: 'Total number of Top-K query requests',
      labelNames: ['window', 'status'],
      registers: [this.registry],
    });

    this.cacheHits = new Counter({
      name: `${this.prefix}cache_hits_total`,
      help: 'Total number of cache hits',
      labelNames: ['cache_type'],
      registers: [this.registry],
    });

    this.cacheMisses = new Counter({
      name: `${this.prefix}cache_misses_total`,
      help: 'Total number of cache misses',
      labelNames: ['cache_type'],
      registers: [this.registry],
    });

    // Initialize Histograms
    this.kafkaConsumeDuration = new Histogram({
      name: `${this.prefix}kafka_consume_duration_seconds`,
      help: 'Duration of Kafka message consumption',
      labelNames: ['partition'],
      buckets: [0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5],
      registers: [this.registry],
    });

    this.databaseWriteDuration = new Histogram({
      name: `${this.prefix}database_write_duration_seconds`,
      help: 'Duration of database write operations',
      labelNames: ['database', 'operation'],
      buckets: [0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5],
      registers: [this.registry],
    });

    this.topKQueryDuration = new Histogram({
      name: `${this.prefix}topk_query_duration_seconds`,
      help: 'Duration of Top-K query operations',
      labelNames: ['window', 'source'],
      buckets: [0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1],
      registers: [this.registry],
    });

    this.aggregationDuration = new Histogram({
      name: `${this.prefix}aggregation_duration_seconds`,
      help: 'Duration of view count aggregation',
      labelNames: ['window'],
      buckets: [0.1, 0.5, 1, 5, 10, 30, 60],
      registers: [this.registry],
    });

    // Initialize Gauges
    this.activeConsumers = new Gauge({
      name: `${this.prefix}active_consumers`,
      help: 'Number of active Kafka consumers',
      registers: [this.registry],
    });

    this.queueSize = new Gauge({
      name: `${this.prefix}processing_queue_size`,
      help: 'Current size of processing queue',
      labelNames: ['queue_type'],
      registers: [this.registry],
    });

    this.cacheSize = new Gauge({
      name: `${this.prefix}cache_size_bytes`,
      help: 'Current size of cache in bytes',
      labelNames: ['cache_type'],
      registers: [this.registry],
    });
  }

  public getRegistry(): Registry {
    return this.registry;
  }

  public async getMetrics(): Promise<string> {
    return this.registry.metrics();
  }
}

// Singleton instance
export const metricsCollector = new MetricsCollector();
export default metricsCollector;
