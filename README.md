# Kafka/Redpanda TOON Format Benchmark Tool

A comprehensive benchmarking utility to evaluate and compare message encoding formats and compression strategies for Apache Kafka and Redpanda messaging systems.

## 🎯 Purpose

This tool helps you make **data-driven decisions** about which message encoding format and compression strategy to use in your Kafka infrastructure by:

- Measuring **end-to-end message latency** (producer → broker → consumer)
- Comparing **decode/decompression performance** across different formats
- Evaluating **payload size reduction** with various compression methods
- Identifying the **optimal balance** between speed and bandwidth efficiency

## 📊 What It Tests

The benchmark evaluates **4 different encoding/compression combinations**:

| Mode | Description | Use Case |
|------|-------------|----------|
| **json.raw** | Standard JSON without compression | Baseline performance |
| **json.gzip** | JSON with gzip compression | Bandwidth optimization |
| **toon.raw** | TOON binary format without compression | Speed-optimized ⭐ |
| **toon.gzip** | TOON binary format with gzip compression | Bandwidth + Speed balance |

### TOON Format
- **Binary-optimized encoding** from @toon-format package
- Significantly smaller payload size than JSON
- Faster decoding performance
- Ideal for high-throughput, bandwidth-constrained systems

## 📈 Key Metrics Provided

### 1. **End-to-End (E2E) Latency** (milliseconds)
- **What it measures**: Total time from when producer sends message until consumer receives it
- **Why it matters**: Indicates system responsiveness and real-time performance
- **Lower is better**: Faster message delivery

### 2. **Decode Time** (milliseconds)
- **What it measures**: Time to parse/decode message from encoded format back to JSON
- **Why it matters**: CPU efficiency and processing speed
- **Lower is better**: Faster message parsing

### 3. **Payload Size** (bytes)
- **What it measures**: Message size before and after compression
- **Why it matters**: Network bandwidth utilization
- **Smaller is better**: Reduced network I/O

## 🚀 Getting Started

### Prerequisites
- Docker (for Kafka/Redpanda)
- Node.js 16+
- npm/yarn

### Installation

```bash
npm install
```

### Running the Benchmark

**Start Kafka/Redpanda:**
```bash
npm run up
```

**Run the benchmark (takes ~2-3 minutes):**
```bash
npm run bench
```

**View results in browser:**
```bash
npm run view
```

The viewer will automatically open at `http://localhost:3000` with interactive charts and analysis.

### Stopping Services

```bash
npm run down
```

## 📋 Sample Output

### Results Table
```
Mode           | Count | Avg E2E (ms) | Avg Decode (ms)
json.raw       | 30    | 45.32        | 2.156
json.gzip      | 30    | 52.18        | 3.421
toon.raw       | 30    | 18.95        | 0.847  ⭐ BEST
toon.gzip      | 30    | 31.42        | 1.203
```

### Data Size Reduction
- **Raw Message**: ~559 KB
- **With Gzip**: ~60 KB
- **Reduction**: **89.3%** bandwidth savings

### Performance Gains
- **TOON vs JSON E2E Latency**: **58% FASTER** ✅
- **TOON vs JSON Decode Time**: **60% FASTER** ✅

## 💡 Interpreting Results

### Choose `toon.raw` if:
✅ Low latency is critical  
✅ Network bandwidth is plentiful  
✅ You want maximum throughput  
✅ Real-time processing is essential  

### Choose `toon.gzip` if:
✅ Bandwidth is limited  
✅ Some latency overhead is acceptable  
✅ You need 89% smaller payloads  
✅ Want balance between speed & size  

### Choose `json.raw` if:
✅ Human readability required  
✅ Legacy system integration needed  
✅ Compatibility with standard tools  

### Avoid `json.gzip`:
❌ Slower than both alternatives  
❌ Larger than toon.gzip  
❌ No clear advantage in this benchmark  

## 📊 Dashboard Features

The web viewer (`npm run view`) provides:

### Interactive Charts
- **End-to-End Latency Comparison**: Visual comparison of message delivery speeds
- **Decode Time Comparison**: CPU efficiency across formats

### Results Table
- Detailed metrics for each mode
- Message count and average times
- Quick reference for all measurements

### Analysis & Recommendations
- Automatic comparison of TOON vs JSON performance
- Compression impact analysis
- Best practice recommendations

### Real-time Refresh
- Click the 🔄 refresh button to reload latest results
- Auto-updates if benchmark runs again

## 🔧 Configuration

Edit `src/config.ts` to customize:

```typescript
export const N_MESSAGES = 30;  // Number of messages per mode
export const TOPICS = {
  json_raw: 'bench.json.raw',
  json_gzip: 'bench.json.gzip',
  toon_raw: 'bench.toon.raw',
  toon_gzip: 'bench.toon.gzip'
};
```

## 📁 Project Structure

```
kafka-toon-bench/
├── src/
│   ├── bench.ts          # Main benchmark orchestrator
│   ├── producer.ts       # Message producer
│   ├── consumer.ts       # Message consumer
│   ├── config.ts         # Configuration
│   ├── common.ts         # Shared utilities
│   └── viewer.ts         # Web dashboard
├── benchmark-results.txt # Test results
└── package.json
```

## 🎯 Real-World Use Cases

### Scenario 1: High-Volume Streaming
**Problem**: Handling millions of messages/second with limited bandwidth
**Solution**: Use `toon.gzip` to reduce payload by 89% while maintaining acceptable latency

### Scenario 2: Real-Time Analytics
**Problem**: Need sub-50ms message delivery for real-time dashboards
**Solution**: Use `toon.raw` for 58% faster E2E latency

### Scenario 3: IoT Data Collection
**Problem**: Thousands of edge devices with poor connectivity
**Solution**: Use `toon.gzip` to minimize data transfer while device CPU encodes efficiently

### Scenario 4: Legacy System Migration
**Problem**: Gradual migration from JSON to binary format
**Solution**: Run this benchmark to quantify performance gains and make business case

## 📊 Data Transferred in Test

- **Messages per mode**: 30
- **Raw message size**: ~559 KB each
- **Total raw data**: ~67 MB across all 4 modes
- **Total compressed (gzip)**: ~7 MB
- **Bandwidth saved**: 60 MB per benchmark run
- **Test duration**: ~2-3 minutes

## 🔍 Metrics Explained in Detail

### E2E Latency Components
```
Total E2E = Producer Processing Time
          + Network Transmission Time
          + Broker Processing Time
          + Network Reception Time
          + Consumer Processing Time
```

### Decode Time
- **JSON**: Parse text, validate structure
- **TOON**: Decompress (if gzip), deserialize binary

### Compression Ratio
```
Ratio = Compressed Size / Original Size
89% reduction = Original 100 units → Compressed 11 units
```

## 🚦 Expected Results

Based on standard Kafka/Redpanda with sample data:

| Metric | Expected Range |
|--------|-----------------|
| E2E Latency (json.raw) | 40-60 ms |
| E2E Latency (toon.raw) | 15-25 ms |
| Decode Time (json) | 2-4 ms |
| Decode Time (toon) | 0.5-1.5 ms |
| Gzip Compression Ratio | 85-95% |

*Results vary based on message size, system resources, and Kafka configuration*

## 📝 Output Files

### benchmark-results.txt
Detailed results file containing:
- Test configuration and metadata
- Results table with all metrics
- Performance analysis
- Recommendations
- Raw consumer output

Format:
```
KAFKA/REDPANDA BENCHMARK REPORT
Generated: [timestamp]
Messages per mode: 30

BENCHMARK RESULTS TABLE
Mode    | Count | Avg E2E (ms) | Avg Decode (ms)
json.raw | 30   | 45.32        | 2.156
...

ANALYSIS & RECOMMENDATIONS
[Automatic analysis and best practice suggestions]
```

## 🎓 Learning Resources

- **TOON Format**: Binary serialization format optimized for Kafka
- **Gzip Compression**: Trade-off between CPU and bandwidth
- **Kafka Latency**: Understanding end-to-end message flow
- **Message Encoding**: Different serialization strategies

## ⚠️ Limitations

- Results vary based on:
  - Message size (this test uses ~559 KB messages)
  - Network latency and bandwidth
  - System CPU and memory resources
  - Kafka broker configuration
  - Consumer group lag
  
- Single-threaded producer/consumer (not distributed load test)
- Local Kafka instance (no cross-network latency)

## 🤝 Contributing

Improvements welcome:
- Add more encoding formats (Protobuf, Avro)
- Multi-threaded benchmark
- Custom message size configuration
- Network latency simulation

## 📞 Support

Issues or questions:
1. Check `benchmark-results.txt` for detailed error logs
2. Review browser console (F12) for JavaScript errors
3. Verify Docker Kafka is running: `npm run up`
4. Check port 9092 is available

## 📄 License

ISC

---

**Last Updated**: December 24, 2025  
**Version**: 1.0.0  
**Tool**: TOON Format Benchmark for Kafka/Redpanda
