
import { spawn } from "child_process";
import { N_MESSAGES } from "./config";
import * as fs from "fs";
import * as path from "path";

function run(cmd: string, args: string[]) {
  return new Promise<void>((resolve, reject) => {
    const p = spawn(cmd, args, { stdio: "inherit", shell: true });
    p.on("error", err => {
      console.error(`Error running ${cmd}:`, err);
      reject(err);
    });
    p.on("exit", code => {
      if (code !== 0) {
        console.error(`Process exited with code ${code}`);
        reject(new Error(`${cmd} ${args.join(" ")} -> ${code}`));
      } else {
        resolve();
      }
    });
  });
}

(async () => {
  const outputFile = path.join(process.cwd(), "benchmark-results.txt");
  const outputStream = fs.createWriteStream(outputFile, { flags: "w" });
  
  const timestamp = new Date().toISOString();
  
  // Write header and explanation
  outputStream.write(`KAFKA/REDPANDA BENCHMARK REPORT\n`);
  outputStream.write(`${'='.repeat(100)}\n`);
  outputStream.write(`Generated: ${timestamp}\n`);
  outputStream.write(`Messages per mode: ${N_MESSAGES}\n\n`);
  
  outputStream.write(`OVERVIEW:\n`);
  outputStream.write(`--------\n`);
  outputStream.write(`This benchmark compares 4 encoding/compression modes for Kafka message publishing:\n\n`);
  outputStream.write(`1. json.raw    - Raw JSON without compression\n`);
  outputStream.write(`2. json.gzip   - JSON with gzip compression applied by Kafka broker\n`);
  outputStream.write(`3. toon.raw    - TOON format (optimized binary format) without compression\n`);
  outputStream.write(`4. toon.gzip   - TOON format with gzip compression applied by Kafka broker\n\n`);
  
  outputStream.write(`METRICS EXPLAINED:\n`);
  outputStream.write(`------------------\n`);
  outputStream.write(`• n                = Number of messages received\n`);
  outputStream.write(`• avgE2E          = Average End-to-End latency in milliseconds\n`);
  outputStream.write(`                    (Time from when producer sends until consumer receives)\n`);
  outputStream.write(`• avgDecode       = Average decoding time in milliseconds\n`);
  outputStream.write(`                    (Time to parse/decode message from its format back to JSON)\n\n`);
  
  outputStream.write(`INTERPRETATION:\n`);
  outputStream.write(`---------------\n`);
  outputStream.write(`Lower avgE2E = Faster message delivery (better network/broker performance)\n`);
  outputStream.write(`Lower avgDecode = Faster message parsing (better codec efficiency)\n`);
  outputStream.write(`TOON format typically reduces payload size significantly vs JSON\n`);
  outputStream.write(`Gzip adds compression overhead but reduces network bandwidth\n\n`);
  
  outputStream.write(`${'='.repeat(100)}\n\n`);
  
  console.log(`Benchmarking ${N_MESSAGES} msgs per mode...`);
  console.log(`Results will be saved to: ${outputFile}`);
  
  // Start consumer first
  console.log("Starting consumer...");
  const consumer = spawn("npm", ["run", "consume"], { stdio: "pipe", shell: true });
  
  let consumerOutput = "";
  const stats: any = {};
  
  consumer.stdout?.on("data", (data) => {
    const text = data.toString();
    consumerOutput += text;
    console.log(text);
    
    // Parse statistics from consumer output
    const match = text.match(/(\w+\.\w+)\s*->\s*n=(\d+),\s*avgE2E=([\d.]+)\s*ms,\s*avgDecode=([\d.]+)\s*ms/);
    if (match) {
      const [, mode, count, e2e, decode] = match;
      stats[mode] = {
        count: parseInt(count),
        avgE2E: parseFloat(e2e),
        avgDecode: parseFloat(decode)
      };
    }
  });
  
  consumer.stderr?.on("data", (data) => {
    const text = data.toString();
    consumerOutput += text;
    console.error(text);
  });
  
  consumer.on("error", err => {
    console.error("Consumer error:", err);
  });
  
  await new Promise(r => setTimeout(r, 2000));

  for (const mode of ["json.raw","json.gzip","toon.raw","toon.gzip"]) {
    console.log(`\n=== PRODUCING: ${mode} ===`);
    try {
      await run("npm", ["run", "produce", "--", mode]);
    } catch (e) {
      console.error(`Failed to produce ${mode}:`, e);
    }
    await new Promise(r => setTimeout(r, 1500));
  }

  console.log("\nAll messages produced. Stopping consumer...");
  await new Promise(r => setTimeout(r, 500));
  consumer.kill("SIGINT");
  
  await new Promise<void>(resolve => {
    consumer.on("exit", () => resolve());
  });
  
  // Write results table
  outputStream.write(`BENCHMARK RESULTS TABLE\n`);
  outputStream.write(`${'='.repeat(100)}\n\n`);
  
  outputStream.write(`${'Mode'.padEnd(15)} | ${'Count'.padEnd(8)} | ${'Avg E2E (ms)'.padEnd(15)} | ${'Avg Decode (ms)'.padEnd(16)}\n`);
  outputStream.write(`${'-'.repeat(15)}-+-${'-'.repeat(8)}-+-${'-'.repeat(15)}-+-${'-'.repeat(16)}\n`);
  
  const modes = ["json.raw", "json.gzip", "toon.raw", "toon.gzip"];
  for (const mode of modes) {
    if (stats[mode]) {
      const { count, avgE2E, avgDecode } = stats[mode];
      outputStream.write(
        `${mode.padEnd(15)} | ${count.toString().padEnd(8)} | ${avgE2E.toFixed(2).padEnd(15)} | ${avgDecode.toFixed(3).padEnd(16)}\n`
      );
    }
  }
  
  outputStream.write(`\n${'='.repeat(100)}\n\n`);
  
  // Analysis
  outputStream.write(`ANALYSIS & RECOMMENDATIONS:\n`);
  outputStream.write(`---------------------------\n`);
  
  if (stats["toon.raw"] && stats["json.raw"]) {
    const jsonE2E = stats["json.raw"].avgE2E;
    const toonE2E = stats["toon.raw"].avgE2E;
    const e2eImprovement = (((jsonE2E - toonE2E) / jsonE2E) * 100).toFixed(2);
    
    const jsonDecode = stats["json.raw"].avgDecode;
    const toonDecode = stats["toon.raw"].avgDecode;
    const decodeImprovement = (((jsonDecode - toonDecode) / jsonDecode) * 100).toFixed(2);
    
    outputStream.write(`\nTOON vs JSON (uncompressed):\n`);
    outputStream.write(`• E2E Latency: ${e2eImprovement}% ${parseFloat(e2eImprovement) > 0 ? 'FASTER' : 'SLOWER'}\n`);
    outputStream.write(`• Decode Time: ${decodeImprovement}% ${parseFloat(decodeImprovement) > 0 ? 'FASTER' : 'SLOWER'}\n`);
  }
  
  outputStream.write(`\nCompression Impact:\n`);
  outputStream.write(`• Gzip adds encoding/decoding overhead\n`);
  outputStream.write(`• Use gzip when bandwidth is a bottleneck\n`);
  outputStream.write(`• TOON format is already optimized, gzip may have minimal benefit\n`);
  
  outputStream.write(`\n${'='.repeat(100)}\n\n`);
  outputStream.write(`RAW CONSUMER OUTPUT:\n`);
  outputStream.write(`${'='.repeat(100)}\n`);
  outputStream.write(consumerOutput);
  outputStream.write(`\n${'='.repeat(100)}\n`);
  outputStream.write(`Report generated: ${new Date().toISOString()}\n`);
  outputStream.end();
  
  console.log(`\n✅ Detailed results saved to: ${outputFile}`);
})();
