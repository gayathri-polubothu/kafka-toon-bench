
import { kafkaClient } from "./common";
import { TOPICS } from "./config";
import { decode } from "@toon-format/toon"; // TOON decoder

function parseBigInt(s?: Buffer) {
  if (!s) return undefined;
  try { return BigInt(s.toString()); } catch { return undefined; }
}

interface Stat {
  count: number;
  e2eMs: number;
  decodeMs: number;
}

interface Accumulator {
  (name: string, e2eMs: number, decodeMs: number): void;
}

(async (): Promise<void> => {
  console.log("Consumer starting...");
  try {
    const kafka = kafkaClient();
    const consumer = kafka.consumer({ groupId: "toon-bench-consumers" });
    console.log("Connecting consumer...");
    await consumer.connect();
    console.log("Consumer connected");

    for (const t of Object.values(TOPICS) as string[]) {
      console.log(`Subscribing to topic: ${t}`);
      await consumer.subscribe({ topic: t, fromBeginning: true });
    }
    console.log("Subscriptions complete");

    const stats: Map<string, Stat> = new Map<string, Stat>();

    const acc: Accumulator = (name: string, e2eMs: number, decodeMs: number): void => {
      const s: Stat = stats.get(name) ?? { count: 0, e2eMs: 0, decodeMs: 0 };
      s.count++; s.e2eMs += e2eMs; s.decodeMs += decodeMs;
      stats.set(name, s);
    };

    process.on("SIGINT", (): void => {
      console.log("\n=== SUMMARY ===");
      for (const [k, s] of stats) {
        console.log(
          `${k}: n=${s.count}, avgE2E=${(s.e2eMs/s.count).toFixed(2)} ms, avgDecode=${(s.decodeMs/s.count).toFixed(3)} ms`
        );
      }
      process.exit(0);
    });

    await consumer.run({
      eachMessage: async ({
        topic,
        message,
      }: import("kafkajs").EachMessagePayload): Promise<void> => {
        let sentHeader = message.headers?.["x-sent-ns"];
        if (Array.isArray(sentHeader)) sentHeader = sentHeader[0];
        if (typeof sentHeader === "string") sentHeader = Buffer.from(sentHeader, "utf8");
        const sentNs: bigint | undefined = parseBigInt(sentHeader as Buffer | undefined);
        const name: string = topic.replace("bench.", "");
        let decodeMs = 0;

        if (message.headers?.["content-type"]?.toString().startsWith("application/json")) {
          const t0 = process.hrtime.bigint();
          JSON.parse(message.value!.toString("utf8"));
          decodeMs = Number(process.hrtime.bigint() - t0) / 1_000_000;
        } else {
          const t0 = process.hrtime.bigint();
          decode(message.value!.toString("utf8"));  // TOON -> JSON
          decodeMs = Number(process.hrtime.bigint() - t0) / 1_000_000;
        }

        if (sentNs !== undefined) {
          const now = process.hrtime.bigint();
          const e2eMs = Number(now - sentNs) / 1_000_000; // ms
          acc(name, e2eMs, decodeMs);
          if ((stats.get(name)?.count ?? 0) % 10 === 0) {
            const s = stats.get(name)!;
            console.log(`${name} -> n=${s.count}, avgE2E=${(s.e2eMs/s.count).toFixed(2)} ms, avgDecode=${(s.decodeMs/s.count).toFixed(3)} ms`);
          }
        }
      }
    });
  } catch (err: unknown) {
    console.error("Consumer error:", err);
    process.exit(1);
  }
})();
