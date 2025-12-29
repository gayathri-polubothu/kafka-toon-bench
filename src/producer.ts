
import fs from "fs";
import zlib from "zlib";
import { encode } from "@toon-format/toon"; // TOON encoder
import { kafkaClient, CompressionTypes, nowNs, nsToMs } from "./common";
import { TOPICS, N_MESSAGES } from "./config";

type Mode = "json.raw" | "json.gzip" | "toon.raw" | "toon.gzip";

// minimal envelope: we stamp time for end-to-end measurement
interface Envelope {
  id: string;
  sentNs: string; // bigint as string
  contentType: "application/json" | "text/toon";
  encoding: "identity" | "gzip";
  payload: string | Buffer; // what we actually send
}

const mode: Mode = (process.argv[2] as Mode) || "json.gzip";
const json = JSON.parse(fs.readFileSync("data.json", "utf8"));

interface KafkaMessage {
  key: string;
  value: Buffer;
  headers: {
    "x-id": string;
    "x-sent-ns": string;
    "content-type": Envelope["contentType"];
    "content-encoding": Envelope["encoding"];
  };
}

interface KafkaBatch {
  topic: string;
  compression: number | undefined;
  messages: KafkaMessage[];
}

(async (): Promise<void> => {
  console.log("Producer starting...");
  try {
    const kafka = kafkaClient();
    const admin = kafka.admin();
    const producer = kafka.producer();

    console.log("Connecting admin...");
    await admin.connect();
    console.log("Admin connected");
    // make sure topics exist (idempotent)
    await Promise.all(
      Object.values(TOPICS).map((t: string) =>
        admin.createTopics({ waitForLeaders: true, topics: [{ topic: t, numPartitions: 1, replicationFactor: 1 }] })
      )
    );
    console.log("Topics created/verified");
    await admin.disconnect();

    console.log("Connecting producer...");
    await producer.connect();
    console.log("Producer connected");

    const messages: KafkaBatch[] = [];
    for (let i = 0; i < N_MESSAGES; i++) {
      const id: string = `${mode}-${i}-${Date.now()}`;
      const sentNs: string = nowNs().toString();

      let topic: string = "";
      let contentType: Envelope["contentType"];
      let encoding: Envelope["encoding"];
      let body: string | Buffer;
      let kafkaCompression: number | undefined;

      if (mode.startsWith("json")) {
        contentType = "application/json";
        const jsonText: string = JSON.stringify(json);
        if (mode === "json.raw") {
          topic = TOPICS.JSON_RAW;
          encoding = "identity";
          body = jsonText;
          kafkaCompression = CompressionTypes.None;
        } else {
          topic = TOPICS.JSON_GZIP;
          encoding = "identity"; // we let Kafka compress the batch
          body = jsonText;
          kafkaCompression = CompressionTypes.GZIP;
        }
        // log size stats
        const b: number = Buffer.byteLength(jsonText);
        const g: number = zlib.gzipSync(Buffer.from(jsonText)).length;
        console.log(`[${mode}] sample sizes (bytes): raw=${b}, gzip=${g}`);
      } else {
        contentType = "text/toon";
        const t0: bigint = nowNs();
        const toonText: string = encode(json, { indent: 0 });
        const encMs: number = nsToMs(nowNs() - t0);
        if (mode === "toon.raw") {
          topic = TOPICS.TOON_RAW;
          encoding = "identity";
          body = toonText;
          kafkaCompression = CompressionTypes.None;
        } else {
          topic = TOPICS.TOON_GZIP;
          encoding = "identity";
          body = toonText;
          kafkaCompression = CompressionTypes.GZIP;
        }
        const b: number = Buffer.byteLength(toonText);
        const g: number = zlib.gzipSync(Buffer.from(toonText)).length;
        console.log(`[${mode}] sample sizes (bytes): raw=${b}, gzip=${g}, encodeMs=${encMs.toFixed(3)}`);
      }

      messages.push({
        topic,
        compression: kafkaCompression,
        messages: [
          {
            key: id,
            value: Buffer.isBuffer(body) ? body : Buffer.from(body),
            headers: {
              "x-id": id,
              "x-sent-ns": sentNs,
              "content-type": contentType,
              "content-encoding": "identity",
            },
          },
        ],
      });
    }

    // send sequentially to keep results simple/comparable
    const tSend0: bigint = nowNs();
    for (const batch of messages) {
      await producer.send(batch as any);
    }
    const tSendMs: number = nsToMs(nowNs() - tSend0);
    console.log(`[${mode}] sent ${N_MESSAGES} messages in ${tSendMs.toFixed(2)} ms`);
    await producer.disconnect();
  } catch (err) {
    console.error(err);
    process.exit(1);
  }
})();
