
import { Kafka, CompressionTypes, logLevel } from "kafkajs";
import { BROKERS, CLIENT_ID } from "./config";

export function kafkaClient() {
  console.log("Connecting to Kafka brokers:", BROKERS);
  return new Kafka({
    clientId: CLIENT_ID,
    brokers: BROKERS,
    logLevel: logLevel.DEBUG,
    connectionTimeout: 10000,
    requestTimeout: 10000,
  });
}

export { CompressionTypes };

export function nowNs() {
  const [s, ns] = process.hrtime();
  return BigInt(s) * 1_000_000_000n + BigInt(ns);
}

export function nsToMs(ns: bigint) {
  return Number(ns) / 1_000_000;
}
