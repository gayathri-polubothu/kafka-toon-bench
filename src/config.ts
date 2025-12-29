
export const BROKERS = process.env.BROKERS?.split(",") ?? ["localhost:9092"];
export const CLIENT_ID = "toon-bench";
export const GROUP_ID = "toon-bench-consumers";

// Topics (one per mode)
export const TOPICS = {
  JSON_RAW: "bench.json.raw",
  JSON_GZIP: "bench.json.gzip",
  TOON_RAW: "bench.toon.raw",
  TOON_GZIP: "bench.toon.gzip",
} as const;

// Number of messages per mode (tweak)
export const N_MESSAGES = Number(process.env.N || 30);
``
