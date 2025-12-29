
import fs from "fs";
import path from "path";

// Roughly target ~2MB via array size and field lengths
function makeLargeObject() {
  const items = [];
  const N = 5000; // reduced to ~250KB
  for (let i = 0; i < N; i++) {
    items.push({
      id: i,
      name: `Item-${i}`,
      ts: new Date().toISOString(),
      // ~ 30–60 bytes lorem per record
      text: "lorem ipsum dolor sit amet consectetur adipiscing elit",
      value: Math.round(Math.random() * 1e9),
      active: i % 3 !== 0
    });
  }
  return { kind: "demoPayload", version: 1, items };
}

try {
  console.log("Generating data...");
  const data = makeLargeObject();
  console.log(`Created ${data.items.length} items`);
  
  // Write to current working directory
  const out = path.join(process.cwd(), "data.json");
  console.log(`Writing to: ${out}`);
  
  const jsonStr = JSON.stringify(data);
  console.log(`JSON size: ${jsonStr.length} bytes`);
  
  fs.writeFileSync(out, jsonStr);
  console.log(`File written successfully`);
  
  const sizeKB = Buffer.byteLength(jsonStr) / 1024;
  console.log(`Generated ${out} ~ ${sizeKB.toFixed(1)} KB`);
  console.log("Done!");
} catch (error) {
  console.error("Error generating data:", error);
  process.exit(1);
}
