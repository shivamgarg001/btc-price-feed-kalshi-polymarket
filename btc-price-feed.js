import 'dotenv/config';
import fs from "fs";
import fsp from "fs/promises";
import path from "path";
import zlib from "zlib";
import { pipeline } from "stream/promises";
import fetch from "node-fetch";
import { createClient, decodeReport } from "@chainlink/data-streams-sdk";

const CFG = {
  cfUrl: process.env.CF_MARKET_URL,
  pollIntervalMs: parseInt(process.env.POLL_INTERVAL_MS || "200"),
  httpTimeoutMs: parseInt(process.env.HTTP_TIMEOUT_MS || "1500"),

  apiKey: process.env.CHAINLINK_API_KEY,
  apiSecret: process.env.CHAINLINK_API_SECRET,
  wsEndpoint: process.env.CHAINLINK_WS_URL, // wss://ws.dataengine.chain.link
  endpoint: process.env.CHAINLINK_HTTP_ENDPOINT || "https://api.dataengine.chain.link",
  feedId: process.env.CHAINLINK_FEED_ID,

  outputDir: process.env.OUTPUT_DIR || "./data",
  compression: process.env.ENABLE_COMPRESSION === "true"
};

function utcParts(d) {
  return {
    Y: d.getUTCFullYear(),
    M: String(d.getUTCMonth() + 1).padStart(2, "0"),
    D: String(d.getUTCDate()).padStart(2, "0"),
    H: String(d.getUTCHours()).padStart(2, "0")
  };
}

class TickWriter {
  constructor(feed) {
    this.feed = feed;
    this.currentHour = null;
    this.stream = null;
  }

  rotateIfNeeded() {
    const now = new Date();
    const hour = now.getUTCHours();

    if (this.currentHour === hour) return;

    if (this.stream) {
      this.stream.end();
      if (CFG.compression) this.compressPreviousHour();
    }

    const p = utcParts(now);
    const dir = path.join(CFG.outputDir, this.feed, `${p.Y}`, p.M, p.D);
    fs.mkdirSync(dir, { recursive: true });

    const file = path.join(
      dir,
      `ticks-${p.Y}${p.M}${p.D}-${p.H}.ndjson`
    );

    this.stream = fs.createWriteStream(file, { flags: "a" });
    this.currentHour = hour;
  }

  async compressPreviousHour() {
    const now = new Date();
    now.setUTCHours(now.getUTCHours() - 1);
    const p = utcParts(now);

    const file = path.join(
      CFG.outputDir,
      this.feed,
      `${p.Y}`,
      p.M,
      p.D,
      `ticks-${p.Y}${p.M}${p.D}-${p.H}.ndjson`
    );

    if (!fs.existsSync(file)) return;

    await pipeline(
      fs.createReadStream(file),
      zlib.createGzip(),
      fs.createWriteStream(file + ".gz")
    );

    await fsp.unlink(file);
  }

  write(price) {
    if(this.feed == "kalshi")   console.log(this.feed, price)
    else    console.log("                       ", this.feed, price)
    this.rotateIfNeeded();
    const line = JSON.stringify({
      time: new Date().toISOString(),
      close: price
    }) + "\n";

    this.stream.write(line);
  }
}

const cfWriter = new TickWriter("kalshi");
const clWriter = new TickWriter("polymarket");

//
// CF POLLER
//
async function pollCF() {
  while (true) {
    try {
      const controller = new AbortController();
      setTimeout(() => controller.abort(), CFG.httpTimeoutMs);

      const res = await fetch(CFG.cfUrl, { signal: controller.signal });
      const json = await res.json();

      let price = null;

      if (json?.candlesticks?.["15M"]?.close)
        price = Number(json.candlesticks["15M"].close);
      else if (json?.timeseries?.second?.length)
        price = Number(json.timeseries.second.at(-1));

      if (price) cfWriter.write(price);

    } catch {}

    await new Promise(r => setTimeout(r, CFG.pollIntervalMs));
  }
}

//
// CHAINLINK OFFICIAL SDK STREAM
//
async function startChainlink() {
  const client = createClient({
    apiKey: CFG.apiKey,
    userSecret: CFG.apiSecret,
    endpoint: CFG.endpoint,
    wsEndpoint: CFG.wsEndpoint
  });

  const stream = client.createStream([CFG.feedId]);

  stream.on("report", (report) => {
    try {
      const decoded = decodeReport(report.fullReport, report.feedID);

      const raw = decoded.price;
      const price = Number(raw) / 1e18;

      if (price) clWriter.write(price);
    } catch (err) {}
  });

  stream.on("error", (err) => {
    console.error("Chainlink stream error:", err);
  });

  await stream.connect();
}

//
// START
//
fs.mkdirSync(CFG.outputDir, { recursive: true });

if (CFG.cfUrl) pollCF();
if (CFG.apiKey && CFG.apiSecret && CFG.feedId && CFG.wsEndpoint)
  startChainlink();
else
  console.log("Chainlink not started — missing credentials");