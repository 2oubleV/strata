// A minimal static file server for tests: serves one directory of JSON files
// on 127.0.0.1, GET only. Used to check that the site reads its data from
// STRATA_DATA_URL exactly as it reads the local snapshot.
//
//   node scripts/serve-static.mjs --dir .scratch/fixture --port 9151

import { createReadStream } from "node:fs";
import { stat } from "node:fs/promises";
import { createServer } from "node:http";
import path from "node:path";

import { option, webRoot } from "./lib.mjs";

const dir = path.resolve(webRoot, option("--dir", ".scratch/fixture"));
const port = Number(option("--port", "9151"));

if (!(port >= 9150 && port <= 9199)) {
  console.error("serve-static: the port must be between 9150 and 9199");
  process.exit(1);
}

const server = createServer(async (request, response) => {
  const name = path.basename(new URL(request.url ?? "/", "http://localhost").pathname);
  const file = path.join(dir, name);
  try {
    if (request.method !== "GET" || !name.endsWith(".json")) throw new Error("not served");
    const info = await stat(file);
    response.writeHead(200, { "content-type": "application/json", "content-length": info.size });
    createReadStream(file).pipe(response);
  } catch {
    response.writeHead(404, { "content-type": "text/plain" });
    response.end("not found\n");
  }
});

server.listen(port, "127.0.0.1", () => {
  console.log(`serve-static: ${dir} on http://127.0.0.1:${port} (pid ${process.pid})`);
});
