import assert from "node:assert/strict";
import { EventEmitter, once } from "node:events";
import { mkdtemp, rename, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";

import { createClient } from "@cntryl/fitz/node";
import { WebSocketServer } from "ws";

import { awsProvider, azureProvider, googleProvider, projectedProvider } from "./providers.ts";

const audience = "https://fitz.example.com/worker";
const scope = "api://fitz/.default";

function provider(identity: "aws" | "azure", acquire: () => { token: string; expiresAt: number }) {
  if (identity === "aws") {
    return awsProvider(
      {
        async send(command) {
          assert.deepEqual(command.input, {
            Audience: [audience],
            SigningAlgorithm: "RS256",
            DurationSeconds: 300,
          });
          const { token, expiresAt } = acquire();
          return { WebIdentityToken: token, Expiration: new Date(expiresAt), $metadata: {} };
        },
      },
      audience,
    );
  }
  return azureProvider(
    {
      async getToken(scopes) {
        assert.equal(scopes, scope);
        const { token, expiresAt } = acquire();
        return { token, expiresOnTimestamp: expiresAt };
      },
    },
    scope,
  );
}

function hello(session: number): Buffer {
  const frame = Buffer.alloc(57);
  frame.writeUInt16BE(2, 0); // HELLO
  frame.writeUInt8(4, 2); // Wire 3 extensions
  frame.writeUInt32BE(42, 11);
  frame.writeUInt32BE(22, 15);
  frame.writeUInt16BE(3, 19);
  frame.writeUInt32BE(1_048_576, 25);
  frame.writeUInt32BE(64, 29);
  frame.writeBigUInt64BE(BigInt(session), 33);
  frame.writeUInt16BE(1, 41); // Capability extension
  frame.writeUInt32BE(10, 43);
  frame.writeUInt16BE(2, 47);
  frame.writeUInt32BE(1, 49);
  frame.writeUInt32BE(2, 53);
  return frame;
}

function connectToken(frame: Buffer): string {
  assert.equal(frame.readUInt16BE(0), 1);
  assert.equal(frame.readUInt8(2), 4);
  const length = frame.readUInt32BE(27);
  assert.ok(31 + length <= frame.length);
  return frame.toString("utf8", 31, 31 + length);
}

async function peer(protocol: "tcp" | "ws") {
  const tokens: string[] = [];
  let disconnectFirst = () => {};
  const lifecycle = new EventEmitter();
  const firstClosed = once(lifecycle, "closed");

  function accept(frame: Buffer, send: (data: Buffer) => void, close: () => void) {
    tokens.push(connectToken(frame));
    if (tokens.length === 1) disconnectFirst = close;
    send(hello(tokens.length));
  }

  if (protocol === "ws") {
    const server = new WebSocketServer({ host: "127.0.0.1", port: 0 });
    server.on("connection", (socket) => {
      socket.once("close", () => lifecycle.emit("closed"));
      socket.once("message", (body) =>
        accept(
          Buffer.from(body as Buffer),
          (data) => socket.send(data),
          () => socket.terminate(),
        ),
      );
    });
    await once(server, "listening");
    const address = server.address();
    assert.ok(address && typeof address !== "string");
    return {
      endpoint: `ws://127.0.0.1:${address.port}/ws`,
      firstClosed,
      tokens,
      drop: () => disconnectFirst(),
      close: () => {
        for (const socket of server.clients) socket.terminate();
        return new Promise<void>((resolve) => server.close(() => resolve()));
      },
    };
  }

  const sockets = new Set<import("node:net").Socket>();
  const server = createServer((socket) => {
    sockets.add(socket);
    socket.once("close", () => {
      sockets.delete(socket);
      lifecycle.emit("closed");
    });
    let pending = Buffer.alloc(0);
    function read(chunk: Buffer) {
      pending = Buffer.concat([pending, chunk]);
      if (pending.length < 4 || pending.length < 4 + pending.readUInt32BE()) return;
      socket.off("data", read);
      accept(
        pending.subarray(4, 4 + pending.readUInt32BE()),
        (data) => {
          const prefix = Buffer.alloc(4);
          prefix.writeUInt32BE(data.length);
          socket.write(Buffer.concat([prefix, data]));
        },
        () => socket.destroy(),
      );
    }
    socket.on("data", read);
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  return {
    endpoint: `tcp://127.0.0.1:${address.port}`,
    firstClosed,
    tokens,
    drop: () => disconnectFirst(),
    close: () => {
      for (const socket of sockets) socket.destroy();
      return new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

for (const identity of ["aws", "azure"] as const) {
  for (const transport of ["tcp", "ws"] as const) {
    void test(
      `${identity} sends the refreshed token over ${transport} on reconnect`,
      { timeout: 5000 },
      async (t) => {
        const broker = await peer(transport);
        t.after(broker.close);
        const lifecycle = new EventEmitter();
        const reconnected = once(lifecycle, "reconnected");
        let acquisitions = 0;
        const client = createClient({
          url: broker.endpoint,
          tokenProvider: provider(identity, () => ({
            token: ++acquisitions === 1 ? "first-token" : "next-token",
            expiresAt: Date.now() + 60_000,
          })),
          reconnect: { enabled: true, backoffMs: 1, maxAttempts: 1 },
          observability: {
            onLifecycleEvent(event) {
              if (event.event === "reconnect_succeeded") lifecycle.emit("reconnected");
            },
          },
        });
        try {
          await client.connect();
          broker.drop();
          await reconnected;
          assert.deepEqual(broker.tokens, ["first-token", "next-token"]);
        } finally {
          await client.close();
        }
      },
    );

    void test(
      `${identity} acquisition failure sends no CONNECT over ${transport}`,
      { timeout: 5000 },
      async (t) => {
        const broker = await peer(transport);
        t.after(broker.close);
        const client = createClient({
          url: broker.endpoint,
          tokenProvider: provider(identity, () => {
            throw new Error("provider unavailable");
          }),
        });
        try {
          await assert.rejects(client.connect(), /provider unavailable/);
          await broker.firstClosed;
          assert.deepEqual(broker.tokens, []);
        } finally {
          await client.close();
        }
      },
    );
  }

  void test(`${identity} rejects a near-expiry token`, async () => {
    const acquire = provider(identity, () => ({
      token: "near-expiry",
      expiresAt: Date.now() + 15_000,
    }));
    await assert.rejects(async () => acquire(), /no usable token/);
  });
}

void test("Google requests the broker audience from the metadata identity endpoint", async () => {
  const token = `head.${Buffer.from(JSON.stringify({ exp: Math.floor(Date.now() / 1000) + 600 })).toString("base64url")}.signature`;
  const acquire = googleProvider(audience, async (url, init) => {
    assert.equal(
      (url instanceof Request ? new URL(url.url) : new URL(url)).searchParams.get("audience"),
      audience,
    );
    assert.equal(new Headers(init?.headers).get("Metadata-Flavor"), "Google");
    return new Response(token, { headers: { "Metadata-Flavor": "Google" } });
  });
  assert.equal(await acquire(), token);
});

void test("Kubernetes reopens the projected token after atomic file replacement", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "fitz-projected-token-"));
  t.after(() => rm(dir, { recursive: true }));
  const path = join(dir, "token");
  const acquire = projectedProvider(path);
  await writeFile(path, "first-token\n");
  assert.equal(await acquire(), "first-token");
  await writeFile(path + ".next", "next-token");
  await rename(path + ".next", path);
  assert.equal(await acquire(), "next-token");
});
