import { errorPayload } from "../helpers/wire-errors";
import { describe, expect, it } from "vite-plus/test";

import {
  createBufferReader,
  createBufferWriter,
  type BufferWriter,
} from "../../../src/core/buffer";
import { ConnectionError } from "../../../src/core/errors";
import {
  MSG_STREAM_APPEND,
  MSG_STREAM_BEGIN,
  MSG_STREAM_COMMIT,
  MSG_STREAM_READ,
  MSG_STREAM_ROLLBACK,
} from "../../../src/frame/types";
import { createStreamClient, streamNextOffset } from "../../../src/domains/stream/client";
import type { Connection } from "../../../src/client/connection";
import type { StreamFilterSet } from "../../../src/domains/stream/types";
import { classifyStreamSelectorScope } from "../../../src/domains/_routes";
import fixture from "../../../docs/clients/spec/stream-read-conformance.json";

class FakeStreamConnection {
  public lastSignal: AbortSignal | undefined;
  public lastPayload: Uint8Array | undefined;
  public responses = new Map<number, Uint8Array[]>();
  private disconnectListeners = new Set<() => void>();

  constructor(
    private readonly appendMode: "pending" | "success" = "pending",
    private readonly readResponse: Uint8Array = new Uint8Array([0]),
  ) {}

  async request(
    messageType: number,
    payload: Uint8Array,
    signal?: AbortSignal,
  ): Promise<Uint8Array> {
    this.lastPayload = payload;
    this.lastSignal = signal;

    if (signal?.aborted) {
      const error = new Error("The operation was aborted");
      error.name = "AbortError";
      throw error;
    }

    if (messageType === MSG_STREAM_BEGIN) {
      return new Uint8Array([0, 0, 0, 0, 0, 0, 0, 0, 1]);
    }

    const queuedResponse = this.responses.get(messageType)?.shift();
    if (queuedResponse) {
      return queuedResponse;
    }

    if (messageType === MSG_STREAM_APPEND) {
      if (this.appendMode === "success") {
        return new Uint8Array([0]);
      }

      return await new Promise<Uint8Array>((_resolve, reject) => {
        const abort = () => {
          const error = new Error("The operation was aborted");
          error.name = "AbortError";
          reject(error);
        };

        signal?.addEventListener("abort", abort, { once: true });
      });
    }

    if (messageType === MSG_STREAM_READ) {
      return this.readResponse;
    }

    throw new ConnectionError("disconnected");
  }

  onDisconnect(listener: () => void): () => void {
    this.disconnectListeners.add(listener);
    return () => {
      this.disconnectListeners.delete(listener);
    };
  }

  onReconnect(): () => void {
    return () => undefined;
  }

  disconnect(): void {
    for (const listener of this.disconnectListeners) {
      listener();
    }
  }

  respond(messageType: number, response: Uint8Array): void {
    const responses = this.responses.get(messageType);
    if (responses) {
      responses.push(response);
      return;
    }

    this.responses.set(messageType, [response]);
  }
}

describe("StreamClient", () => {
  it.each(fixture.selectors)("uses the $axis axis for $selector", ({ selector, axis }) => {
    expect(classifyStreamSelectorScope(selector)).toBe(axis);
    for (const page of fixture.emptyPages.cases.filter((entry) => entry.axis === axis)) {
      const offset = (last: number | null | undefined) => (last == null ? undefined : BigInt(last));
      const cursor = {
        lastResourceOffset: BigInt(page.lastResourceOffset ?? 0),
        lastAreaOffset: offset(page.lastAreaOffset),
        lastRealmOffset: offset(page.lastRealmOffset),
        lastGlobalOffset: offset(page.lastGlobalOffset),
        hasMore: false,
      };
      expect(streamNextOffset(selector, BigInt(page.fromOffset), cursor)).toBe(
        BigInt(page.nextOffset),
      );
    }
  });

  it("keeps offset zero for an empty resource and advances past an examined event", () => {
    const route = "stream://realm/area/resource";
    const cursor = { lastResourceOffset: 0n, hasMore: false };
    expect(streamNextOffset(route, 0n, cursor)).toBe(0n);
    expect(streamNextOffset(route, 0n, { ...cursor, lastAreaOffset: 0n })).toBe(1n);
  });

  it.each(["stream://*/area/resource", "stream://*/area/*", "stream://*/*/resource"])(
    "continues filtered global selector %s on the global axis",
    (selector) => {
      expect(
        streamNextOffset(selector, 3n, {
          lastResourceOffset: 5n,
          lastAreaOffset: 7n,
          lastRealmOffset: 11n,
          lastGlobalOffset: 13n,
          hasMore: true,
        }),
      ).toBe(14n);
    },
  );

  it("does not fabricate filtered global progress from a narrower cursor axis", () => {
    expect(
      streamNextOffset("stream://*/area/*", 3n, {
        lastResourceOffset: 17n,
        lastAreaOffset: 19n,
        lastRealmOffset: 23n,
        hasMore: true,
      }),
    ).toBe(3n);
  });

  it.each([
    ["stream://realm/*/*", { lastResourceOffset: 17n, hasMore: true }],
    ["stream://realm/area/*", { lastResourceOffset: 17n, hasMore: true }],
  ] as const)("does not fabricate %s progress from a resource cursor", (selector, cursor) => {
    expect(streamNextOffset(selector, 3n, cursor)).toBe(3n);
  });

  it("should invalidate a stream handle given disconnect when the old handle is reused", async () => {
    const connection = new FakeStreamConnection();
    const client = createStreamClient(connection as unknown as Connection);

    const session = await client.begin("stream://realm/area/resource");
    connection.disconnect();

    await expect(
      session.append({ expectedOffset: 0n, body: new Uint8Array([1]) }),
    ).rejects.toMatchObject({
      code: "STREAM_SESSION_CLOSED",
    });
  });

  it("cancels an in-flight stream append request", async () => {
    const connection = new FakeStreamConnection();
    const client = createStreamClient(connection as unknown as Connection);

    const session = await client.begin("stream://realm/area/resource");
    const controller = new AbortController();
    const pending = session.append({
      expectedOffset: 0n,
      body: new Uint8Array([1]),
      signal: controller.signal,
    });

    await Promise.resolve();
    controller.abort();

    await expect(pending).rejects.toHaveProperty("name", "AbortError");
    expect(connection.lastSignal).toBe(controller.signal);
  });

  it("encodes append discriminator options", async () => {
    const connection = new FakeStreamConnection("success");
    const client = createStreamClient(connection as unknown as Connection);

    const session = await client.begin("stream://realm/area/resource");
    const offset = await session.append({
      expectedOffset: 0n,
      body: new Uint8Array([1, 2]),
      discriminator: "proj.alpha",
    });

    expect(offset).toBe(0n);
    const reader = createBufferReader(connection.lastPayload ?? new Uint8Array());
    expect(reader.readU64BE()).toBe(1n);
    expect(reader.readU64BE()).toBe(0n);
    expect(reader.readU32BE()).toBe(2);
    expect(Array.from(reader.readBytes(2))).toEqual([1, 2]);
    expect(reader.readU8()).toBe(0);
    expect(reader.readU8()).toBe(1);
    expect(reader.readString()).toBe("proj.alpha");
    expect(reader.isEOF()).toBe(true);
  });

  it("leaves a stream session usable after a failed commit", async () => {
    const connection = new FakeStreamConnection("success");
    const client = createStreamClient(connection as unknown as Connection);

    const session = await client.begin("stream://realm/area/resource");
    connection.respond(MSG_STREAM_COMMIT, errorPayload(2050, "ExpectedOffsetMismatch"));
    connection.respond(MSG_STREAM_ROLLBACK, new Uint8Array([0]));

    await expect(session.commit({ mode: "Sync" })).rejects.toMatchObject({
      domainCode: 2050,
    });
    expect(session.isOpen()).toBe(true);
    await expect(session.rollback()).resolves.toBeUndefined();
    expect(session.isOpen()).toBe(false);
  });

  it("should roll back an open stream session when asynchronously disposed", async () => {
    // Arrange
    const connection = new FakeStreamConnection("success");
    const client = createStreamClient(connection as unknown as Connection);
    const session = await client.begin("stream://realm/area/resource");
    connection.respond(MSG_STREAM_ROLLBACK, new Uint8Array([0]));

    // Act
    await session[Symbol.asyncDispose]();

    // Assert
    expect(session.isOpen()).toBe(false);
  });

  it("encodes read filter options", async () => {
    const connection = new FakeStreamConnection("success");
    const client = createStreamClient(connection as unknown as Connection);

    const filter: StreamFilterSet = {
      clauses: [{ kind: "Equals", value: "proj.alpha" }],
    };

    const result = await client
      .read("stream://realm/area/resource", {
        fromOffset: 5n,
        mode: "replay",
        batchSize: 10,
        filter,
      })
      .next();

    expect(result.value?.records).toEqual([]);
    const reader = createBufferReader(connection.lastPayload ?? new Uint8Array());
    expect(reader.readRoute()).toBe("stream://realm/area/resource");
    expect(reader.readU64BE()).toBe(5n);
    expect(reader.readU64BE()).toBe(10n);
    expect(reader.readU8()).toBe(0);
    expect(reader.readU8()).toBe(1);
    const filterLength = reader.readU32BE();
    expect(filterLength).toBeGreaterThan(0);
    expect(reader.readBytes(filterLength)).toBeInstanceOf(Uint8Array);
    expect(reader.readU8()).toBe(0);
    expect(reader.readU8()).toBe(0);
    expect(reader.isEOF()).toBe(true);
  });

  it("returns read pages with filtered markers and projects event-only reads", async () => {
    const readResponse = encodeWrappedReadResponse(
      [
        {
          route: "stream://realm/area/resource",
          item: encodeReadEvent({
            offset: 4n,
            areaOffset: 8n,
            realmOffset: 12n,
            body: new Uint8Array([1, 2, 3]),
            timestamp: 99n,
          }),
        },
        {
          route: "stream://realm/area/resource",
          item: encodeReadFiltered(5n, "server_filter"),
        },
      ],
      {
        lastResourceOffset: 5n,
        lastAreaOffset: 8n,
        lastRealmOffset: 12n,
        hasMore: false,
      },
    );
    const connection = new FakeStreamConnection("success", readResponse);
    const client = createStreamClient(connection as unknown as Connection);

    const result = await client
      .read("stream://realm/area/resource", {
        fromOffset: 4n,
        mode: "replay",
        batchSize: 10,
      })
      .next();
    const batch = result.value!;
    expect(batch.items).toHaveLength(2);
    expect(batch.items[0]).toEqual({
      kind: "event",
      route: "stream://realm/area/resource",
      record: {
        route: "stream://realm/area/resource",
        offset: 4n,
        areaOffset: 8n,
        realmOffset: 12n,
        body: new Uint8Array([1, 2, 3]),
        timestamp: 99n,
      },
    });
    expect(batch.items[1]).toEqual({
      kind: "filtered",
      route: "stream://realm/area/resource",
      offset: 5n,
      reason: "server_filter",
    });
    expect(batch).toMatchObject({ fromOffset: 4n, nextOffset: 6n, caughtUp: true });
    expect(batch.records).toHaveLength(1);
    expect(batch.records[0]?.offset).toBe(4n);
    expect(Array.from(batch.records[0]!.body)).toEqual([1, 2, 3]);
  });

  it("returns concrete routes for every wildcard stream read item", async () => {
    const readResponse = encodeWrappedReadResponse(
      [
        {
          route: "stream://realm/area/orders",
          item: encodeReadEvent({
            offset: 0n,
            body: new Uint8Array([1]),
            timestamp: 99n,
          }),
        },
        {
          route: "stream://realm/area/audits",
          item: encodeReadFiltered(1n, "server_filter"),
        },
      ],
      { lastResourceOffset: 1n, lastAreaOffset: 1n, hasMore: false },
    );
    const connection = new FakeStreamConnection("success", readResponse);
    const client = createStreamClient(connection as unknown as Connection);

    const page = (
      await client
        .read("stream://realm/area/*", {
          fromOffset: 0n,
          mode: "replay",
          batchSize: 2,
        })
        .next()
    ).value!;

    expect(page.items[0]).toMatchObject({
      route: "stream://realm/area/orders",
      record: { route: "stream://realm/area/orders" },
    });
    expect(page.items[1]).toMatchObject({ route: "stream://realm/area/audits" });
  });

  it("reports the real status name instead of Unknown(N) on a failed operation", async () => {
    const connection = new FakeStreamConnection("success");
    const client = createStreamClient(connection as unknown as Connection);

    const session = await client.begin("stream://realm/area/resource");
    // Status 7 (ExpectedOffsetMismatch) with no broker-supplied errorMessage
    // — before the fix, client.ts's local checkStatus passed an empty names
    // map to formatStatusName and always fell back to "Unknown(7)".
    connection.respond(MSG_STREAM_COMMIT, errorPayload(2050, "ExpectedOffsetMismatch"));

    await expect(session.commit({ mode: "Sync" })).rejects.toMatchObject({
      domainCode: 2050,
      message: "COMMIT failed: ExpectedOffsetMismatch",
    });
  });

  it("allows one stagnant page and rejects two consecutive stagnant pages", async () => {
    const readResponse = encodeWrappedReadResponse(
      [
        {
          route: "stream://realm/area/resource",
          item: encodeReadEvent({ offset: 0n, body: new Uint8Array([1]), timestamp: 1n }),
        },
      ],
      { lastResourceOffset: 0n, lastAreaOffset: 0n, hasMore: true },
    );
    const connection = new FakeStreamConnection("success", readResponse);
    const client = createStreamClient(connection as unknown as Connection);

    const iterator = client.read("stream://realm/area/resource", {
      fromOffset: 0n,
      mode: "replay",
    });
    await expect(iterator.next()).resolves.toMatchObject({ done: false });
    await expect(iterator.next()).resolves.toMatchObject({ done: false });
    await expect(iterator.next()).rejects.toMatchObject({ code: "STREAM_READ_STALLED" });
  });

  it("returns a lazy batch iterator with an explicit batch size", async () => {
    const readResponse = encodeWrappedReadResponse(
      [
        {
          route: "stream://realm/area/resource",
          item: encodeReadEvent({ offset: 0n, body: new Uint8Array([1]), timestamp: 1n }),
        },
      ],
      { lastResourceOffset: 0n, lastAreaOffset: 0n, hasMore: true },
    );
    const connection = new FakeStreamConnection("success", readResponse);
    const client = createStreamClient(connection as unknown as Connection);

    const iterator = client.read("stream://realm/area/resource", {
      fromOffset: 0n,
      mode: "replay",
      batchSize: 1,
    });
    const first = await iterator.next();
    expect(first.value?.records.map((record: { offset: bigint }) => record.offset)).toEqual([0n]);
    await iterator.return?.();
  });

  it("matches the server stream selector grammar", async () => {
    const connection = new FakeStreamConnection(
      "success",
      encodeWrappedReadResponse([], {
        lastResourceOffset: 0n,
        global: true,
        hasMore: false,
      }),
    );
    const client = createStreamClient(connection as unknown as Connection);
    const realmClient = createStreamClient(
      new FakeStreamConnection(
        "success",
        encodeWrappedReadResponse([], { lastResourceOffset: 0n, hasMore: false }),
      ) as unknown as Connection,
    );

    await expect(
      client.read("stream://**", { fromOffset: 0n, mode: "replay", batchSize: 1 }).next(),
    ).resolves.toBeDefined();
    await expect(
      realmClient
        .read("stream://realm/*/*", { fromOffset: 0n, mode: "replay", batchSize: 1 })
        .next(),
    ).resolves.toBeDefined();
    await expect(
      client.read("stream://*/area/*", { fromOffset: 0n, mode: "replay", batchSize: 1 }).next(),
    ).resolves.toBeDefined();
  });
});

function encodeReadEvent(options: {
  offset: bigint;
  areaOffset?: bigint;
  realmOffset?: bigint;
  body: Uint8Array;
  metadata?: Uint8Array;
  timestamp: bigint;
}): Uint8Array {
  const writer = createBufferWriter(64);
  writer.writeU8(0);
  writer.writeU64BE(options.offset);
  writeOptionalU64(writer, options.areaOffset);
  writeOptionalU64(writer, options.realmOffset);
  writer.writeU32BE(options.body.length);
  writer.writeBytes(options.body);
  writeOptionalBytes(writer, options.metadata);
  writer.writeU64BE(options.timestamp);
  return writer.getBuffer();
}

function writeOptionalU64(writer: BufferWriter, value: bigint | undefined): void {
  if (value === undefined) {
    writer.writeU8(0);
    return;
  }

  writer.writeU8(1);
  writer.writeU64BE(value);
}

function writeOptionalBytes(writer: BufferWriter, value: Uint8Array | undefined): void {
  if (!value) {
    writer.writeU8(0);
    return;
  }

  writer.writeU8(1);
  writer.writeU32BE(value.length);
  writer.writeBytes(value);
}

function encodeReadFiltered(
  offset: bigint,
  reason?: "server_filter" | "permission" | "projection",
): Uint8Array {
  const writer = createBufferWriter(16);
  writer.writeU8(1);
  writer.writeU64BE(offset);
  writer.writeU8(
    reason === undefined ? 0 : reason === "server_filter" ? 1 : reason === "permission" ? 2 : 3,
  );
  return writer.getBuffer();
}

function encodeWrappedReadResponse(
  items: Array<{ route: string; item: Uint8Array }>,
  cursor: {
    lastResourceOffset: bigint;
    lastAreaOffset?: bigint;
    lastRealmOffset?: bigint;
    lastGlobalOffset?: bigint;
    cursorFingerprint?: bigint;
    capturedWatermark?: bigint;
    global?: boolean;
    hasMore: boolean;
  },
): Uint8Array {
  const data = createBufferWriter(256);
  data.writeU32BE(items.length);
  for (const item of items) {
    data.writeRoute(item.route);
    data.writeBytes(item.item);
  }
  data.writeU64BE(cursor.lastResourceOffset);
  data.writeU8(cursor.lastAreaOffset === undefined ? 0 : 1);
  if (cursor.lastAreaOffset !== undefined) {
    data.writeU64BE(cursor.lastAreaOffset);
  }
  data.writeU8(cursor.lastRealmOffset === undefined ? 0 : 1);
  if (cursor.lastRealmOffset !== undefined) {
    data.writeU64BE(cursor.lastRealmOffset);
  }
  if (cursor.global) writeOptionalU64(data, cursor.lastGlobalOffset);
  data.writeU8(cursor.hasMore ? 1 : 0);
  if (cursor.global) {
    writeOptionalU64(data, cursor.cursorFingerprint);
    writeOptionalU64(data, cursor.capturedWatermark);
  }

  const writer = createBufferWriter(320);
  writer.writeU8(0);
  writer.writeU8(0);
  const payload = data.getBuffer();
  writer.writeU32BE(payload.length);
  writer.writeBytes(payload);
  return writer.getBuffer();
}
