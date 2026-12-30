import "./realtime-loader.mjs";
import assert from "node:assert/strict";
import test from "node:test";
import { QueryClient } from "@tanstack/vue-query";

const { RealtimeTelemetryWsManager } =
  await import("../app/services/realtime-ws.service.ts");
const { publishRealtimeSnapshot } =
  await import("../app/composables/shared/useRealtimeWsSubscription.ts");
const { queryKeys } = await import("../app/lib/query-keys.ts");
const personal = { scope: "personal" };
const org = (organizationId) => ({ scope: "organization", organizationId });
const at = Date.parse("2026-12-01T12:00:01Z");

function snapshot({ scope, organizationId, epoch }, totalTokens = 0) {
  const totals = {
    totalTokens,
    requestCount: 0,
    turnCount: 0,
    estimatedCostUsd: 0,
  };
  return {
    type: "snapshot",
    scope,
    organizationId,
    ...(epoch && { epoch, version: 1 }),
    data: {
      generatedAt: new Date(at).toISOString(),
      totals,
      windowMinutes: 30,
      points: Array.from({ length: 30 }, (_, i) => ({
        ...totals,
        bucketStart: new Date(at - 1000 - (29 - i) * 60000).toISOString(),
      })),
      rankings:
        scope === "personal" ? { devices: [], projects: [] } : { members: [] },
    },
  };
}

const delta = (subscription, version) => ({
  ...subscription,
  type: "delta",
  baseVersion: version - 1,
  version,
  data: {
    at: at + version,
    totals: { totalTokens: version },
    points: [[29, version, 0, 0]],
  },
});

const minuteSnapshot = (subscription, totalTokens = 0) => ({
  type: "minute_snapshot",
  scope: subscription.scope,
  ...(subscription.organizationId !== undefined
    ? { organizationId: subscription.organizationId }
    : {}),
  epoch: subscription.epoch,
  version: 1,
  at,
  buckets: totalTokens
    ? [
        [
          "total",
          "",
          Math.floor(at / 60000),
          totalTokens,
          totalTokens * 1000,
          1,
        ],
        ...(subscription.scope === "personal"
          ? [
              [
                "device",
                "device-a",
                Math.floor(at / 60000),
                totalTokens,
                totalTokens * 1000,
                1,
              ],
              [
                "project",
                "project-a",
                Math.floor(at / 60000),
                totalTokens,
                totalTokens * 1000,
                1,
              ],
            ]
          : [
              [
                "member",
                "11",
                Math.floor(at / 60000),
                totalTokens,
                totalTokens * 1000,
                1,
              ],
            ]),
      ]
    : [],
  labels:
    subscription.scope === "personal"
      ? [
          ["device", "device-a", "Mac"],
          ["project", "project-a", "Project A"],
        ]
      : [["member", "11", "Alice"]],
});

const minuteDelta = (subscription, baseVersion, version, totalTokens) => ({
  type: "minute_delta",
  scope: subscription.scope,
  ...(subscription.organizationId !== undefined
    ? { organizationId: subscription.organizationId }
    : {}),
  epoch: subscription.epoch,
  baseVersion,
  version,
  at: at + version,
  buckets: [
    ["total", "", Math.floor(at / 60000), totalTokens, totalTokens * 1000, 1],
    ...(subscription.scope === "personal"
      ? [
          [
            "device",
            "device-a",
            Math.floor(at / 60000),
            totalTokens,
            totalTokens * 1000,
            1,
          ],
          [
            "project",
            "project-a",
            Math.floor(at / 60000),
            totalTokens,
            totalTokens * 1000,
            1,
          ],
        ]
      : [
          [
            "member",
            "11",
            Math.floor(at / 60000),
            totalTokens,
            totalTokens * 1000,
            1,
          ],
        ]),
  ],
  labels: [],
});

function harness(t) {
  const original = globalThis.WebSocket;
  const sockets = [];
  const received = [];
  globalThis.WebSocket = class {
    static OPEN = 1;
    sent = [];
    readyState = 0;
    constructor() {
      sockets.push(this);
    }
    open() {
      this.readyState = 1;
      this.onopen();
    }
    send(raw) {
      this.sent.push(JSON.parse(raw));
    }
    deliver(frame) {
      this.onmessage({ data: JSON.stringify(frame) });
    }
    close() {
      this.readyState = 3;
      this.onclose?.();
    }
  };
  t.mock.timers.enable({ apis: ["setTimeout", "setInterval"] });
  t.after(() => {
    globalThis.WebSocket = original;
  });
  const manager = new RealtimeTelemetryWsManager("https://example.test");
  manager.onSnapshot((msg) => received.push(msg));
  return { sockets, manager, received };
}

test("retained targets replay assembled data and release their last baseline", (t) => {
  const { sockets, manager, received } = harness(t);
  const first = manager.subscribe(personal);
  const [socket] = sockets;
  socket.open();
  const [subscription] = socket.sent;
  assert.equal(subscription.mode, "delta");
  socket.deliver(snapshot(subscription));
  socket.deliver(delta(subscription, 2));
  socket.deliver(delta(subscription, 2));
  assert.equal(received.length, 2);
  let replay;
  const off = manager.onSnapshot((msg) => {
    replay = msg;
  });
  assert.equal(replay.data.totals.totalTokens, 2);
  off();
  replay = null;
  const second = manager.subscribe(personal, (msg) => {
    replay = msg;
  });
  assert.equal(received.length, 2);
  assert.equal(replay.data.totals.totalTokens, 2);
  assert.equal(socket.sent.length, 1);
  first();
  first();
  assert.equal(socket.sent.length, 1);
  second();
  assert.equal(socket.sent[1].type, "unsubscribe");
  manager.subscribe(personal);
  const fresh = socket.sent.at(-1);
  assert.notEqual(fresh.epoch, subscription.epoch);
  socket.deliver(snapshot(subscription, 55));
  socket.deliver(delta(subscription, 3));
  assert.equal(received.at(-1).version, 2);
  socket.deliver(snapshot(fresh, 99));
  assert.equal(received.at(-1).data.totals.totalTokens, 99);
});

test("minute buckets are merged absolutely in the browser and reconnect with a fresh epoch", (t) => {
  const { manager, sockets, received } = harness(t);
  manager.subscribe(personal);
  sockets[0].open();
  const first = sockets[0].sent[0];
  assert.equal(first.bucketMode, "minuteBuckets");
  sockets[0].deliver(minuteSnapshot(first, 1000));
  sockets[0].deliver(minuteDelta(first, 1, 2, 1500));
  sockets[0].deliver(minuteDelta(first, 2, 3, 1600));
  assert.equal(received.at(-1).data.totals.totalTokens, 1600);
  assert.equal(received.at(-1).data.rankings.projects[0].latestTokens, 1600);

  sockets[0].close();
  t.mock.timers.tick(1000);
  assert.equal(sockets.length, 2);
  sockets[1].open();
  const reconnect = sockets[1].sent[0];
  assert.notEqual(reconnect.epoch, first.epoch);
  sockets[1].deliver(minuteSnapshot(reconnect, 1600));
  assert.equal(received.at(-1).data.totals.totalTokens, 1600);
  assert.equal(manager.getLatest(personal).epoch, reconnect.epoch);
});

test("missing baseline, skipped versions, and reordered frames resync just the affected scope", (t) => {
  const { manager, sockets, received } = harness(t);
  manager.subscribe(personal);
  const [socket] = sockets;
  socket.open();
  const stopA = manager.subscribe(org(1));
  manager.subscribe(org(2));
  const [p, a, b] = socket.sent;
  socket.deliver(snapshot(p));
  socket.deliver(snapshot(b));
  socket.deliver(delta(a, 2));
  const recovery = socket.sent.at(-1);
  assert.equal(recovery.organizationId, 1);
  assert.notEqual(a.epoch, recovery.epoch);
  socket.deliver(snapshot(a));
  assert.equal(received.length, 2);
  socket.deliver(snapshot(recovery));
  socket.deliver(delta(recovery, 3));
  const afterGap = socket.sent.at(-1);
  assert.notEqual(recovery.epoch, afterGap.epoch);
  socket.deliver(delta(recovery, 2));
  assert.equal(socket.sent.length, 5);
  socket.deliver(snapshot(afterGap));
  socket.deliver(delta(afterGap, 2));
  socket.deliver(delta(afterGap, 3));
  socket.deliver(delta(afterGap, 2));
  assert.equal(socket.sent.length, 6);
  stopA();
  socket.deliver(snapshot(socket.sent[5]));
  socket.deliver(delta(b, 2));
  assert.equal(received.at(-1).organizationId, 2);
  socket.deliver(delta(p, 2));
  assert.equal(received.at(-1).scope, "personal");
  socket.close();
  t.mock.timers.tick(1000);
  sockets[1].open();
  assert.deepEqual(
    sockets[1].sent.map((s) => s.organizationId),
    [undefined, 2],
  );
  sockets[1].deliver(snapshot(sockets[1].sent[1], 23));
  socket.deliver(delta(b, 3));
  assert.equal(received.at(-1).data.totals.totalTokens, 23);
});

test("legacy snapshots replace data but cannot reintroduce organization projects or devices", (t) => {
  const { manager, sockets, received } = harness(t);
  manager.subscribe(org(3));
  sockets[0].open();
  for (const tokens of [1, 2]) {
    const frame = snapshot(org(3), tokens);
    frame.data.rankings.projects = [{ key: "secret" }];
    frame.data.rankings.devices = [{ key: "private" }];
    sockets[0].deliver(frame);
    assert.deepEqual(received.at(-1).data.rankings, { members: [] });
    assert.equal(received.at(-1).data.totals.totalTokens, tokens);
  }
});

test("late HTTP fallback cannot overwrite WebSocket data in TanStack Query", async () => {
  const queryClient = new QueryClient();
  const key = queryKeys.analytics.organizationRealtime(7);
  const old = Promise.withResolvers();
  const pending = queryClient
    .fetchQuery({ queryKey: key, queryFn: () => old.promise })
    .catch(() => null);
  const live = snapshot(org(7), 100);
  publishRealtimeSnapshot(queryClient, live);
  old.resolve(snapshot(org(7), 1).data);
  await pending;
  assert.deepEqual(queryClient.getQueryData(key), live.data);
  queryClient.clear();
});

test("half-open WebSocket transitions to HTTP fallback on pong timeout and recovers via reconnect", (t) => {
  const { manager, sockets, received } = harness(t);
  const states = [];
  manager.onStatusChange((next) => states.push(next));

  manager.subscribe(personal);
  const [firstSocket] = sockets;
  firstSocket.open();
  const [sub1] = firstSocket.sent;
  firstSocket.deliver(snapshot(sub1, 10));
  assert.equal(manager.getState(), "connected");

  // First heartbeat receives pong -> socket stays healthy and connected
  t.mock.timers.tick(45_000);
  assert.equal(firstSocket.sent.at(-1).type, "ping");
  firstSocket.deliver({ type: "pong", ts: Date.now() });
  t.mock.timers.tick(10_000);
  assert.equal(manager.getState(), "connected");
  assert.equal(sockets.length, 1);

  // Second heartbeat gets NO response (half-open TCP) -> drops stale socket & enters HTTP fallback
  t.mock.timers.tick(35_000);
  assert.equal(firstSocket.sent.at(-1).type, "ping");
  t.mock.timers.tick(10_000);
  assert.equal(firstSocket.readyState, 3);
  assert.equal(manager.getState(), "fallback");
  assert.ok(states.includes("fallback"));

  // Late frames on the detached stale socket are safely ignored
  assert.equal(firstSocket.onmessage, null);

  // Backoff timer opens a replacement socket, re-subscribes, and returns to connected
  t.mock.timers.tick(1_000);
  assert.equal(sockets.length, 2);
  const secondSocket = sockets[1];
  secondSocket.open();
  const [sub2] = secondSocket.sent;
  assert.equal(sub2.type, "subscribe");
  secondSocket.deliver(snapshot(sub2, 42));
  assert.equal(manager.getState(), "connected");
  assert.equal(received.at(-1).data.totals.totalTokens, 42);
});
