import assert from "node:assert/strict";
import { mkdir, mkdtemp, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { join, resolve } from "node:path";
import { test } from "node:test";

import plugin, { notificationService } from "../src/aq_next/static/integrations/quantvista-weixin/index.js";

const CHANNEL = "openclaw-weixin";
const TOKEN = "X".repeat(43);
const EVENT = { channel: CHANNEL, content: "/qv 绑定 0123ABCD", isGroup: false };
// Tencent 2.4.10 sets From, To, and OriginatingTo to the peer and omits SenderId.
const CONTEXT = {
  channelId: CHANNEL,
  accountId: "test-im-bot",
  conversationId: "owner@im.wechat",
  messageId: "provider-message-1",
};

async function fixture(t, callbacks = {}) {
  const requests = [];
  const server = createServer(async (req, res) => {
    let data = "";
    for await (const chunk of req) data += chunk;
    const action = req.url.split("/").at(-1);
    const body = JSON.parse(data);
    requests.push({ action, path: req.url, method: req.method, auth: req.headers.authorization, body });
    const result = await callbacks[action]?.(body) ?? { body: { text: "已绑定个人微信" } };
    if (result.disconnect) return res.destroy();
    res.writeHead(result.status ?? 200, { "Content-Type": "application/json" });
    res.end(JSON.stringify(result.body));
  });
  await new Promise((ready) => server.listen(0, "127.0.0.1", ready));
  t.after(() => new Promise((closed) => server.close(closed)));
  const scratch = resolve(".pytest_cache", "longterm-release", "feedback");
  await mkdir(scratch, { recursive: true });
  const connectionFile = join(await mkdtemp(join(scratch, "weixin-connector-")), "connection.json");
  const connection = { baseUrl: `http://127.0.0.1:${server.address().port}`, token: TOKEN };
  await writeFile(connectionFile, JSON.stringify(connection));
  let hook;
  let service;
  const config = {};
  const warnings = [];
  const api = {
    pluginConfig: { connectionFile },
    on(name, run) {
      assert.equal(name, "before_dispatch");
      hook = run;
    },
    registerService(value) { service = value; },
    runtime: {
      config: { current: () => config },
      channel: {
        outbound: {
          async loadAdapter(id) {
            assert.equal(id, CHANNEL);
            return callbacks.load ? callbacks.load() : { sendText: callbacks.send };
          },
        },
      },
    },
    logger: { warn(message) { warnings.push(message); } },
  };
  plugin.register(api);
  if (callbacks.timing) service = notificationService(api, connectionFile, callbacks.timing);
  return { request: hook, service, requests, connectionFile, connection, config, warnings };
}

test("uses channel-authenticated direct peer and the provider message id", async (t) => {
  const { request, requests } = await fixture(t);
  assert.deepEqual(await request(EVENT, CONTEXT), { handled: true, text: "已绑定个人微信" });
  assert.deepEqual(requests, [{
    action: "message",
    path: "/api/personal-weixin/bridge/message",
    method: "POST",
    auth: `Bearer ${TOKEN}`,
    body: {
      account_id: "test-im-bot",
      sender_id: "owner@im.wechat",
      message_id: "provider-message-1",
      text: "绑定 0123ABCD",
    },
  }]);
});

test("routes plain private questions and binding with their original message ids", async (t) => {
  const { request, requests } = await fixture(t, {
    message: ({ text }) => ({ body: { text: text.startsWith("绑定") ? "已绑定个人微信" : "当前自选有紫金矿业" } }),
  });
  const messages = [
    ["provider-message-1", "绑定 0123ABCD", "已绑定个人微信"],
    ["provider-message-2", "当前自选有哪些", "当前自选有紫金矿业"],
  ];
  for (const [messageId, text, expected] of messages) {
    assert.deepEqual(
      await request({ ...EVENT, content: `  ${text}  ` }, { ...CONTEXT, messageId }),
      { handled: true, text: expected },
    );
  }
  assert.deepEqual(requests.map(({ body }) => body), messages.map(([message_id, text]) => ({
    account_id: CONTEXT.accountId,
    sender_id: CONTEXT.conversationId,
    message_id,
    text,
  })));
});

test("blocks group, mismatched identity and synthetic ids before accessing the bridge", async (t) => {
  const { request, requests } = await fixture(t);
  const plain = { ...EVENT, content: "查询持仓" };
  assert.equal(await request({ ...EVENT, channel: "webchat" }, CONTEXT), undefined);
  assert.equal(await request({ ...EVENT, content: "/qvx hello" }, CONTEXT), undefined);
  assert.equal(await request({ ...EVENT, content: "/help" }, CONTEXT), undefined);
  assert.equal(await request({ ...plain, isGroup: true }, CONTEXT), undefined);
  assert.equal(await request({ ...plain, isGroup: undefined }, CONTEXT), undefined);
  assert.equal(await request({ ...EVENT, content: "  " }, CONTEXT), undefined);
  for (const [event, context, hint] of [
    [{ ...EVENT, isGroup: true }, CONTEXT, /私聊/],
    [plain, { ...CONTEXT, conversationId: "group@chatroom" }, /私聊/],
    [plain, { ...CONTEXT, senderId: "different@im.wechat" }, /私聊/],
    [plain, { ...CONTEXT, messageId: "openclaw-weixin:123456-b5de1eb7" }, /消息编号/],
    [EVENT, { ...CONTEXT, messageId: undefined }, /消息编号/],
    [{ ...EVENT, content: "/qv" }, CONTEXT, /2000/],
  ]) {
    const result = await request(event, context);
    assert.equal(result.handled, true);
    assert.match(result.text, hint);
  }
  assert.deepEqual(requests, []);
});

test("reads the refreshed connection and returns a controlled bridge error", async (t) => {
  const { request, requests, connectionFile, connection } = await fixture(t, {
    message: () => ({ status: 403, body: { error: "PERSONAL_WEIXIN_SENDER_REJECTED" } }),
  });
  assert.match((await request(EVENT, CONTEXT)).text, /未绑定/);
  await writeFile(connectionFile, JSON.stringify({ ...connection, token: "Y".repeat(43) }));
  assert.match((await request(EVENT, CONTEXT)).text, /未绑定/);
  assert.equal(requests[1].auth, `Bearer ${"Y".repeat(43)}`);
  await writeFile(connectionFile, JSON.stringify({ ...connection, baseUrl: "http://localhost:8888" }));
  assert.equal((await request(EVENT, CONTEXT)).handled, true);
  assert.equal(requests.length, 2);
});

test("guides an account switch and an interrupted request without retrying", async (t) => {
  const f = await fixture(t, {
    message: () => ({ status: 409, body: { error: "PERSONAL_WEIXIN_SANDBOX_ACCOUNT_CHANGED" } }),
  });
  const switched = await f.request(EVENT, CONTEXT);
  assert.match(switched.text, /模拟账户已切换.*刷新登录二维码.*绑定当前沙盒账户/);
  assert.equal(f.requests.length, 1);
  const other = await fixture(t, { message: () => ({ status: 503, body: {} }) });
  const interrupted = await other.request(EVENT, CONTEXT);
  assert.match(interrupted.text, /结果待核对.*个人微信会话.*账本.*核对前请勿重发/);
  assert.equal(other.requests.length, 1);
});

test("uses Tencent outbound with the bound peer and records failed channel sends", async (t) => {
  const messages = [];
  let allAcknowledged;
  const acknowledgements = new Promise((ready) => { allAcknowledged = ready; });
  const deliveries = [
    { id: "success", text: "模拟成交一" },
    { id: "empty", text: "模拟成交二" },
    { id: "error", text: "模拟成交三" },
    { id: "suppressed", text: "模拟成交四" },
    { id: "group", text: "模拟成交五", sender_id: "room@chatroom" },
  ].map((item) => ({ account_id: "test-im-bot", sender_id: "owner@im.wechat", ...item }));
  const { service, requests, config } = await fixture(t, {
    poll: () => ({ body: { deliveries } }),
    ack: (body) => {
      if (body.id === "group") allAcknowledged();
      return { body: { ok: true } };
    },
    send: async (params) => {
      messages.push(params);
      if (messages.length === 2) return { channel: CHANNEL, messageId: "" };
      if (messages.length === 3) throw new Error("Weixin rejected send");
      if (messages.length === 4) return { channel: CHANNEL, messageId: "dropped", outcome: "not_sent" };
      return { channel: CHANNEL, messageId: "weixin-id" };
    },
  });
  let deadline;
  try {
    service.start();
    await Promise.race([
      acknowledgements,
      new Promise((_, fail) => { deadline = setTimeout(() => fail(new Error("No ack")), 2_000); }),
    ]);
  } finally {
    clearTimeout(deadline);
    await service.stop();
  }
  assert.equal(messages.length, 4);
  assert.deepEqual(messages[0], {
    cfg: config,
    accountId: "test-im-bot",
    to: "owner@im.wechat",
    text: "模拟成交一",
  });
  assert.deepEqual(requests.map(({ action }) => action), ["poll", "ack", "ack", "ack", "ack", "ack"]);
  assert.deepEqual(requests.slice(1).map(({ body }) => body), [
    { id: "success", ok: true },
    ...["empty", "error", "suppressed", "group"].map((id) => ({ id, ok: false, error: "WEIXIN_DELIVERY_FAILED" })),
  ]);
});

test("routes supported slash commands and claims terminal delivery before sending", async (t) => {
  const id = "TASKRUN-DEADBEEFDEADBEEF";
  let finished;
  const done = new Promise((resolve) => { finished = resolve; });
  const { request, service, requests } = await fixture(t, {
    poll: () => ({ body: { deliveries: [{ id, text: "报告结果", account_id: CONTEXT.accountId,
                                           sender_id: CONTEXT.conversationId }] } }),
    claim: () => ({ body: { claimed: true } }),
    send: async () => ({ channel: CHANNEL, messageId: "test-sent", outcome: "sent" }),
    ack: () => { finished(); return { body: { ok: true } }; },
  });
  const trace = "/trace #DEADBEEFDEADBEEF";
  assert.ok((await request({ ...EVENT, content: trace }, CONTEXT)).handled);
  assert.equal(requests[0].body.text, trace);
  let timeout;
  try {
    service.start();
    await Promise.race([done, new Promise((_, reject) => { timeout = setTimeout(() => reject(new Error("no ack")), 2000); })]);
  } finally {
    clearTimeout(timeout);
    await service.stop();
  }
  assert.deepEqual(requests.map(({ action }) => action), ["message", "poll", "claim", "ack"]);
  assert.deepEqual(requests.at(-1).body, { id, ok: true });
});


test("ambiguous send or claim records one unknown outcome and never replays the task", async (t) => {
  const id = "TASKRUN-DEADBEEFDEADBEEF";
  for (const boundary of ["send", "claim"]) {
    await t.test(boundary, async (sub) => {
      let sends = 0, stored = false, acknowledgements = 0;
      const delivery = { id, text: "隔离研究", account_id: CONTEXT.accountId, sender_id: CONTEXT.conversationId };
      const { request, service, requests, warnings } = await fixture(sub, {
        timing: { pollMs: 15, bridgeMs: 150, reconnectMs: 60, sendMs: 35 },
        poll: () => ({ body: { deliveries: stored ? [] : [delivery] } }),
        claim: () => boundary === "claim" ? { disconnect: true } : { body: { claimed: true } },
        send: () => { sends += 1; return new Promise(() => {}); },
        message: () => ({ body: { text: "持仓：隔离样本" } }),
        ack: ({ error }) => {
          assert.equal(error, "WEIXIN_DELIVERY_UNKNOWN");
          acknowledgements += 1;
          if (acknowledgements === 1) return { disconnect: true };
          stored = true;
          return { body: { ok: true } };
        },
      });
      try {
        service.start();
        assert.match((await request({ ...EVENT, content: "查询持仓" }, CONTEXT)).text, /持仓/);
        const deadline = Date.now() + 1500;
        while ((!stored || requests.filter(row => row.action === "poll").length < 3) && Date.now() < deadline) {
          await new Promise(resolve => setTimeout(resolve, 10));
        }
        assert.equal(stored, true);
        assert.equal(acknowledgements, 2);
        assert.equal(requests.filter(row => row.action === "claim").length, 1);
        assert.equal(sends, boundary === "send" ? 1 : 0);
        assert.deepEqual(service.status(), { hosting: "RUNNING", bridge_poll: "RECENT",
          login: "UNVERIFIED", terminal: "AVAILABLE", delivery: "UNKNOWN" });
        if (boundary === "send") assert.ok(warnings.some(msg => msg.includes("WEIXIN_SEND_TIMEOUT")));
      } finally {
        await service.stop();
      }
      assert.equal(service.status().hosting, "STOPPED");
    });
  }
});


test("reconnect timeout is a bounded pre-claim failure rather than a send", async (t) => {
  const delivery = { id: "TASKRUN-AABBCCDDEEFF1122", text: "隔离研究", account_id: CONTEXT.accountId,
    sender_id: CONTEXT.conversationId };
  let ack;
  const { service, requests, warnings } = await fixture(t, {
    timing: { pollMs: 200, bridgeMs: 150, reconnectMs: 25, sendMs: 500 },
    poll: () => ({ body: { deliveries: [delivery] } }),
    load: () => new Promise(() => {}),
    ack: body => { ack = body; return { body: { ok: true } }; },
  });
  try {
    service.start();
    const deadline = Date.now() + 1000;
    while (!ack && Date.now() < deadline) {
      await new Promise(resolve => setTimeout(resolve, 10));
    }
    assert.deepEqual(ack, { id: delivery.id, ok: false, error: "WEIXIN_DELIVERY_FAILED" });
    assert.ok(!requests.some(row => row.action === "claim"));
    assert.ok(warnings.some(msg => msg.includes("WEIXIN_RECONNECT_TIMEOUT")));
  } finally {
    await service.stop();
  }
});
