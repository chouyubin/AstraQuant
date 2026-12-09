import { readFile } from "node:fs/promises";
import { isAbsolute } from "node:path";

const CHANNEL = "openclaw-weixin";
const PLUGIN = "quantvista-weixin";
const DIRECT_PEER = /^[^:\s@]+@im\.wechat$/;
const SYNTHETIC_MESSAGE_ID = /^openclaw-weixin:\d+-[a-f0-9]{8}$/;
const POLL_INTERVAL_MS = 5_000;
const BRIDGE_TIMEOUT_MS = 5_000;
const MESSAGE_TIMEOUT_MS = 60_000;
const OUTBOUND_RECONNECT_MS = 4_000;
const OUTBOUND_SEND_MS = 12_000;

const bridgeErrors = {
  PERSONAL_WEIXIN_PAIRING_REJECTED: "绑定码无效或已过期。请在 QuantVista 设置中生成新的绑定码。",
  PERSONAL_WEIXIN_SENDER_REJECTED: "当前微信会话未绑定此 QuantVista 沙盒。",
  PERSONAL_WEIXIN_MESSAGE_CONFLICT: "此微信消息编号已被使用。请发送一条新消息。",
  PERSONAL_WEIXIN_TOKEN_REJECTED: "连接已失效，请检查 QuantVista 的个人微信设置。",
  PERSONAL_WEIXIN_SANDBOX_ACCOUNT_CHANGED: "QuantVista 的模拟账户已切换。请打开桌面「设置 → 个人微信」，点击「刷新登录二维码」，扫码后按页面提示绑定当前沙盒账户。",
};
const interruptedMessage = "未收到 QuantVista 回执，结果待核对。请在桌面沙盒的「个人微信会话」和「账本」核对回执或委托，核对前请勿重发。";

function identifier(value) {
  return typeof value === "string" && value.length <= 256 && /^[^\s\p{C}]+$/u.test(value);
}

async function readConnection(path) {
  if (typeof path !== "string" || !isAbsolute(path)) return null;
  let value;
  try {
    value = JSON.parse(await readFile(path, "utf8"));
  } catch (error) {
    if (error.code === "ENOENT") return null;
    throw new Error("WEIXIN_CONNECTION_FILE_UNREADABLE");
  }
  if (value && Object.keys(value).length === 0) return null;
  if (!/^http:\/\/127\.0\.0\.1:[1-9]\d{0,4}$/.test(value?.baseUrl) ||
      Number(value.baseUrl.split(":").at(-1)) > 65535 ||
      !/^[\w-]{43}$/.test(value?.token)) {
    throw new Error("WEIXIN_CONNECTION_FILE_INVALID");
  }
  return value;
}

async function post(connection, route, body, timeout, stopSignal) {
  const timeoutSignal = AbortSignal.timeout(timeout);
  const response = await fetch(`${connection.baseUrl}/api/personal-weixin/bridge/${route}`, {
    method: "POST",
    redirect: "error",
    headers: { Authorization: `Bearer ${connection.token}`, "Content-Type": "application/json" },
    body: JSON.stringify(body),
    signal: stopSignal ? AbortSignal.any([timeoutSignal, stopSignal]) : timeoutSignal,
  });
  const value = await response.json();
  if (!response.ok) {
    const code = typeof value?.error === "string" && Object.hasOwn(bridgeErrors, value.error)
      ? value.error : `WEIXIN_BRIDGE_HTTP_${response.status}`;
    throw new Error(code);
  }
  return value;
}

function messageHandler(path) {
  return async (event, context) => {
    if (event.channel !== CHANNEL || context.channelId !== CHANNEL) return;
    const content = typeof event.content === "string" ? event.content.trim() : "";
    if (!content) return;
    const command = /^\/qv(?:\s+([\s\S]*))?$/u.exec(content);
    const localCommand = /^\/(?:last|trace(?: +#?[A-F0-9]{16})?|memory|new)$/iu.test(content);
    if (!command && (!localCommand && content.startsWith("/") || event.isGroup !== false)) return;
    const reply = (text) => ({ handled: true, text });
    // Tencent 2.4.10 puts the authenticated from_user_id in OriginatingTo and To.
    // The host exposes that peer as conversationId. SenderId can be absent.
    const { accountId, conversationId: senderId, messageId } = context;
    if (event.isGroup !== false || !identifier(senderId) || !DIRECT_PEER.test(senderId) ||
        (context.senderId !== undefined && context.senderId !== senderId)) {
      return reply("请在个人微信的 ClawBot 私聊中发送沙盒指令。");
    }
    if (!identifier(accountId) || !identifier(messageId) || SYNTHETIC_MESSAGE_ID.test(messageId)) {
      return reply("微信未提供可核对的账号或消息编号。请发送一条新消息。");
    }
    const text = command ? command[1]?.trim() : content;
    if (!text || Array.from(text).length > 2_000) {
      return reply("请输入 1 至 2000 个字符的沙盒指令。");
    }
    try {
      const connection = await readConnection(path);
      if (!connection) return reply("请先在 QuantVista 桌面设置中启用个人微信连接。");
      const result = await post(connection, "message", {
        account_id: accountId,
        sender_id: senderId,
        message_id: messageId,
        text,
      }, MESSAGE_TIMEOUT_MS);
      if (typeof result?.text !== "string" || !result.text.trim()) {
        return reply(interruptedMessage);
      }
      return reply(result.text);
    } catch (error) {
      if (Object.hasOwn(bridgeErrors, error.message)) return reply(bridgeErrors[error.message]);
      return reply(interruptedMessage);
    }
  };
}

function boundedOutbound(operation, timeMs, signal, code) {
  return new Promise((resolve, reject) => {
    let timer;
    const finish = (settle, value) => {
      clearTimeout(timer);
      signal.removeEventListener("abort", cancelled);
      settle(value);
    };
    const cancelled = () => finish(reject, new Error("WEIXIN_OUTBOUND_STOPPED"));
    if (signal.aborted) return cancelled();
    signal.addEventListener("abort", cancelled, { once: true });
    timer = setTimeout(() => finish(reject, new Error(code)), timeMs);
    Promise.resolve().then(() => {
      if (signal.aborted) throw new Error("WEIXIN_OUTBOUND_STOPPED");
      return operation();
    }).then(value => finish(resolve, value), error => finish(reject, error));
  });
}

export function notificationService(api, path, {
  pollMs = POLL_INTERVAL_MS, bridgeMs = BRIDGE_TIMEOUT_MS,
  reconnectMs = OUTBOUND_RECONNECT_MS, sendMs = OUTBOUND_SEND_MS,
} = {}) {
  let controller;
  let timer;
  let running;
  const pendingAck = new Map();
  const health = {
    hosting: "IDLE", bridge_poll: "UNOBSERVED", login: "UNVERIFIED",
    terminal: "UNOBSERVED", delivery: "UNOBSERVED",
  };

  async function acknowledge(connection, ack, signal) {
    const result = await post(connection, "ack", ack, bridgeMs, signal);
    if (result?.ok !== true) throw new Error("WEIXIN_ACK_INVALID");
    pendingAck.delete(ack.id);
    health.delivery = ack.ok ? "ACKNOWLEDGED"
      : ack.error === "WEIXIN_DELIVERY_UNKNOWN" ? "UNKNOWN" : "FAILED";
  }

  async function poll(signal) {
    let connection, deliveries;
    try {
      connection = await readConnection(path);
      if (!connection) {
        health.bridge_poll = "NOT_CONFIGURED";
        return;
      }
      ({ deliveries } = await post(connection, "poll", {}, bridgeMs, signal));
      if (!Array.isArray(deliveries)) throw new Error("WEIXIN_DELIVERIES_INVALID");
      health.bridge_poll = "RECENT";
    } catch (error) {
      if (!signal.aborted) health.bridge_poll = "UNAVAILABLE";
      throw error;
    }
    // A late or lost ACK retries only the receipt, never the outbound call.
    const previousIds = new Set();
    for (const [id, saved] of pendingAck) {
      if (saved.accountScope !== connection.token) {
        pendingAck.delete(id);
        continue;
      }
      previousIds.add(id);
      await acknowledge(connection, saved.ack, signal);
    }
    for (const delivery of deliveries) {
      if (signal.aborted) break;
      const { id, account_id: accountId, sender_id: to, text } = delivery;
      if (!identifier(id)) throw new Error("WEIXIN_DELIVERY_ID_INVALID");
      if (previousIds.has(id)) continue; // This poll predates its ACK.
      previousIds.add(id);
      let ack = { id, ok: false, error: "WEIXIN_DELIVERY_FAILED" };
      const claimedRoute = /^TASKRUN-[A-F0-9]{16}$/u.test(id);
      if (claimedRoute) health.terminal = "AVAILABLE";
      if (identifier(accountId) && identifier(to) && DIRECT_PEER.test(to) &&
          typeof text === "string" && text.trim()) {
        let claimRequested = false;
        try {
          const outbound = await boundedOutbound(() => api.runtime.channel.outbound.loadAdapter(CHANNEL),
            reconnectMs, signal, "WEIXIN_RECONNECT_TIMEOUT");
          if (typeof outbound?.sendText !== "function") throw new Error("WEIXIN_ADAPTER_UNAVAILABLE");
          if (claimedRoute) {
            claimRequested = true;
            const claim = await post(connection, "claim", { id }, bridgeMs, signal);
            if (claim?.claimed === false) continue;
            if (claim?.claimed !== true) throw new Error("WEIXIN_CLAIM_UNCONFIRMED");
          }
          const result = await boundedOutbound(() => outbound.sendText({
            cfg: api.runtime.config.current(), accountId, to, text,
          }), sendMs, signal, "WEIXIN_SEND_TIMEOUT");
          if (result?.channel === CHANNEL && identifier(result.messageId) &&
              result.ok !== false && (!result.outcome || result.outcome === "sent")) {
            ack = { id, ok: true };
          } else if (claimedRoute) {
            ack.error = "WEIXIN_DELIVERY_UNKNOWN";
          }
        } catch (error) {
          if (claimRequested) ack.error = "WEIXIN_DELIVERY_UNKNOWN";
          if (!signal.aborted && ["WEIXIN_RECONNECT_TIMEOUT", "WEIXIN_SEND_TIMEOUT"].includes(error.message)) {
            api.logger.warn(`[${PLUGIN}] ${error.message}`);
          }
        }
      }
      if (ack.ok || ack.error === "WEIXIN_DELIVERY_UNKNOWN") {
        pendingAck.set(id, { ack, accountScope: connection.token });
        health.delivery = ack.ok ? "ACK_PENDING" : "UNKNOWN";
      }
      if (signal.aborted) break;
      await acknowledge(connection, ack, signal);
    }
  }

  function tick(signal) {
    running = poll(signal).catch((error) => {
      // The desktop can be closed while OpenClaw keeps running.
      if (!signal.aborted && error.cause?.code !== "ECONNREFUSED" &&
          error.message !== "PERSONAL_WEIXIN_TOKEN_REJECTED") {
        const code = /^WEIXIN_[A-Z0-9_]+$/.test(error.message) ? error.message : "WEIXIN_POLL_FAILED";
        api.logger.warn(`[${PLUGIN}] ${code}`);
      }
    }).finally(() => {
      if (!signal.aborted) {
        timer = setTimeout(() => tick(signal), pollMs);
        timer.unref();
      }
    });
  }

  return {
    id: PLUGIN,
    start() {
      if (controller) return;
      controller = new AbortController();
      health.hosting = "RUNNING";
      tick(controller.signal);
    },
    status() {
      return { ...health }; // A successful bridge poll is not a Weixin login or a delivery receipt.
    },
    async stop() {
      const active = controller;
      active?.abort();
      clearTimeout(timer);
      await running;
      if (controller === active) {
        controller = undefined;
        health.hosting = "STOPPED";
      }
    },
  };
}

export default {
  id: PLUGIN,
  register(api) {
    const path = api.pluginConfig?.connectionFile;
    api.on("before_dispatch", messageHandler(path), { timeoutMs: MESSAGE_TIMEOUT_MS + 5_000 });
    api.registerService(notificationService(api, path));
  },
};
