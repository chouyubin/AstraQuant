import { readFile } from "node:fs/promises";
import { isAbsolute } from "node:path";

const CHANNEL = "openclaw-weixin";
const PLUGIN = "quantvista-weixin";
const DIRECT_PEER = /^[^:\s@]+@im\.wechat$/;
const SYNTHETIC_MESSAGE_ID = /^openclaw-weixin:\d+-[a-f0-9]{8}$/;
const POLL_INTERVAL_MS = 5_000;
const BRIDGE_TIMEOUT_MS = 5_000;
const MESSAGE_TIMEOUT_MS = 60_000;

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

function notificationService(api, path) {
  let controller;
  let timer;
  let running;
  const sentAwaitingAck = new Map();

  async function poll(signal) {
    const connection = await readConnection(path);
    if (!connection) return;
    for (const [id, saved] of sentAwaitingAck) {
      if (saved.accountScope !== connection.token) {
        sentAwaitingAck.delete(id);
        continue;
      }
      if ((await post(connection, "ack", { id, ok: true }, BRIDGE_TIMEOUT_MS, signal))?.ok === true) {
        sentAwaitingAck.delete(id);
      }
    }
    const { deliveries } = await post(connection, "poll", {}, BRIDGE_TIMEOUT_MS, signal);
    if (!Array.isArray(deliveries)) throw new Error("WEIXIN_DELIVERIES_INVALID");
    for (const delivery of deliveries) {
      if (signal.aborted) break;
      const { id, account_id: accountId, sender_id: to, text } = delivery;
      if (!identifier(id)) throw new Error("WEIXIN_DELIVERY_ID_INVALID");
      let ack = { id, ok: false, error: "WEIXIN_DELIVERY_FAILED" };
      if (identifier(accountId) && identifier(to) && DIRECT_PEER.test(to) &&
          typeof text === "string" && text.trim()) {
        // Retain a successful send until the bridge acknowledges it.
        const envelope = JSON.stringify([accountId, to, text]);
        if (sentAwaitingAck.get(id)?.envelope !== envelope) {
          const claimedRoute = /^TASKRUN-[A-F0-9]{16}$/u.test(id);
          let sendStarted = false;
          let claimRequested = false;
          try {
            const outbound = await api.runtime.channel.outbound.loadAdapter(CHANNEL);
            if (typeof outbound?.sendText !== "function") throw new Error("WEIXIN_ADAPTER_UNAVAILABLE");
            if (claimedRoute) {
              claimRequested = true;
              if ((await post(connection, "claim", { id }, BRIDGE_TIMEOUT_MS, signal))?.claimed !== true) continue;
            }
            sendStarted = true;
            const result = await outbound.sendText({
              cfg: api.runtime.config.current(),
              accountId,
              to,
              text,
            });
            if (result?.channel === CHANNEL && identifier(result.messageId) &&
                result.ok !== false && (!result.outcome || result.outcome === "sent")) {
              sentAwaitingAck.set(id, { envelope, accountScope: connection.token });
            } else if (claimedRoute) {
              ack.error = "WEIXIN_DELIVERY_UNKNOWN";
            }
          } catch {
            if (claimRequested && !sendStarted) continue;
            if (claimedRoute && sendStarted) ack.error = "WEIXIN_DELIVERY_UNKNOWN";
          }
        }
        if (sentAwaitingAck.get(id)?.envelope === envelope) ack = { id, ok: true };
      }
      const result = await post(connection, "ack", ack, BRIDGE_TIMEOUT_MS, signal);
      if (result?.ok !== true) throw new Error("WEIXIN_ACK_INVALID");
      sentAwaitingAck.delete(id);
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
        timer = setTimeout(() => tick(signal), POLL_INTERVAL_MS);
        timer.unref();
      }
    });
  }

  return {
    id: PLUGIN,
    start() {
      if (controller) return;
      controller = new AbortController();
      tick(controller.signal);
    },
    async stop() {
      controller?.abort();
      clearTimeout(timer);
      await running;
      controller = undefined;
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
