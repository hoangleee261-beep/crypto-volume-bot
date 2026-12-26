/**
 * Cloudflare Worker: Telegram Webhook for /jungh command
 *
 * Required Worker Environment Variables (Secrets):
 * - TELEGRAM_BOT_TOKEN: Telegram bot token
 * - GITHUB_TOKEN: GitHub Personal Access Token with `actions:write` / `repo` scope
 */

const ALLOWED_CHAT_ID = "6008736657";
const GITHUB_OWNER = "hoangleee261-beep";
const GITHUB_REPO = "crypto-volume-bot";
const WORKFLOW_FILE = "volume_bot.yml";

export default {
  async fetch(request, env) {
    if (request.method !== "POST") {
      return new Response("Telegram Webhook Worker is running.", { status: 200 });
    }

    try {
      const update = await request.json();
      const msg = update.message || update.edited_message;
      if (!msg || !msg.chat) {
        return new Response("OK", { status: 200 });
      }

      const chatId = String(msg.chat.id);
      if (chatId !== ALLOWED_CHAT_ID) {
        return new Response("OK", { status: 200 });
      }

      const text = String(msg.text || "").trim().toLowerCase();
      const cmd = text.split("@")[0];
      if (cmd !== "/jungh" && cmd !== "jungh") {
        return new Response("OK", { status: 200 });
      }

      const ghUrl = `https://api.github.com/repos/${GITHUB_OWNER}/${GITHUB_REPO}/actions/workflows/${WORKFLOW_FILE}/dispatches`;
      const ghResp = await fetch(ghUrl, {
        method: "POST",
        headers: {
          Authorization: `Bearer ${env.GITHUB_TOKEN}`,
          Accept: "application/vnd.github+json",
          "User-Agent": "Cloudflare-Worker-Telegram-Bot",
          "Content-Type": "application/json",
        },
        body: JSON.stringify({ ref: "main" }),
      });

      const replyText = ghResp.ok
        ? "✅ [JUNGH] Đã nhận lệnh! Đang kích hoạt bot quét trên GitHub Actions, kết quả sẽ gửi về sau ~1-2 phút."
        : `❌ [JUNGH] Không thể kích hoạt GitHub Actions (HTTP ${ghResp.status}). Kiểm tra lại GITHUB_TOKEN.`;

      await fetch(`https://api.telegram.org/bot${env.TELEGRAM_BOT_TOKEN}/sendMessage`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          chat_id: chatId,
          text: replyText,
        }),
      });

      return new Response("OK", { status: 200 });
    } catch (err) {
      return new Response("OK", { status: 200 });
    }
  },
};
