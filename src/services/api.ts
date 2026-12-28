// API 请求封装
import type { ChatMessage } from "@/types/message";
import type { StreamEvent } from "@/types/api";

const CHAT_IDLE_TIMEOUT_SECONDS = 180;
const CHAT_STAGE_TIMEOUT_SECONDS = 600;

export async function getReactTS_Template(): Promise<
  Record<string, { code: string }>
> {
  const response = await fetch("/api/templates/react-ts");
  if (!response.ok) {
    throw new Error("Failed to fetch template");
  }
  return response.json();
}

/**
 * generateApp (Stream)
 *
 * 调用后端 /api/chat 接口 (SSE模式)
 * 职责：
 * - 发送对话上下文和项目 ID
 * - 处理 SSE 流式响应，回调 onChunk 更新状态
 */
export async function generateAppStream(
  params: { messages: ChatMessage[]; projectId?: string },
  onChunk: (event: StreamEvent) => void,
): Promise<void> {
  const controller = new AbortController();
  let idleTimer: ReturnType<typeof setTimeout> | undefined;
  let stageTimer: ReturnType<typeof setTimeout> | undefined;
  const resetIdleTimer = () => {
    clearTimeout(idleTimer);
    idleTimer = setTimeout(() => {
      controller.abort(
        new Error("聊天连接超过 " + CHAT_IDLE_TIMEOUT_SECONDS + " 秒未收到数据，请重试。"),
      );
    }, CHAT_IDLE_TIMEOUT_SECONDS * 1000);
  };

  const resetStageTimer = () => {
    clearTimeout(stageTimer);
    stageTimer = setTimeout(() => {
      controller.abort(
        new Error("当前阶段超过 " + CHAT_STAGE_TIMEOUT_SECONDS + " 秒未完成，请重试。"),
      );
    }, CHAT_STAGE_TIMEOUT_SECONDS * 1000);
  };

  resetIdleTimer();
  resetStageTimer();
  try {
    const response = await fetch("/api/chat", {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        Accept: "text/event-stream",
      },
      body: JSON.stringify({
        messages: params.messages,
        projectId: params.projectId,
      }),
      signal: controller.signal,
    });

    if (!response.ok) {
      throw new Error("聊天接口返回 HTTP " + response.status + "。");
    }

    if (!response.body) {
      throw new Error("聊天接口没有返回响应流。");
    }

    const reader = response.body.getReader();
    const decoder = new TextDecoder("utf-8");
    let buffer = "";

    while (true) {
      const { done, value } = await reader.read();
      if (done) {
        controller.signal.throwIfAborted();
        throw new Error("生成完成前连接已断开。请重试。");
      }

      // SSE 心跳与分段传输都表明连接仍在接收数据。
      resetIdleTimer();
      buffer += decoder.decode(value, { stream: true });
      const frames = buffer.split(/\r?\n\r?\n/);
      buffer = frames.pop() ?? "";

      for (const frame of frames) {
        if (!frame.startsWith("data:")) continue;
        const json = frame.slice(5).trim();
        let event: StreamEvent;
        try {
          event = JSON.parse(json);
        } catch (error) {
          console.warn("Failed to parse SSE message:", error);
          continue;
        }

        if (typeof event?.type !== "string") continue;
        if (event.type === "done" || event.type === "error") {
          onChunk(event);
          return;
        }
        resetStageTimer();
        onChunk(event);
      }
    }
  } catch (error) {
    const cause = controller.signal.aborted ? controller.signal.reason : error;
    console.error("Stream error:", cause);
    onChunk({
      type: "error",
      data: {
        message: cause instanceof Error ? cause.message : "无法连接聊天接口。",
      },
    });
  } finally {
    clearTimeout(idleTimer);
    clearTimeout(stageTimer);
    controller.abort();
  }
}

/**
 * generateApp (Legacy) - 已废弃，提醒迁移
 */
export async function generateApp(): Promise<{ message: string }> {
  throw new Error("generateApp is deprecated. Use generateAppStream instead.");
}
