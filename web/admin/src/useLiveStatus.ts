import { useEffect, useState } from "react";
import { AuthRequiredError, type ApiClient } from "./api";
import type { StatusPayload } from "./types";

export function useLiveStatus(
  api: ApiClient, authNonce: number, revision: number, onError: (message: string) => void
) {
  const [status, setStatus] = useState<StatusPayload | null>(null);

  useEffect(() => {
    const controller = new AbortController();
    const { signal } = controller;
    let timer: number;

    async function load(live: boolean) {
      try {
        const data = await api.getStatus(signal, live);
        if (signal.aborted) return;
        setStatus((previous) => {
          if (!live || !previous) return data;
          const usage = new Map(previous.bots.map((bot) => [bot.bot_id, bot.workspace_usage]));
          return {
            ...data,
            bots: data.bots.map((bot) => ({
              ...bot, workspace_usage: bot.workspace_usage ?? usage.get(bot.bot_id) ?? null,
            })),
          };
        });
      } catch (error) {
        if (signal.aborted) return;
        if (error instanceof AuthRequiredError) {
          setStatus(null);
          onError(error.message);
          return;
        }
        onError((error as Error).message || "获取服务状态失败。");
      }
      timer = window.setTimeout(() => void load(true), 5000);
    }

    void load(false);
    return () => {
      controller.abort();
      window.clearTimeout(timer);
    };
  }, [api, authNonce, revision, onError]);

  return status;
}
