import { useEffect, useRef, useState } from "react";
import type { ApiClient } from "../api";

interface WorkspaceImageProps {
  api: ApiClient;
  botId: string;
  relPath: string;
  alt: string;
}

export function WorkspaceImage({ api, botId, relPath, alt }: WorkspaceImageProps) {
  const container = useRef<HTMLDivElement>(null);
  const [visible, setVisible] = useState(false);
  const [src, setSrc] = useState("");
  const [failed, setFailed] = useState(false);

  useEffect(() => {
    if (visible || !container.current) return;
    const observer = new IntersectionObserver(([entry]) => {
      if (entry.isIntersecting) setVisible(true);
    });
    observer.observe(container.current);
    return () => observer.disconnect();
  }, [visible]);

  useEffect(() => {
    setSrc("");
    setFailed(false);
    if (!visible) return;
    const controller = new AbortController();
    let objectUrl: string | null = null;
    void api.getWorkspaceImage(botId, relPath, controller.signal).then((blob) => {
      if (controller.signal.aborted) return;
      objectUrl = URL.createObjectURL(blob);
      setSrc(objectUrl);
    }).catch(() => {
      if (!controller.signal.aborted) setFailed(true);
    });
    return () => {
      controller.abort();
      if (objectUrl) URL.revokeObjectURL(objectUrl);
    };
  }, [api, botId, relPath, visible]);

  return (
    <div className="workspace-image" ref={container}>
      {src && !failed ? (
        <img src={src} alt={alt} decoding="async" onError={() => setFailed(true)} />
      ) : (
        <span>{failed ? "无法预览图片" : "加载预览…"}</span>
      )}
    </div>
  );
}
