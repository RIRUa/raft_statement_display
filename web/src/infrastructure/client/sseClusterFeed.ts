import type { ClusterFeed } from "@/application/ports";
import type { FeedMessage } from "@/domain/cluster";

/** Server-Sent Events による ClusterFeed。切断時の再接続は EventSource が行う。 */
export const sseClusterFeed: ClusterFeed = {
  subscribe({ onMessage, onConnectionChange }) {
    const source = new EventSource("/api/events");
    source.onopen = () => onConnectionChange(true);
    source.onerror = () => onConnectionChange(false);
    source.onmessage = (e: MessageEvent<string>) =>
      onMessage(JSON.parse(e.data) as FeedMessage);
    return () => source.close();
  },
};
