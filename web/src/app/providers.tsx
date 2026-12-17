"use client";

import { createStore, Provider } from "jotai";
import { useState, type ReactNode } from "react";
import { httpClusterCommands } from "@/infrastructure/client/httpClusterCommands";
import { sseClusterFeed } from "@/infrastructure/client/sseClusterFeed";
import { portsAtom } from "@/presentation/atoms/ports";

/** ブラウザ側の依存の組み立て。 */
export function Providers({ children }: { children: ReactNode }) {
  const [store] = useState(() => {
    const s = createStore();
    s.set(portsAtom, { feed: sseClusterFeed, commands: httpClusterCommands });
    return s;
  });
  return <Provider store={store}>{children}</Provider>;
}
