"use client";

import { useAtom } from "jotai";
import { noticeAtom } from "../atoms/commands";
import { ClusterGraph } from "./ClusterGraph";
import { EventLog } from "./EventLog";
import { KvPanel } from "./KvPanel";
import { LogTable } from "./LogTable";
import { NodeTable } from "./NodeTable";
import { Summary } from "./Summary";
import { Timeline } from "./Timeline";

export function Dashboard() {
  return (
    <>
      <Summary />
      <main>
        <div className="column">
          <ClusterGraph />
          <Timeline />
        </div>
        <div className="column">
          <NodeTable />
          <KvPanel />
          <EventLog />
        </div>
        <LogTable />
      </main>
      <NoticeBar />
    </>
  );
}

function NoticeBar() {
  const [notice, setNotice] = useAtom(noticeAtom);
  return (
    <div role="status" className="notice-area">
      {notice && (
        <p className={`notice ${notice.kind}`}>
          <span>
            {notice.kind === "error" ? "✕ " : "✓ "}
            {notice.text}
          </span>
          <button onClick={() => setNotice(null)}>閉じる</button>
        </p>
      )}
    </div>
  );
}
