"use client";

import { useAtomValue } from "jotai";
import { connectedAtom, leaderAtom, quorumAtom } from "../atoms/cluster";

export function Summary() {
  const leader = useAtomValue(leaderAtom);
  const quorum = useAtomValue(quorumAtom);
  const connected = useAtomValue(connectedAtom);
  const enough = quorum.voters > 0 && quorum.healthy >= quorum.needed;
  return (
    <header>
      <h1>Raft Monitor</h1>
      <dl className="stats">
        <div>
          <dt>Leader</dt>
          <dd>{leader ? leader.id : "不在"}</dd>
        </div>
        <div>
          <dt>Term</dt>
          <dd>{leader?.term ?? "–"}</dd>
        </div>
        <div>
          <dt>コミット位置</dt>
          <dd>{leader?.commitIndex ?? "–"}</dd>
        </div>
        <div>
          <dt>正常な投票メンバー</dt>
          <dd>
            {quorum.healthy} / {quorum.voters}
            <small className={enough ? "ok" : "bad"}>
              {enough ? "✓ 過半数あり" : "✕ 過半数なし"}（必要 {quorum.needed}）
            </small>
          </dd>
        </div>
      </dl>
      <p className={connected ? "conn ok" : "conn bad"} role="status">
        {connected ? "● 受信中" : "✕ 再接続中…"}
      </p>
    </header>
  );
}
