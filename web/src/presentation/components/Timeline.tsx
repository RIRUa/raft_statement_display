"use client";

import { useAtomValue } from "jotai";
import { HISTORY_MS, type Span } from "@/domain/cluster";
import { clockAtom, historyAtom, nodesAtom } from "../atoms/cluster";
import { conditionLabels } from "../labels";

/** 各ノードの役割の移り変わり。横軸は直近 60 秒。 */
export function Timeline() {
  const nodes = useAtomValue(nodesAtom);
  const history = useAtomValue(historyAtom);
  const now = useAtomValue(clockAtom);
  const start = now - HISTORY_MS;
  const percent = (t: number) =>
    Math.min(100, Math.max(0, ((t - start) / HISTORY_MS) * 100));

  const bar = (s: Span) => {
    const left = percent(s.from);
    const width = percent(s.to ?? now) - left;
    if (width <= 0) return null;
    const seconds = (((s.to ?? now) - s.from) / 1000).toFixed(1);
    return (
      <div
        key={s.from}
        className={`span ${s.condition}`}
        style={{ left: `${left}%`, width: `${width}%` }}
        title={`${conditionLabels[s.condition]}・term ${s.term}・${seconds} 秒`}
      >
        {width > 6 && `T${s.term}`}
      </div>
    );
  };

  return (
    <section className="panel">
      <h2>役割の推移（直近 60 秒）</h2>
      <div className="lanes">
        {nodes.map((n) => (
          <div className="lane" key={n.id}>
            <span>{n.id}</span>
            <div className="track">{(history[n.id] ?? []).map(bar)}</div>
          </div>
        ))}
        <div className="lane axis">
          <span />
          <div>
            <span>60 秒前</span>
            <span>30 秒前</span>
            <span>現在</span>
          </div>
        </div>
      </div>
      <ul className="legend">
        {(["leader", "candidate", "follower", "learner", "stopped"] as const).map(
          (c) => (
            <li key={c}>
              <i className={`span swatch ${c}`} />
              {c === "stopped" ? "停止・接続不可" : conditionLabels[c]}
            </li>
          ),
        )}
      </ul>
    </section>
  );
}
