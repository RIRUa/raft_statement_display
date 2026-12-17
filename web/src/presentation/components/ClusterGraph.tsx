"use client";

import { useAtomValue } from "jotai";
import { useEffect, useRef, type CSSProperties } from "react";
import { PACKET_MS } from "@/domain/cluster";
import { nodesAtom, packetsAtom, type NodeView } from "../atoms/cluster";
import { conditionIcons, conditionLabels } from "../labels";

const W = 640;
const H = 470;
const R = 42;
const RING = R + 7;
const CIRCUMFERENCE = 2 * Math.PI * RING;

interface Point {
  x: number;
  y: number;
}

export function ClusterGraph() {
  const nodes = useAtomValue(nodesAtom);
  const packets = useAtomValue(packetsAtom);
  const at = new Map<string, Point>(
    nodes.map((n, i) => {
      const angle = (2 * Math.PI * i) / nodes.length - Math.PI / 2;
      return [
        n.id,
        { x: W / 2 + 235 * Math.cos(angle), y: H / 2 + 170 * Math.sin(angle) },
      ];
    }),
  );
  const links = nodes.flatMap((a, i) =>
    nodes.slice(i + 1).map((b) => [a, b] as const),
  );

  return (
    <section className="panel graph">
      <h2>クラスタ</h2>
      <svg viewBox={`0 0 ${W} ${H}`} role="img" aria-label="ノード間の通信図">
        {links.map(([a, b]) => {
          const p = at.get(a.id)!;
          const q = at.get(b.id)!;
          const cut = isCut(a) || isCut(b);
          return (
            <line
              key={`${a.id}/${b.id}`}
              className={cut ? "link cut" : "link"}
              x1={p.x}
              y1={p.y}
              x2={q.x}
              y2={q.y}
            />
          );
        })}
        {packets.map((p) => {
          const from = at.get(p.from);
          const to = at.get(p.to);
          if (!from || !to) return null;
          // 破棄された通信は途中で消す。
          const reach = p.dropped ? 0.4 : 1;
          const style = {
            "--x1": `${from.x}px`,
            "--y1": `${from.y}px`,
            "--x2": `${from.x + (to.x - from.x) * reach}px`,
            "--y2": `${from.y + (to.y - from.y) * reach}px`,
            animationDuration: `${PACKET_MS}ms`,
          } as CSSProperties;
          return (
            <circle
              key={p.id}
              className={`packet ${p.dropped ? "dropped" : p.kind}`}
              r={p.kind === "heartbeat" ? 4 : 7}
              style={style}
            />
          );
        })}
        {nodes.map((n) => (
          <NodeMark key={n.id} node={n} at={at.get(n.id)!} />
        ))}
      </svg>
      <ul className="legend">
        <li><i className="dot heartbeat" />ハートビート</li>
        <li><i className="dot entries" />ログ複製</li>
        <li><i className="dot vote" />投票依頼</li>
        <li><i className="dot ballot" />投票</li>
        <li><i className="dot dropped" />破棄</li>
        <li><i className="arc" />選挙タイムアウトまでの残り</li>
      </ul>
    </section>
  );
}

function isCut(n: NodeView): boolean {
  return (
    n.condition === "stopped" ||
    n.condition === "unreachable" ||
    (n.status?.isolated ?? false)
  );
}

function NodeMark({ node, at }: { node: NodeView; at: Point }) {
  const { condition, status } = node;
  const label = node.stale ? "旧 Leader" : conditionLabels[condition];
  return (
    <g className={`node ${condition}`} transform={`translate(${at.x} ${at.y})`}>
      <circle className="body" r={R} />
      <ElectionTimer node={node} />
      <text className="id" y={-14}>{node.id}</text>
      <text className="condition" y={4}>
        {conditionIcons[condition]} {label}
      </text>
      <text className="term" y={21}>
        {condition === "candidate"
          ? `T${status?.term}・${status?.votes.length}票`
          : `term ${status?.term ?? "?"}`}
      </text>
      {status?.isolated && <text className="badge" y={R + 24}>⚡ 分断中</text>}
    </g>
  );
}

/** 残り時間の円弧。毎フレーム動くので、React を通さず DOM を直接更新する。 */
function ElectionTimer({ node }: { node: NodeView }) {
  const ref = useRef<SVGCircleElement>(null);
  const total = node.status?.electionTimeoutMs ?? 0;
  const remaining = node.status?.electionRemainingMs ?? 0;
  const { receivedAt } = node;
  useEffect(() => {
    let frame = 0;
    const draw = () => {
      const left = Math.max(0, remaining - (Date.now() - receivedAt));
      ref.current?.setAttribute(
        "stroke-dashoffset",
        String(CIRCUMFERENCE * (1 - left / total)),
      );
      frame = requestAnimationFrame(draw);
    };
    if (total > 0) draw();
    return () => cancelAnimationFrame(frame);
  }, [total, remaining, receivedAt]);
  if (total === 0 || !node.reachable) return null;
  return (
    <circle
      ref={ref}
      className="timer"
      r={RING}
      transform="rotate(-90)"
      strokeDasharray={CIRCUMFERENCE}
    />
  );
}
