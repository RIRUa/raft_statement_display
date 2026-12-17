"use client";

import { useAtomValue, useSetAtom } from "jotai";
import { memberCountAtom, nodesAtom } from "../atoms/cluster";
import { scaleAtom, scalingAtom, setFaultAtom } from "../atoms/commands";
import { conditionIcons, conditionLabels } from "../labels";

export function NodeTable() {
  const nodes = useAtomValue(nodesAtom);
  const members = useAtomValue(memberCountAtom);
  const scaling = useAtomValue(scalingAtom);
  const scale = useSetAtom(scaleAtom);
  const setFault = useSetAtom(setFaultAtom);
  return (
    <section className="panel">
      <div className="title">
        <h2>ノード（{members} 台）</h2>
        <button disabled={scaling !== null} onClick={() => scale("add")}>
          {scaling === "add" ? "Pod を起動して追加中…" : "＋ ノードを追加"}
        </button>
        <button disabled={scaling !== null} onClick={() => scale("remove")}>
          {scaling === "remove" ? "削除中…" : "− 末尾を削除"}
        </button>
      </div>
      <div className="scroll">
        <table>
          <thead>
            <tr>
              <th>ID</th>
              <th>状態</th>
              <th>Term</th>
              <th>投票先</th>
              <th>コミット / 末尾</th>
              <th>障害を起こす</th>
            </tr>
          </thead>
          <tbody>
            {nodes.map(({ id, condition, stale, status, reachable }) => {
              const fault = {
                stopped: status?.stopped ?? false,
                isolated: status?.isolated ?? false,
              };
              return (
                <tr key={id}>
                  <th scope="row">{id}</th>
                  <td className={`state ${condition}`}>
                    <i>{conditionIcons[condition]}</i>{" "}
                    {stale ? "旧 Leader" : conditionLabels[condition]}
                  </td>
                  <td>{status?.term ?? "–"}</td>
                  <td>{status?.votedFor || "–"}</td>
                  <td>
                    {status ? `${status.commitIndex} / ${status.lastLogIndex}` : "–"}
                  </td>
                  <td className="actions">
                    <button
                      disabled={!reachable}
                      aria-pressed={fault.stopped}
                      onClick={() =>
                        setFault({
                          nodeId: id,
                          fault: { ...fault, stopped: !fault.stopped },
                        })
                      }
                    >
                      {fault.stopped ? "復旧" : "停止"}
                    </button>
                    <button
                      disabled={!reachable}
                      aria-pressed={fault.isolated}
                      onClick={() =>
                        setFault({
                          nodeId: id,
                          fault: { ...fault, isolated: !fault.isolated },
                        })
                      }
                    >
                      {fault.isolated ? "再接続" : "分断"}
                    </button>
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
    </section>
  );
}
