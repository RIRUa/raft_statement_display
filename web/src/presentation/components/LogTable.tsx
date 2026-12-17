"use client";

import { useAtomValue } from "jotai";
import { nodesAtom } from "../atoms/cluster";

const COLUMNS = 10;

/** 各ノードのログの末尾を index で揃えて並べる。 */
export function LogTable() {
  const nodes = useAtomValue(nodesAtom);
  const last = Math.max(0, ...nodes.map((n) => n.status?.lastLogIndex ?? 0));
  const first = Math.max(1, last - COLUMNS + 1);
  const indexes = Array.from({ length: last - first + 1 }, (_, i) => first + i);
  return (
    <section className="panel wide">
      <h2>ログの複製</h2>
      <div className="scroll">
        <table className="log">
          <thead>
            <tr>
              <th>index</th>
              {indexes.map((i) => (
                <th key={i}>{i}</th>
              ))}
            </tr>
          </thead>
          <tbody>
            {nodes.map((n) => (
              <tr key={n.id}>
                <th scope="row">{n.id}</th>
                {indexes.map((i) => {
                  const e = n.status?.logTail.find((x) => x.index === i);
                  if (!e) return <td key={i} />;
                  const committed = i <= (n.status?.commitIndex ?? 0);
                  return (
                    <td key={i}>
                      <div
                        className={committed ? "entry committed" : "entry"}
                        title={`${e.description}（term ${e.term}・${committed ? "コミット済み" : "未コミット"}）`}
                      >
                        <small>T{e.term}{committed ? " ✓" : ""}</small>
                        {e.description}
                      </div>
                    </td>
                  );
                })}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      <ul className="legend">
        <li><i className="entry committed swatch" />✓ コミット済み</li>
        <li><i className="entry swatch" />未コミット</li>
      </ul>
    </section>
  );
}
