"use client";

import { useAtomValue } from "jotai";
import { eventsAtom } from "../atoms/cluster";
import { describeEvent } from "../labels";

const time = new Intl.DateTimeFormat("ja-JP", {
  hour: "2-digit",
  minute: "2-digit",
  second: "2-digit",
  fractionalSecondDigits: 3,
});

export function EventLog() {
  const events = useAtomValue(eventsAtom);
  return (
    <section className="panel">
      <h2>イベント</h2>
      {events.length === 0 && <p className="empty">まだイベントはありません</p>}
      <ol className="events">
        {events.map((e) => (
          <li key={`${e.nodeId}-${e.timeMs}-${e.seq}`} className={e.type}>
            <time>{time.format(e.timeMs)}</time>
            <b>{e.nodeId}</b>
            <span>T{e.term}</span>
            <p>{describeEvent(e)}</p>
          </li>
        ))}
      </ol>
    </section>
  );
}
