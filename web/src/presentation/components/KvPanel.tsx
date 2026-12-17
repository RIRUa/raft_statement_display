"use client";

import { useSetAtom } from "jotai";
import { useState } from "react";
import { kvAtom } from "../atoms/commands";

export function KvPanel() {
  const [key, setKey] = useState("x");
  const [value, setValue] = useState("1");
  const run = useSetAtom(kvAtom);
  return (
    <section className="panel">
      <h2>Key-Value ストア</h2>
      <form
        className="kv"
        onSubmit={(e) => {
          e.preventDefault();
          void run({ op: "put", key, value });
        }}
      >
        <label>
          キー
          <input value={key} required onChange={(e) => setKey(e.target.value)} />
        </label>
        <label>
          値
          <input value={value} onChange={(e) => setValue(e.target.value)} />
        </label>
        <button className="primary">書き込む</button>
        <button type="button" disabled={!key} onClick={() => run({ op: "get", key })}>
          読み取る
        </button>
        <button type="button" disabled={!key} onClick={() => run({ op: "delete", key })}>
          削除
        </button>
      </form>
    </section>
  );
}
