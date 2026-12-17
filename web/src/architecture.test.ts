import { expect, test } from "bun:test";
import { Glob } from "bun";

/** 各層が import してよい層。app は組み立て役なので制限しない。 */
const allowed: Record<string, string[]> = {
  domain: ["domain"],
  application: ["domain", "application"],
  infrastructure: ["domain", "application", "infrastructure", "gen"],
  presentation: ["domain", "application", "presentation"],
};

test("依存は内側にだけ向く", async () => {
  const violations: string[] = [];
  for await (const path of new Glob("**/*.{ts,tsx}").scan(import.meta.dir)) {
    const ok = allowed[path.split("/")[0]!];
    if (!ok || path.includes(".test.")) continue;
    const source = await Bun.file(`${import.meta.dir}/${path}`).text();
    for (const [, spec] of source.matchAll(/from "([^"]+)"/g)) {
      const layer = spec!.startsWith("@/") ? spec!.split("/")[1]! : null;
      const external = !spec!.startsWith("@/") && !spec!.startsWith(".");
      const pure = path.startsWith("domain") || path.startsWith("application");
      if ((layer && !ok.includes(layer)) || (external && pure)) {
        violations.push(`${path} -> ${spec}`);
      }
    }
  }
  expect(violations).toEqual([]);
});
