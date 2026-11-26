// Runs every Go-recorded conformance fixture against the TypeScript core.

import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync, readdirSync } from "node:fs";
import { join } from "node:path";
import { compare, readFixture, replay } from "./runner.js";

// The fixtures, found from the package directory (npm test runs there).
const dir = join(process.cwd(), "..", "..", "internal", "client", "testdata", "conformance");

const files = readdirSync(dir).filter((f) => f.endsWith(".json")).sort();

test("fixtures exist", () => {
  assert.ok(files.length > 0, "no fixtures in " + dir);
});

for (const f of files) {
  test(f, async () => {
    const want = readFixture(readFileSync(join(dir, f), "utf8"));
    const got = await replay(want);
    const diffs = compare(want, got);
    assert.deepEqual(diffs, [], diffs.join("\n"));
  });
}
