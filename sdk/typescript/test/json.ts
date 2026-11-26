// JSON helpers for the conformance runner. Numbers keep their source text,
// so a comparison can tell 1.50 from 1.5, as the Go runner does (design
// section 4.5).

// A JSON number kept as its literal text.
export class Num {
  constructor(readonly text: string) {}
}

export type JValue = null | boolean | string | Num | JValue[] | { [k: string]: JValue };

// parseKeep parses JSON text, keeping every number as a Num.
export function parseKeep(text: string): JValue {
  let i = 0;
  const ws = (): void => {
    while (i < text.length && " \t\r\n".includes(text[i])) i++;
  };
  const fail = (what: string): never => {
    throw new Error(`json: ${what} at ${i}`);
  };
  const value = (): JValue => {
    ws();
    const c = text[i];
    if (c === "{") {
      i++;
      const o: { [k: string]: JValue } = {};
      ws();
      if (text[i] === "}") {
        i++;
        return o;
      }
      for (;;) {
        ws();
        const k = value();
        if (typeof k !== "string") fail("object key");
        ws();
        if (text[i] !== ":") fail("expected :");
        i++;
        o[k as string] = value();
        ws();
        if (text[i] === ",") {
          i++;
          continue;
        }
        if (text[i] === "}") {
          i++;
          return o;
        }
        fail("expected , or }");
      }
    }
    if (c === "[") {
      i++;
      const a: JValue[] = [];
      ws();
      if (text[i] === "]") {
        i++;
        return a;
      }
      for (;;) {
        a.push(value());
        ws();
        if (text[i] === ",") {
          i++;
          continue;
        }
        if (text[i] === "]") {
          i++;
          return a;
        }
        fail("expected , or ]");
      }
    }
    if (c === '"') {
      const start = i;
      i++;
      while (i < text.length && text[i] !== '"') i += text[i] === "\\" ? 2 : 1;
      i++;
      return JSON.parse(text.slice(start, i)) as string;
    }
    if (text.startsWith("true", i)) {
      i += 4;
      return true;
    }
    if (text.startsWith("false", i)) {
      i += 5;
      return false;
    }
    if (text.startsWith("null", i)) {
      i += 4;
      return null;
    }
    const m = /^-?[0-9]+(\.[0-9]+)?([eE][+-]?[0-9]+)?/.exec(text.slice(i));
    if (!m) return fail("unexpected character");
    i += m[0].length;
    return new Num(m[0]);
  };
  const v = value();
  ws();
  if (i !== text.length) fail("trailing text");
  return v;
}

// stringifyKeep writes a parsed tree back, numbers as their source text.
export function stringifyKeep(v: JValue): string {
  if (v instanceof Num) return v.text;
  if (Array.isArray(v)) return "[" + v.map(stringifyKeep).join(",") + "]";
  if (v !== null && typeof v === "object") {
    return "{" + Object.keys(v).map((k) => JSON.stringify(k) + ":" + stringifyKeep(v[k])).join(",") + "}";
  }
  return JSON.stringify(v);
}

// sameJSON compares by structure: key order and whitespace do not matter,
// arrays keep their order, numbers compare by literal text.
export function sameJSON(a: JValue | undefined, b: JValue | undefined): boolean {
  // An absent body matches null, as an empty RawMessage does in Go.
  if (a === undefined) a = null;
  if (b === undefined) b = null;
  if (a instanceof Num) return b instanceof Num && a.text === b.text;
  if (Array.isArray(a)) {
    return Array.isArray(b) && a.length === b.length && a.every((x, i) => sameJSON(x, b[i]));
  }
  if (a !== null && typeof a === "object") {
    if (b === null || typeof b !== "object" || Array.isArray(b) || b instanceof Num) return false;
    const ka = Object.keys(a);
    if (ka.length !== Object.keys(b).length) return false;
    return ka.every((k) => k in b && sameJSON(a[k], b[k]));
  }
  return a === b;
}

// toKeep turns a plain JavaScript value (as the core and the recording host
// hold it) into a tree. A value the core kept as source text (see
// parseExact) is a string and stays one.
export function toKeep(v: unknown): JValue {
  return parseKeep(JSON.stringify(v) ?? "null");
}
