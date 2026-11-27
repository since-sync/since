// Helpers the drivers share: a queue that keeps transactions apart, and a
// SAVEPOINT for a handle that is already inside a transaction.

import type { SqlRunner } from "./driver.js";

// A simple queue so two transactions of this package never overlap on one
// handle.
export class Queue {
  private tail: Promise<unknown> = Promise.resolve();

  run<T>(fn: () => Promise<T>): Promise<T> {
    const next = this.tail.then(fn, fn);
    this.tail = next.catch(() => undefined);
    return next;
  }
}

let savepoints = 0;

// savepoint runs fn inside a SAVEPOINT on r, for a handle that is already
// inside a transaction.
export async function savepoint<T>(r: SqlRunner, fn: (tx: SqlRunner) => Promise<T>): Promise<T> {
  const name = `since_sp_${++savepoints}`;
  await r.exec(`SAVEPOINT ${name}`);
  try {
    const out = await fn(r);
    await r.exec(`RELEASE ${name}`);
    return out;
  } catch (e) {
    await r.exec(`ROLLBACK TO ${name}`);
    await r.exec(`RELEASE ${name}`);
    throw e;
  }
}
