// The process of one service of `config.ts`: reads the file, then runs the `run` of the service it is given, until that throws or
// is done, and says so on the pipe. Taloplex runs it again (`service.rs`): in a new process, so nothing of this one, e.g. a port, is held.
import { writeFileSync } from "node:fs";
import { alive, begin, failed, services } from "taloplex";

function end(why: { error?: string; line?: number }): never {
  try {
    writeFileSync(3, `${JSON.stringify({ op: "ended", ...why })}\n`);
  } catch {
    // Taloplex is gone.
  }
  process.exit(0);
}

const fail = (thrown: unknown) => end(failed(thrown));
process.on("unhandledRejection", fail);
process.on("uncaughtException", fail);

try {
  await import("./config.ts");
  const chosen = services.find((service) => service.id === process.argv[2]);
  if (!chosen) throw new Error("config.ts did not register it this time");
  begin();
  // A loop stops this, and Taloplex ends the process; Taloplex gone ends it too.
  setInterval(() => alive().catch(() => process.exit(0)), 5000);
  await chosen.run();
  end({});
} catch (thrown) {
  fail(thrown);
}
