// Runs ../bin/gh and ../bin/t3 for the commands beside this file, one call at a time. Says its port, and ends with its test run.
// To the scripts it is as if each call had a process of its own. They have to be done once they return, so nothing async.
const fs = require("fs"), net = require("net"), path = require("path"), vm = require("vm"), { format } = require("util");
const bin = path.join(__dirname, "../bin"), NAMES = ["process", "console", "require"];
const scripts = Object.fromEntries(["gh", "t3"].map((name) => { const file = path.join(bin, name); return [name, { file, run: vm.compileFunction(fs.readFileSync(file, "utf8").replace(/^#!/, "//"), NAMES, { filename: file }) }]; }));

const call = (name, args) => {
  const { file, run } = scripts[name], out = { stdout: "", stderr: "" }, atExit = [], exit = new Error("exit"); let code;
  const to = (stream) => ({ write: (text) => { out[stream] += text; return true; } }), log = (stream) => (...all) => { out[stream] += `${format(...all)}\n`; };
  // Anything else of `process` is left out, so that a script that needs more fails.
  const its = { argv: [process.execPath, file, ...args], env: process.env, stdout: to("stdout"), stderr: to("stderr"), on: (event, does) => { if (event !== "exit") throw new Error(`No ${event} here`); atExit.push(does); }, exit: (is = 0) => { code ??= is; throw exit; } };
  const attempt = (does) => { try { does(); } catch (error) { if (error !== exit) { code = 1; out.stderr += `${error?.stack ?? error}\n`; } } };
  attempt(() => run(its, { log: log("stdout"), error: log("stderr") }, require));
  for (const does of atExit) attempt(does);
  return { code: code ?? 0, ...out };
};

const server = net.createServer({ allowHalfOpen: true }, (socket) => {
  let got = Buffer.alloc(0);
  socket.on("error", () => {}).on("data", (data) => {
    got = Buffer.concat([got, data]);
    // The name, how many arguments, and those, each with a zero byte after it.
    const parts = got.toString("utf8").split("\0");
    if (parts.length < 3 || parts.length < 3 + Number(parts[1])) return;
    const { code, stdout, stderr } = call(parts[0], parts.slice(2, -1));
    socket.end(`${code}\n${stderr}\0${stdout}`);
  });
});
server.listen(0, "127.0.0.1", () => console.log(server.address().port));
process.stdin.on("end", () => process.exit(0)).resume();
