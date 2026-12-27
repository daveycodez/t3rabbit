// Runs ../bin/gh and ../bin/t3 for the commands beside this file, one call at a time. Says its port, and ends with its test run.
// Only for who knows FAKE_TOKEN, as anyone on this computer can reach a port.
// To the scripts it is as if each call had a process of its own. They have to be done once they return, so nothing async.
const crypto = require("crypto"), fs = require("fs"), net = require("net"), path = require("path"), vm = require("vm"), { format } = require("util");
if (!/^[0-9a-f]{64}$/.test(process.env.FAKE_TOKEN ?? "")) throw new Error("FAKE_TOKEN has to be 64 hex digits");
const token = Buffer.from(`${process.env.FAKE_TOKEN}\0`), bin = path.join(__dirname, "../bin"), NAMES = ["process", "console", "require"];
const scripts = new Map(["gh", "t3"].map((name) => { const file = path.join(bin, name); return [name, { file, run: vm.compileFunction(fs.readFileSync(file, "utf8").replace(/^#!/, "//"), NAMES, { filename: file }) }]; }));

const call = (name, args) => {
  const { file, run } = scripts.get(name), out = { stdout: "", stderr: "" }, atExit = [], exit = new Error("exit"); let code;
  const to = (stream) => ({ write: (text) => { out[stream] += text; return true; } }), log = (stream) => (...all) => { out[stream] += `${format(...all)}\n`; };
  // Anything else of `process` is left out, so that a script that needs more fails.
  const its = { argv: [process.execPath, file, ...args], env: process.env, stdout: to("stdout"), stderr: to("stderr"), on: (event, does) => { if (event !== "exit") throw new Error(`No ${event} here`); atExit.push(does); }, exit: (is = 0) => { code ??= is; throw exit; } };
  const attempt = (does) => { try { does(); } catch (error) { if (error !== exit) { code = 1; out.stderr += `${error?.stack ?? error}\n`; } } };
  attempt(() => run(its, { log: log("stdout"), error: log("stderr") }, require));
  for (const does of atExit) attempt(does);
  return { code: code ?? 0, ...out };
};

const server = net.createServer((socket) => {
  let got = Buffer.alloc(0);
  // Only until it has shown the token: a call may take its time.
  socket.setTimeout(30_000, () => socket.destroy());
  socket.on("error", () => {}).on("data", function read(data) {
    got = Buffer.concat([got, data]);
    if (got.length < token.length && !got.includes(0)) return;
    if (got.length < token.length || !crypto.timingSafeEqual(got.subarray(0, token.length), token)) return socket.destroy();
    socket.setTimeout(0);
    // Then the name, how many arguments, and those, each with a zero byte after it.
    const [name, count, ...args] = got.toString("utf8", token.length).split("\0"), last = args.pop();
    if (last === undefined || args.length < Number(count)) return;
    if (!scripts.has(name) || !/^\d+$/.test(count) || args.length > Number(count) || last !== "") return socket.destroy();
    // One call for each connection.
    socket.off("data", read).resume();
    const { code, stdout, stderr } = call(name, args);
    socket.end(`${code}\n${stderr}\0${stdout}`);
  });
});
server.listen(0, "127.0.0.1", () => console.log(server.address().port));
process.stdin.on("end", () => process.exit(0)).resume();
