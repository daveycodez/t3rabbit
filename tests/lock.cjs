// Both the test and fake gh can write state.json. Only the owner releases a lock.
const fs = require("node:fs");
module.exports = (dir) => {
  for (let i = 0; ; i++) {
    try { fs.mkdirSync(dir); break; }
    catch (e) {
      if (e.code !== "EEXIST" || i >= 2000) throw e;
      Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 5);
    }
  }
  let held = true;
  return () => { if (held) { held = false; fs.rmdirSync(dir); } };
};
