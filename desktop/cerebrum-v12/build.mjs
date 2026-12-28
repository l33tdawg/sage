// Produce a portable offline review copy, reusing CEREBRUM's existing mesh.
import { readFileSync, writeFileSync } from "node:fs";
const read = (path) => readFileSync(new URL(path, import.meta.url), "utf8");
const source = read("../../web/static/js/memory-atlas.js");
const { sampleSurface } = await import(
  "data:text/javascript;base64," + Buffer.from(source).toString("base64")
);
const renderer = source.replace(/export\s*\{[^}]*\};?\s*$/, "");
const packed = Buffer.from(
  sampleSurface(read("../../web/static/assets/brain.obj")),
);
const html = read("shell.html")
  .replace("/*STYLE*/", () => read("style.css"))
  .replace(
    "/*APP*/",
    () =>
      renderer +
      "\n" +
      read("app.js").replace("/*GUIDE*/", () => read("guide.js")),
  )
  .replace("MESH_DATA", () => packed.toString("base64"));
if (!process.argv[2]) throw Error("Pass an output HTML path.");
writeFileSync(process.argv[2], html);
