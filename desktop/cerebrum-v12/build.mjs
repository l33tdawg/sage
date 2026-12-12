// Produce a portable offline review copy, reusing CEREBRUM's existing mesh.
import { readFileSync, writeFileSync } from "node:fs";
const read = (path) => readFileSync(new URL(path, import.meta.url), "utf8");
const vertices = read("../../web/static/assets/brain.obj")
  .split("\n")
  .filter((s) => s.startsWith("v "))
  .map((s) => s.trim().split(/\s+/).slice(1).map(Number));
const centers = [0, 1, 2].map((i) => {
  const a = vertices.map((v) => v[i]);
  return (Math.max(...a) + Math.min(...a)) / 2;
});
// Resample by surface area so dense scan seams don't dominate the projection.
let seed = 42;
function rand() {
  seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
  return seed / 4294967296;
}
const samples = [];
for (const line of read("../../web/static/assets/brain.obj").split("\n")) {
  if (!line.startsWith("f ")) continue;
  const [a, b, c] = line
    .trim()
    .split(/\s+/)
    .slice(1)
    .map((i) => vertices[Number(i) - 1]);
  const u = b.map((x, j) => x - a[j]),
    v = c.map((x, j) => x - a[j]);
  const area =
    Math.hypot(
      u[1] * v[2] - u[2] * v[1],
      u[2] * v[0] - u[0] * v[2],
      u[0] * v[1] - u[1] * v[0],
    ) / 2;
  for (let i = Math.floor(area * 320000 + rand()); i > 0; i--) {
    const t = Math.sqrt(rand()),
      r = rand();
    samples.push(a.map((x, j) => x + t * ((1 - r) * u[j] + r * v[j])));
  }
}
const packed = Buffer.from(
  samples.flatMap((v) =>
    v.map((x, i) => Math.round((x - centers[i]) * 1350) + 128),
  ),
);
const html = read("shell.html")
  .replace("/*STYLE*/", () => read("style.css"))
  .replace("/*APP*/", () =>
    read("app.js").replace("/*GUIDE*/", () => read("guide.js")),
  )
  .replace("MESH_DATA", () => packed.toString("base64"));
if (!process.argv[2]) throw Error("Pass an output HTML path.");
writeFileSync(process.argv[2], html);
