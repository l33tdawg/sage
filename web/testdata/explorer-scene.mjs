const fixture = `<!doctype html><html data-theme="light"><head><link rel="stylesheet" href="/ui/css/sage.css"><link rel="stylesheet" href="/ui/css/memory-explorer.css"></head>
<body><div id="app"></div>
<script src="/ui/js/vendor/preact.umd.js"></script><script src="/ui/js/vendor/preact.hooks.umd.js"></script><script src="/ui/js/vendor/htm.umd.js"></script>
<script src="/ui/js/keyboard-controls.js"></script>
<script>window.html=htm.bind(sageElement);window.framesDrawn=0;
const draw=CanvasRenderingContext2D.prototype.drawImage
CanvasRenderingContext2D.prototype.drawImage=function(...args){window.framesDrawn++;return draw.apply(this,args)}
</script>
<script type="module">
import { MemoryExplorer } from '/ui/js/memory-explorer.js';
preact.render(preact.h(MemoryExplorer,{connect:()=>window.setupRequested=true}),document.querySelector('#app'))
</script></body></html>`;
const graph = {
  nodes: [
    "First observation",
    "Independent review",
    "Unrelated note",
    "Decision <em>approved</em>",
  ].map((content, i) => ({
    id: String(i),
    created_at: `2026-01-0${i + 1}T00:00:00Z`,
    content,
    domain: "Design",
    agent: ["Atlas", "Mira", "Atlas", "Lin"][i],
    status: "committed",
    confidence: 0.85,
    memory_type: "Fact",
  })),
  edges: [
    { source: "3", target: "2", type: "domain" },
    { source: "3", target: "1", type: "parent" },
    { source: "0", target: "1", type: "supports" },
    { source: "3", target: "hidden", type: "supports" },
  ],
  continuation_required: true,
};
function denseScene(size) {
  const nodes = Array.from({ length: size }, (_, i) => ({
    ...graph.nodes[0],
    id: "mem-" + i,
    content: "Finding " + i,
    created_at: new Date(Date.UTC(2026, 0, 1, 0, i)).toISOString(),
  }));
  const edges = nodes.slice(1).flatMap((n, i) =>
    [1, 4, 11]
      .filter((delta) => delta <= i + 1)
      .map((delta) => ({
        source: n.id,
        target: nodes[i + 1 - delta].id,
        type: "supports",
      })),
  );
  return { nodes, edges, continuation_required: true };
}

export { fixture, graph, denseScene };
