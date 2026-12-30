// Shared between the dashboard and offline design study. The surface is a
// visual reference only. Positions never imply a relationship or a brain region.
function sampleSurface(obj) {
  const vertices = [],
    samples = [];
  let seed = 42;
  const random = () => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    return seed / 4294967296;
  };
  for (const line of obj.split("\n")) {
    if (line.startsWith("v "))
      vertices.push(line.trim().split(/\s+/).slice(1).map(Number));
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
    for (let i = Math.floor(area * 320000 + random()); i > 0; i--) {
      const t = Math.sqrt(random()),
        r = random();
      samples.push(a.map((x, j) => x + t * ((1 - r) * u[j] + r * v[j])));
    }
  }
  if (!samples.length) throw Error("No anatomical surface");
  const centers = [0, 1, 2].map((i) => {
    const values = vertices.map((v) => v[i]);
    return (Math.min(...values) + Math.max(...values)) / 2;
  });
  return Int8Array.from(
    samples.flatMap((v) =>
      v.map((x, i) => Math.round((x - centers[i]) * 1350)),
    ),
  );
}

function isLightTheme() {
  try {
    return document.documentElement.getAttribute("data-theme") === "light";
  } catch {
    return false;
  }
}

// Draw the cortex into a separate buffer only when the camera or theme changes.
// Splat into neighboring pixels to avoid glitter while rotating subpixel dots.
function cortex(points) {
  const layer = document.createElement("canvas");
  const ctx = layer.getContext("2d");
  let frame, previous;
  return (w, h, c, b, u, v, s, lightTheme = false) => {
    const key = [w, h, c, b, u, v, s, lightTheme ? 1 : 0].join(":");
    if (previous === key) return layer;
    previous = key;
    if (!frame || layer.width !== w || layer.height !== h) {
      layer.width = w;
      layer.height = h;
      frame = ctx.createImageData(w, h);
    }
    const pixels = frame.data;
    pixels.fill(0);
    const rCh = lightTheme ? 36 : 130;
    const gCh = lightTheme ? 64 : 194;
    const bCh = lightTheme ? 110 : 255;
    const alphaScale = lightTheme ? 0.48 : 1;
    function splat(offset, intensity) {
      pixels[offset] = rCh;
      pixels[offset + 1] = gCh;
      pixels[offset + 2] = bCh;
      pixels[offset + 3] += intensity * alphaScale;
    }
    for (let i = 0; i < points.length; i += 3) {
      const x = points[i],
        y = points[i + 1],
        z = points[i + 2];
      const depth = z * c - x * b;
      const px = w * 0.5 + (x * c + z * b) * s,
        py = h * 0.5 - (y * u - depth * v) * s;
      if (px < 0 || px >= w - 1 || py < 0 || py >= h - 1) continue;
      const dx = px - (px | 0),
        dy = py - (py | 0),
        at = 4 * ((py | 0) * w + (px | 0));
      const strength =
        (80 + (depth * u + y * v) * 0.53) * Math.min(2.6, s * 0.6);
      splat(at, strength * (1 - dx) * (1 - dy));
      splat(at + 4, strength * dx * (1 - dy));
      splat(at + 4 * w, strength * (1 - dx) * dy);
      splat(at + 4 * w + 4, strength * dx * dy);
    }
    ctx.putImageData(frame, 0, 0);
    return layer;
  };
}
function mountAtlas(canvas, points, onSelect, onProject) {
  const ctx = canvas.getContext("2d"),
    surface = cortex(points);
  const motion = matchMedia("(prefers-reduced-motion: reduce)");
  const abort = new AbortController(),
    opts = { signal: abort.signal };
  const camera = { yaw: 0, pitch: 0, zoom: 1 };
  let spin = false,
    flow = "once",
    opacity = 1,
    onscreen = true;
  let yaw = 0,
    pitch = 0,
    zoom = 1,
    vx = 0,
    vy = 0,
    drag = null,
    raf = 0,
    last = 0,
    layoutStart = -Infinity,
    birth = -Infinity;
  let nodes = [],
    selected,
    arrivals,
    arrivalStart = -Infinity,
    livePulse = null,
    livePulseStart = -Infinity,
    ageLayout = false,
    origins,
    positions = [],
    index = new Map(),
    focus,
    neighbors = new Set(),
    sources = [],
    dense = false,
    projected = false,
    paused = false,
    disposed = false;
  let previousWidth, previousHeight, previousYaw, previousPitch, previousZoom;
  const clamp = (n, min, max) => Math.max(min, Math.min(max, n));
  const schedule = () => {
    if (!raf && !disposed && !paused && onscreen && !document.hidden)
      raf = requestAnimationFrame(paint);
  };
  function paint(now) {
    raf = 0;
    const w = canvas.clientWidth,
      h = canvas.clientHeight;
    if (!w || !h || disposed || document.hidden || !onscreen) return;
    const dt = clamp(now - last, 0, 40);
    last = now;
    const still = motion.matches || paused;
    const scanning = spin && !still && !drag && onscreen;
    // Advance both angles together. Pausing must not undo an arrow-key
    // rotation that was dispatched in the same frame.
    if (scanning) {
      camera.yaw += dt * 0.00011;
      yaw += dt * 0.00011;
    }
    if (still) vx = vy = 0;
    if (!drag && (vx || vy)) {
      // Integrate the decaying velocity over this frame. Using the initial
      // velocity throughout would make identical flicks travel farther at 60 Hz.
      const decay = Math.exp(-dt / 155);
      const travel = 155 * (1 - decay);
      camera.yaw += vx * travel;
      camera.pitch += vy * travel;
      vx *= decay;
      vy *= decay;
      if (Math.abs(vx) + Math.abs(vy) < 0.00004) vx = vy = 0;
    }
    camera.pitch = clamp(camera.pitch, -Math.PI / 2, Math.PI / 2);
    const smooth = still || drag ? 1 : 1 - Math.exp(-dt / 85);
    yaw += (camera.yaw - yaw) * smooth;
    pitch += (camera.pitch - pitch) * smooth;
    zoom += (camera.zoom - zoom) * smooth;
    const moving =
      Math.abs(camera.yaw - yaw) +
        Math.abs(camera.pitch - pitch) +
        Math.abs(camera.zoom - zoom) >
      0.0005;
    if (!moving) {
      yaw = camera.yaw;
      pitch = camera.pitch;
      zoom = camera.zoom;
    }
    const r = Math.min(devicePixelRatio || 1, 2, 1600 / w, 1100 / h);
    const W = Math.max(1, Math.round(w * r)),
      H = Math.max(1, Math.round(h * r));
    if (canvas.width !== W || canvas.height !== H) {
      canvas.width = W;
      canvas.height = H;
    }
    const s = Math.min(w / 315, h / 285) * zoom;
    const c = Math.cos(yaw),
      b = Math.sin(yaw),
      u = Math.cos(pitch),
      v = Math.sin(pitch);
    const lightTheme = isLightTheme();
    ctx.setTransform(r, 0, 0, r, 0, 0);
    ctx.clearRect(0, 0, w, h);
    ctx.globalCompositeOperation = lightTheme ? "source-over" : "screen";
    if (opacity > 0) {
      ctx.globalAlpha = opacity;
      ctx.drawImage(surface(W, H, c, b, u, v, s * r, lightTheme), 0, 0, w, h);
      ctx.globalAlpha = 1;
    }
    const progress = still ? 1 : clamp((now - layoutStart) / 420, 0, 1);
    if (progress === 1) origins = null;
    // A flow pulse moves along fixed geometry. Reproject only for camera,
    // viewport or graph changes and the final frame of a layout transition.
    const reproject =
      !projected ||
      previousWidth !== w ||
      previousHeight !== h ||
      previousYaw !== yaw ||
      previousPitch !== pitch ||
      previousZoom !== zoom;
    if (reproject) {
      const remaining = (1 - progress) ** 3;
      for (let i = 0; i < positions.length; i++) {
        const n = positions[i],
          target = nodes[i].point;
        const start = origins?.get(n.id);
        n.point = start
          ? target.map((value, k) => value + (start[k] - value) * remaining)
          : target;
        const [x, y, z] = n.point,
          depth = z * c - x * b;
        n.x = w / 2 + (x * c + z * b) * s;
        n.y = h / 2 - (y * u - depth * v) * s;
      }
      previousWidth = w;
      previousHeight = h;
      previousYaw = yaw;
      previousPitch = pitch;
      previousZoom = zoom;
      projected = !origins;
    }
    const repeat =
      !still &&
      onscreen &&
      flow === "repeat" &&
      focus?.links.some(
        (link) => link.directed !== false && index.has(link.id),
      );
    const phase =
      still || flow === "off"
        ? 1
        : repeat
          ? (now % 2100) / 2100
          : clamp((now - birth) / 1050, 0, 1);
    if (dense) {
      ctx.globalCompositeOperation = "source-over";
      ctx.strokeStyle = lightTheme ? "#0066cc55" : "#8ddcfa66";
      ctx.lineWidth = 1;
      ctx.beginPath();
    }
    for (const source of sources)
      for (const link of source.links) {
        const peer = index.get(link.id);
        if (!peer) continue;
        const [start, end] = link.out ? [source, peer] : [peer, source];
        // Offset channels perpendicular to their direction. Opposing traffic
        // must not draw two arrows on top of each other.
        const dx = end.x - start.x,
          dy = end.y - start.y;
        const bend = link.channel
          ? Math.min(0.38, 60 / Math.max(1, Math.hypot(dx, dy)))
          : 0;
        const mx = (start.x + end.x) / 2 + dy * bend,
          my =
            (start.y + end.y) / 2 -
            (link.channel
              ? dx * bend
              : Math.min(52, Math.hypot(dx, dy) * 0.24));
        const color = link.color || (lightTheme ? "#0066cc" : "#8ddcfa");
        if (!dense) {
          ctx.strokeStyle = color + "bb";
          ctx.lineWidth = link.width ?? 1.45;
          ctx.beginPath();
        }
        ctx.moveTo(start.x, start.y);
        ctx.quadraticCurveTo(mx, my, end.x, end.y);
        if (dense) continue;
        ctx.stroke();
        // The tangent halfway along a quadratic is parallel to its chord.
        // Keep direction readable after the pulse stops and in Reduce Motion.
        if (
          link.directed &&
          Math.hypot(end.x - start.x, end.y - start.y) > 46
        ) {
          ctx.save();
          ctx.translate(
            (start.x + 2 * mx + end.x) / 4,
            (start.y + 2 * my + end.y) / 4,
          );
          ctx.rotate(Math.atan2(end.y - start.y, end.x - start.x));
          ctx.globalCompositeOperation = "source-over";
          ctx.beginPath();
          ctx.moveTo(-4, -5);
          ctx.lineTo(3, 0);
          ctx.lineTo(-4, 5);
          ctx.lineWidth = 4;
          ctx.strokeStyle = lightTheme ? "#f5f5f7" : "#111113";
          ctx.stroke();
          ctx.lineWidth = 2;
          ctx.strokeStyle = color;
          ctx.stroke();
          ctx.restore();
        }
        if (phase < 1 && link.directed !== false) {
          const t = phase * phase * (3 - 2 * phase),
            p = 1 - t;
          const coord = (k) =>
            p * p * start[k] +
            2 * p * t * (k === "x" ? mx : my) +
            t * t * end[k];
          ctx.shadowColor = color;
          ctx.shadowBlur = 10;
          ctx.fillStyle = lightTheme ? "#005cc5" : "#ffffff";
          ctx.beginPath();
          ctx.arc(coord("x"), coord("y"), 2.8, 0, 2 * Math.PI);
          ctx.fill();
          ctx.shadowBlur = 0;
        }
      }
    if (dense) ctx.stroke();
    // A single outward ripple for a small refresh, independent of link flow.
    // The diamond remains legible after the animation and under Reduce Motion.
    const ripple = still ? 1 : clamp((now - arrivalStart) / 760, 0, 1);
    // Paint the selection last without changing the hit-test / DOM order.
    function drawNode(n) {
      const active = n === focus,
        near = neighbors.has(n.id);
      const nodeColor = lightTheme && n.color === "#50ceff" ? "#0066cc" : n.color;
      const radius =
        n.radius ??
        (active ? 6 : near ? (dense ? 3 : 4.5) : nodes.length > 50 ? 2.4 : 3.8);
      ctx.globalAlpha = n.intensity ?? 1;
      if (active || (near && !dense) || nodes.length < 25) {
        const g = ctx.createRadialGradient(
          n.x,
          n.y,
          0,
          n.x,
          n.y,
          active ? 45 : 25,
        );
        g.addColorStop(0, nodeColor + "a0");
        g.addColorStop(1, nodeColor + "00");
        ctx.fillStyle = g;
        ctx.fillRect(n.x - 46, n.y - 46, 92, 92);
      }
      ctx.globalAlpha *= active || near ? 1 : 0.8;
      ctx.fillStyle = nodeColor;
      ctx.beginPath();
      ctx.arc(n.x, n.y, radius, 0, 2 * Math.PI);
      ctx.fill();
      ctx.globalAlpha = 1;
      if (active) {
        ctx.strokeStyle = lightTheme ? "#1d1d1f" : "#f5f5f7";
        ctx.lineWidth = 1.3;
        ctx.stroke();
      }
      if (n.marker) {
        ctx.strokeStyle =
          n.marker === "recent"
            ? lightTheme
              ? "#00875a"
              : "#7affdd"
            : lightTheme
              ? "#63636e"
              : "#d0dbed";
        ctx.lineWidth = 1.5;
        if (n.marker === "unknown") ctx.setLineDash([2, 3]);
        ctx.beginPath();
        ctx.arc(n.x, n.y, radius + 3, 0, 2 * Math.PI);
        ctx.stroke();
        ctx.setLineDash([]);
      }
      if (arrivals?.ids.has(n.id)) {
        if (ripple < 1) {
          ctx.globalAlpha = (1 - ripple) ** 2;
          ctx.strokeStyle = lightTheme ? "#b86b00" : "#ffbe57";
          ctx.lineWidth = 2;
          ctx.beginPath();
          ctx.arc(
            n.x,
            n.y,
            radius + 4 + 22 * (1 - (1 - ripple) ** 3),
            0,
            2 * Math.PI,
          );
          ctx.stroke();
          ctx.globalAlpha = 1;
        }
        const x = n.x + radius + 3,
          y = n.y - radius - 3;
        ctx.fillStyle = "#ffbe57";
        ctx.strokeStyle = lightTheme ? "#1d1d1f" : "#111113";
        ctx.lineWidth = 1.2;
        ctx.beginPath();
        ctx.moveTo(x, y - 4);
        ctx.lineTo(x + 4, y);
        ctx.lineTo(x, y + 4);
        ctx.lineTo(x - 4, y);
        ctx.closePath();
        ctx.fill();
        ctx.stroke();
      }
      if (active) {
        ctx.strokeStyle = lightTheme ? "#1d1d1f" : "#f5f5f7";
        ctx.lineWidth = 1.3;
        ctx.beginPath();
        ctx.arc(n.x, n.y, 13 + 4 * Math.sin(phase * Math.PI), 0, 2 * Math.PI);
        ctx.stroke();
      }
      ctx.globalAlpha = 1;
    }
    for (const n of positions) if (n !== focus) drawNode(n);
    if (focus) drawNode(focus);
    const pulseT = still ? 1 : clamp((now - livePulseStart) / 1150, 0, 1);
    if (pulseT < 1 && livePulse) {
      const target =
        (livePulse.id && index.get(livePulse.id)) ||
        (livePulse.domain && positions.find((n) => n.domain === livePulse.domain)) ||
        null;
      const px = target ? target.x : w * 0.5;
      const py = target ? target.y : h * 0.5;
      const maxR = target ? 38 : Math.min(w, h) * 0.34;
      const rPulse = 6 + maxR * (1 - (1 - pulseT) ** 3);
      const tone =
        livePulse.kind === "recall" || livePulse.kind === "search" || livePulse.kind === "hybrid"
          ? (lightTheme ? "#0066cc" : "#39d0ff")
          : livePulse.kind === "pipeline_send" || livePulse.kind === "pipeline_complete" || livePulse.kind === "connectome" || livePulse.kind === "agent"
            ? (lightTheme ? "#7c3aed" : "#c08bff")
            : livePulse.kind === "block" || livePulse.kind === "consensus"
              ? (lightTheme ? "#0369a1" : "#6cc0ff")
              : (lightTheme ? "#00875a" : "#5ee2a0");
      ctx.save();
      ctx.globalCompositeOperation = lightTheme ? "source-over" : "screen";
      ctx.globalAlpha = (1 - pulseT) ** 2 * (target ? 0.85 : 0.38);
      ctx.strokeStyle = tone;
      ctx.lineWidth = target ? 2 : 1.5;
      ctx.beginPath();
      ctx.arc(px, py, rPulse, 0, Math.PI * 2);
      ctx.stroke();
      ctx.restore();
    }
    if (reproject) onProject?.(positions);
    if (
      moving ||
      (!drag && (vx || vy)) ||
      phase < 1 ||
      ripple < 1 ||
      pulseT < 1 ||
      scanning ||
      origins
    )
      schedule();
  }
  // Keep the current orientation, but discard whole revolutions accumulated
  // during auto-rotation. Ease from the painted angle, not a pending target.
  function aim(targetYaw, targetPitch) {
    vx = vy = 0;
    yaw -= Math.round((yaw - targetYaw) / (2 * Math.PI)) * 2 * Math.PI;
    camera.yaw = targetYaw;
    camera.pitch = targetPitch;
    schedule();
  }
  function rotate(dx, dy) {
    camera.yaw += dx;
    camera.pitch = clamp(camera.pitch + dy, -Math.PI / 2, Math.PI / 2);
    schedule();
  }
  canvas.addEventListener(
    "pointerdown",
    (e) => {
      if (!e.isPrimary || e.button !== 0) return;
      canvas.setPointerCapture(e.pointerId);
      drag = {
        id: e.pointerId,
        x: e.clientX,
        y: e.clientY,
        stamp: e.timeStamp,
        distance: 0,
      };
      vx = vy = 0;
    },
    opts,
  );
  canvas.addEventListener(
    "pointermove",
    (e) => {
      if (drag?.id !== e.pointerId) return;
      const dx = e.clientX - drag.x,
        dy = e.clientY - drag.y,
        dt = Math.max(8, e.timeStamp - drag.stamp);
      drag.distance += Math.hypot(dx, dy);
      if (drag.distance > 4) {
        rotate(dx / 145, dy / 145);
        vx = clamp(dx / 145 / dt, -0.004, 0.004);
        vy = clamp(dy / 145 / dt, -0.004, 0.004);
      }
      Object.assign(drag, { x: e.clientX, y: e.clientY, stamp: e.timeStamp });
    },
    opts,
  );
  function release(e) {
    if (drag?.id !== e.pointerId) return;
    const click = e.type === "pointerup" && drag.distance <= 4;
    if (e.type !== "pointerup" || e.timeStamp - drag.stamp > 60) vx = vy = 0;
    // Dragging may have stopped producing frames while the pointer rested.
    // Coast only for time after release.
    if (vx || vy) last = performance.now();
    drag = null;
    schedule();
    if (!click) return;
    const rect = canvas.getBoundingClientRect();
    let nearest = null,
      min = 16;
    for (const n of positions) {
      const distance = Math.hypot(
        n.x - ((e.clientX - rect.left) * canvas.clientWidth) / rect.width,
        n.y - ((e.clientY - rect.top) * canvas.clientHeight) / rect.height,
      );
      if (distance < min) {
        nearest = n;
        min = distance;
      }
    }
    if (nearest) onSelect(nearest.id);
  }
  for (const type of ["pointerup", "pointercancel", "lostpointercapture"])
    canvas.addEventListener(type, release, opts);
  canvas.addEventListener(
    "keydown",
    (e) => {
      if (!e.key.startsWith("Arrow")) return;
      e.preventDefault();
      rotate(
        e.key === "ArrowLeft" ? -0.12 : e.key === "ArrowRight" ? 0.12 : 0,
        e.key === "ArrowUp" ? 0.12 : e.key === "ArrowDown" ? -0.12 : 0,
      );
    },
    opts,
  );
  motion.addEventListener("change", schedule, opts);
  function syncVisibility() {
    if (!onscreen || document.hidden) {
      cancelAnimationFrame(raf);
      raf = 0;
      vx = vy = 0;
      drag = null;
      arrivalStart = livePulseStart = layoutStart = birth = -Infinity;
      // Don't replay inertia or an unfinished transition on return.
      yaw = camera.yaw;
      pitch = camera.pitch;
      zoom = camera.zoom;
      projected = false;
    } else if (paused) paint(performance.now());
    else schedule();
  }
  document.addEventListener("visibilitychange", syncVisibility, opts);
  const observer = new ResizeObserver(schedule);
  observer.observe(canvas);
  const visibility = new IntersectionObserver((entries) => {
    const visible = entries[entries.length - 1].isIntersecting;
    if (visible === onscreen) return;
    onscreen = visible;
    syncVisibility();
  });
  visibility.observe(canvas);
  const themeObserver =
    typeof MutationObserver === "function"
      ? new MutationObserver(() => {
          if (paused) paint(performance.now());
          else schedule();
        })
      : null;
  themeObserver?.observe(document.documentElement, {
    attributes: true,
    attributeFilter: ["data-theme"],
  });
  return {
    camera,
    configure(options) {
      if (options.arrivals?.start !== arrivals?.start) {
        arrivalStart =
          options.arrivals &&
          options.arrivals.ids.size <= 12 &&
          onscreen &&
          !document.hidden &&
          !motion.matches
            ? options.arrivals.start
            : -Infinity;
      }
      if (options.pulse?.start && options.pulse.start !== livePulse?.start) {
        livePulse = options.pulse;
        livePulseStart =
          onscreen && !document.hidden && !motion.matches
            ? options.pulse.start
            : -Infinity;
      }
      arrivals = options.arrivals;
      spin = options.spin;
      opacity = options.opacity / 100;
      flow = options.flow;
      schedule();
    },
    update(next, id, instant = false, transition = false, age = false) {
      const moved = ageLayout !== age;
      ageLayout = age;
      nodes = next;
      if (id !== selected) birth = performance.now();
      if (id !== selected || moved) {
        layoutStart = performance.now();
        // Only interpolate coordinates shared across the two views. Never
        // fade out a departed agent or keep an old label on screen.
        origins = null;
        if ((transition || moved) && !motion.matches) {
          const old = new Map(positions.map((n) => [n.id, n.point]));
          origins = new Map(
            next.filter((n) => old.has(n.id)).map((n) => [n.id, old.get(n.id)]),
          );
        }
      }
      // Rebuild membership on every update, including filter or permission
      // changes where the selection itself did not change.
      positions = next.map((n) => ({ ...n, x: NaN, y: NaN }));
      projected = false;
      index = new Map(positions.map((n) => [n.id, n]));
      focus = index.get(id);
      neighbors = new Set(
        focus?.links.map((e) => e.id).filter((id) => index.has(id)),
      );
      // Dense neighborhoods wash out the selected point when hundreds of
      // glows overlap. Stroke every arc in one pass and pulse the hub instead.
      // In the roster overview each source owns its outgoing arcs. In all
      // other views only the focused node supplies the edges to render.
      sources = focus ? [focus] : positions.filter((n) => n.overview);
      dense = focus
        ? neighbors.size > 32
        : sources.reduce((n, s) => n + s.links.length, 0) > 64;
      selected = id;
      paused = instant;
      if (instant) {
        cancelAnimationFrame(raf);
        paint(performance.now());
      } else schedule();
    },
    zoomBy(amount) {
      camera.zoom = clamp(camera.zoom + amount, 0.65, 1.8);
      schedule();
    },
    center() {
      if (!focus) return;
      // Aim at the final coordinates even mid-transition between layouts.
      const [x, y, z] = nodes.find((n) => n.id === selected).point;
      const depth = Math.hypot(x, z);
      if (depth || y)
        aim(depth ? Math.atan2(-x, z) : yaw, Math.atan2(y, depth));
    },
    reset() {
      camera.zoom = 1;
      aim(0, 0);
    },
    dispose() {
      disposed = true;
      cancelAnimationFrame(raf);
      observer.disconnect();
      visibility.disconnect();
      themeObserver?.disconnect();
      abort.abort();
    },
  };
}

export { sampleSurface, mountAtlas };
