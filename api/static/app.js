// Map dashboard: segment list + search, selection with forecast, routing, per-area stats.
// All data comes from this project's API (api/app.py). Text from the data is only
// ever inserted with textContent, never as HTML.
"use strict";

const COLORS = { free: "#16a34a", busy: "#f59e0b", congested: "#dc2626", closed: "#111827", stale: "#94a3b8", unknown: "#94a3b8" };
const STATUS_TEXT = { free: "Thông thoáng", busy: "Đông", congested: "Tắc", closed: "Đường đóng", stale: "Số liệu cũ", unknown: "Chưa có số liệu" };
const REGION_TEXT = { trung_tam: "Trung tâm", nga_tu_so: "Ngã Tư Sở", tran_duy_hung: "Trần Duy Hưng" };
const ROUTE_ERRORS = {
  start_outside: "Điểm đi nằm ngoài 3 khu vực có dữ liệu (hoặc cách đường có dữ liệu hơn 400 m).",
  end_outside: "Điểm đến nằm ngoài 3 khu vực có dữ liệu (hoặc cách đường có dữ liệu hơn 400 m).",
  not_connected: "Không có đường nối giữa hai điểm trong dữ liệu (thường do hai điểm ở hai khu vực khác nhau).",
  same_point: "Điểm đi và điểm đến quá gần nhau, hãy chọn hai điểm xa hơn.",
  bad_input: "Hãy chọn cả điểm đi và điểm đến.",
};
const LIVE = new Set(["free", "busy", "congested"]);
const REFRESH_MS = 60 * 1000;  // the consumer writes PostgreSQL within seconds of each 5-minute poll

const $ = (id) => document.getElementById(id);
const el = (tag, props = {}, children = []) => {
  const node = Object.assign(document.createElement(tag), props);
  for (const c of [].concat(children)) node.append(c);
  return node;
};
const regionName = (r) => REGION_TEXT[r] || r || "?";
const roadName = (n) => n || "Đoạn chưa có tên";
const INFERRED_NOTE = "HERE không đặt tên cho đoạn này; tên được suy ra từ các đường mà hai đầu đoạn nối vào.";
const fold = (s) => (s || "").replace(/đ/g, "d").replace(/Đ/g, "D").normalize("NFD").replace(/[̀-ͯ]/g, "").toLowerCase();
const fmtTime = (iso) => iso ? new Date(iso).toLocaleString("vi-VN", { timeZone: "Asia/Ho_Chi_Minh", hour: "2-digit", minute: "2-digit", day: "2-digit", month: "2-digit" }) : "-";
const fmtKm = (m) => (m / 1000).toFixed(m < 10000 ? 2 : 1) + " km";
const fmtMin = (s) => Math.max(1, Math.round(s / 60)) + " phút";

async function getJSON(url) {
  const res = await fetch(url);
  const body = await res.json().catch(() => ({}));
  if (!res.ok) throw Object.assign(new Error(body.error || res.statusText), { body });
  return body;
}

// ---------------------------------------------------------------- tabs
function showTab(name) {
  for (const t of document.querySelectorAll(".tab")) {
    const on = t.dataset.tab === name;
    t.classList.toggle("active", on);
    t.setAttribute("aria-selected", on);
  }
  for (const p of document.querySelectorAll(".tab-panel")) p.hidden = p.id !== `tab-${name}`;
}
for (const t of document.querySelectorAll(".tab")) t.addEventListener("click", () => showTab(t.dataset.tab));

// ---------------------------------------------------------------- map
const map = L.map("map", { zoomControl: true }).setView([21.02, 105.84], 14);
L.tileLayer("https://tile.openstreetmap.org/{z}/{x}/{y}.png", {
  maxZoom: 19,
  attribution: '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> | giao thông: HERE',
}).addTo(map);

const segmentLayer = L.layerGroup().addTo(map);
const routeLayer = L.layerGroup().addTo(map);
const markerLayer = L.layerGroup().addTo(map);
const lines = new Map();      // segment_id -> polyline
let segments = new Map();     // segment_id -> feature
let selectedId = null;
let firstLoad = true;

const baseOpacity = () => (routeLayer.getLayers().length ? 0.35 : 0.9);

async function loadMap() {
  let data;
  try {
    data = await getJSON("/api/map");
  } catch (e) {
    $("updated").textContent = "Không tải được dữ liệu";
    return;
  }
  segments = new Map(data.segments.map((s) => [s.segment_id, s]));
  $("updated").textContent = `Số liệu lúc ${fmtTime(data.updated_at)}`;
  $("segment-count").textContent = data.segments.length;
  $("map-count").textContent = data.segments.length;
  $("stale").hidden = !data.data_is_stale;

  segmentLayer.clearLayers();
  lines.clear();
  const order = { stale: 0, unknown: 0, free: 1, busy: 2, congested: 3, closed: 4 };  // red drawn last
  for (const s of [...data.segments].sort((a, b) => order[a.status] - order[b.status])) {
    const line = L.polyline(s.coords, { color: COLORS[s.status], weight: 5, opacity: baseOpacity() });
    line.on("click", (ev) => { selectSegment(s.segment_id); openPopup(s.segment_id, ev.latlng); });
    line.addTo(segmentLayer);
    lines.set(s.segment_id, line);
  }
  if (firstLoad && data.segments.length) {
    map.fitBounds(L.featureGroup([...lines.values()]).getBounds(), { padding: [20, 20] });
    firstLoad = false;
  }
  renderList();
  renderStats(data.stats);
  renderWorst(data.most_congested);
  if (selectedId && segments.has(selectedId)) selectSegment(selectedId, { keepForecast: true });
}

// ---------------------------------------------------------------- segment list + selection
let filter = "all";
$("segment-search").addEventListener("input", renderList);
for (const chip of document.querySelectorAll(".chip")) {
  chip.addEventListener("click", () => {
    filter = chip.dataset.filter;
    for (const c of document.querySelectorAll(".chip")) c.classList.toggle("active", c === chip);
    renderList();
  });
}

function renderList() {
  const q = fold($("segment-search").value.trim());
  const rank = (s) => (LIVE.has(s.status) ? -s.jam_factor : 100);
  const rows = [...segments.values()]
    .filter((s) => filter === "all" || s.status === filter)
    .filter((s) => !q || fold(s.name).includes(q) || fold(regionName(s.region)).includes(q) || s.segment_id.startsWith(q))
    .sort((a, b) => rank(a) - rank(b));
  const list = $("segment-list");
  list.replaceChildren();
  if (!rows.length) {
    list.append(el("li", { className: "empty", textContent: "Không tìm thấy đoạn đường nào." }));
    return;
  }
  for (const s of rows.slice(0, 300)) {
    const li = el("li", { className: s.segment_id === selectedId ? "selected" : "" }, [
      el("span", { className: "seg-bar", style: `background:${COLORS[s.status]}` }),
      el("div", { className: "seg-main" }, [
        el("div", { className: "seg-name" + (s.name_inferred ? " inferred" : ""), textContent: roadName(s.name),
                    title: s.name_inferred ? INFERRED_NOTE : roadName(s.name) }),
        el("div", { className: "seg-sub", textContent: `${regionName(s.region)} · ${STATUS_TEXT[s.status]}` }),
      ]),
      el("div", { className: "seg-speed" }, s.speed_kmh != null
        ? [el("b", { textContent: Math.round(s.speed_kmh) }), " km/h", el("small", { textContent: `bình thường ${Math.round(s.free_flow_kmh)}` })]
        : [el("small", { textContent: "-" })]),
    ]);
    li.dataset.id = s.segment_id;
    li.addEventListener("click", () => selectSegment(s.segment_id, { zoom: true }));
    list.append(li);
  }
  if (rows.length > 300) list.append(el("li", { className: "empty small", textContent: `và ${rows.length - 300} đoạn khác: gõ thêm để lọc.` }));
}

function selectSegment(id, { zoom = false, keepForecast = false } = {}) {
  const s = segments.get(id);
  if (!s) return;
  if (selectedId && lines.has(selectedId)) lines.get(selectedId).setStyle({ weight: 5 });
  selectedId = id;
  const line = lines.get(id);
  if (line) {
    line.setStyle({ weight: 9, opacity: 1 }).bringToFront();
    if (zoom) map.fitBounds(line.getBounds(), { maxZoom: 17, padding: [60, 60] });
  }
  for (const li of $("segment-list").children) li.classList.toggle("selected", li.dataset.id === id);
  const current = [...$("segment-list").children].find((li) => li.dataset.id === id);
  if (current) current.scrollIntoView({ block: "nearest" });

  $("sel-name").textContent = roadName(s.name);
  $("sel-name").classList.toggle("inferred", s.name_inferred);
  $("sel-name").title = s.name_inferred ? INFERRED_NOTE : "";
  $("sel-badge").className = `badge ${s.status}`;
  $("sel-badge").textContent = STATUS_TEXT[s.status];
  $("sel-details").textContent = s.speed_kmh != null
    ? `${regionName(s.region)} · ${s.speed_kmh} km/h (bình thường ${s.free_flow_kmh} km/h) · mức tắc ${s.jam_factor}/10 · cập nhật ${fmtTime(s.updated_at)}`
    : `${regionName(s.region)} · chưa có tốc độ`;
  if (s.name_inferred) $("sel-details").textContent += " · tên suy ra (HERE không đặt tên)";
  $("forecast-btn").disabled = false;
  if (!keepForecast) $("sel-forecast").hidden = true;
}

$("forecast-btn").addEventListener("click", async () => {
  if (!selectedId) return;
  const box = $("sel-forecast");
  box.hidden = false;
  box.textContent = "Đang tính dự báo...";
  try {
    const f = await getJSON(`/segments/${encodeURIComponent(selectedId)}/forecast`);
    const table = el("div", { className: "fc-grid" }, [
      el("div", { className: `fc now ${f.status_now || ""}` }, [el("small", { textContent: `Lúc ${f.updated_at_local.slice(11, 16)}` }),
        el("b", { textContent: `${f.speed_now_kmh}` }),
        el("span", { className: "fc-level", textContent: LEVEL_TEXT[f.status_now] || "hiện tại" })]),
      ...f.forecasts.map((x) => el("div", { className: `fc ${x.predicted_status || ""}` }, [
        el("small", { textContent: `${x.at_local.slice(11, 16)} (+${x.minutes_ahead}')` }),
        el("b", { textContent: x.predicted_speed_kmh == null ? "-" : `${x.predicted_speed_kmh}` + trend(f.speed_now_kmh, x.predicted_speed_kmh) }),
        el("span", { className: "fc-level", textContent: LEVEL_TEXT[x.predicted_status] || "-" }),
      ])),
    ]);
    box.replaceChildren(
      el("div", { className: "fc-verdict", textContent: verdict(f) }),
      el("div", { className: "small muted", textContent: "Tốc độ (km/h): lúc cập nhật, rồi dự báo +5, +10, +30 phút" }),
      table,
      el("div", { className: "small muted", textContent: f.basis === "profile"
        ? "Số liệu đã cũ hơn 30 phút nên dùng mức thường ngày của đoạn này, tính từ bây giờ."
        : "Mô hình XGBoost, mỗi mốc một mô hình." }),
    );
  } catch (e) {
    box.textContent = "Không có dự báo cho đoạn này.";
  }
});

const LEVEL_TEXT = { free: "Thoáng", busy: "Đông", congested: "Tắc" };
const LEVEL_RANK = { free: 0, busy: 1, congested: 2 };

// One sentence for the whole forecast: when (if ever) the segment gets worse or better.
function verdict(f) {
  const now = f.status_now;
  const ahead = f.forecasts.filter((x) => x.predicted_status);
  if (!now || !ahead.length) return "Không đủ số liệu để kết luận.";
  const worse = ahead.find((x) => LEVEL_RANK[x.predicted_status] > LEVEL_RANK[now]);
  const better = ahead.find((x) => LEVEL_RANK[x.predicted_status] < LEVEL_RANK[now]);
  const when = (x) => `lúc ${x.at_local.slice(11, 16)} (sau ${x.minutes_ahead} phút)`;
  if (worse) return `⚠ Dự báo chuyển sang ${LEVEL_TEXT[worse.predicted_status].toLowerCase()} ${when(worse)}.`;
  if (better) return `Dự báo đỡ hơn: ${LEVEL_TEXT[better.predicted_status].toLowerCase()} ${when(better)}.`;
  return `Dự báo giữ mức ${LEVEL_TEXT[now].toLowerCase()} trong 30 phút tới.`;
}

function trend(now, later) {
  if (now == null || later == null) return "";
  const d = later - now;
  return Math.abs(d) < 1 ? " ≈" : d > 0 ? " ↑" : " ↓";
}

function openPopup(id, latlng) {
  const s = segments.get(id);
  if (!s) return;
  const forecast = el("p", { className: "muted", textContent: "Dự báo: đang tính..." });
  const box = el("div", { className: "popup" }, [
    el("h3", { textContent: roadName(s.name), className: s.name_inferred ? "inferred" : "", title: s.name_inferred ? INFERRED_NOTE : "" }),
    el("p", {}, [el("span", { className: `badge ${s.status}`, textContent: STATUS_TEXT[s.status] }), " " + regionName(s.region)]),
    el("p", { textContent: s.speed_kmh != null ? `${s.speed_kmh} km/h (bình thường ${s.free_flow_kmh} km/h)` : "Chưa có tốc độ" }),
    forecast,
    el("div", { className: "actions" }, [
      button("Đặt làm điểm đi", () => { showTab("route"); setPoint("from", latlng, roadName(s.name)); }),
      button("Đặt làm điểm đến", () => { showTab("route"); setPoint("to", latlng, roadName(s.name)); }),
    ]),
  ]);
  L.popup({ maxWidth: 280 }).setLatLng(latlng).setContent(box).openOn(map);
  getJSON(`/segments/${encodeURIComponent(id)}/forecast`)
    .then((f) => {
      forecast.textContent = verdict(f) + " " + f.forecasts
        .map((x) => `${x.at_local.slice(11, 16)}: ${x.predicted_speed_kmh ?? "-"} km/h ${LEVEL_TEXT[x.predicted_status] || ""}`).join(" · ")
        + (f.basis === "profile" ? " (mức thường ngày)" : "");
    })
    .catch(() => { forecast.textContent = "Dự báo: không có"; });
}

function button(text, onClick) {
  const b = el("button", { textContent: text, type: "button" });
  b.addEventListener("click", onClick);
  return b;
}

// ---------------------------------------------------------------- stats
function renderStats(stats) {
  const box = $("region-cards");
  box.replaceChildren();
  for (const [region, c] of Object.entries(stats).sort()) {
    const total = Object.values(c).reduce((a, b) => a + b, 0) || 1;
    const bar = el("div", { className: "stackbar" });
    for (const k of ["free", "busy", "congested", "closed", "stale", "unknown"]) {
      if (c[k]) bar.append(el("span", { style: `width:${(100 * c[k]) / total}%;background:${COLORS[k]}`, title: `${STATUS_TEXT[k]}: ${c[k]}` }));
    }
    const pct = Math.round((100 * c.congested) / total);
    box.append(el("div", { className: "region-card card-inner" }, [
      el("div", { className: "head" }, [el("span", { textContent: regionName(region) }), el("span", { className: "muted", textContent: `${pct}% tắc` })]),
      bar,
      el("div", { className: "nums" }, [
        el("span", {}, [el("b", { textContent: c.free }), " thoáng"]),
        el("span", {}, [el("b", { textContent: c.busy }), " đông"]),
        el("span", {}, [el("b", { textContent: c.congested }), " tắc"]),
        el("span", {}, [el("b", { textContent: c.stale + c.unknown }), " không có số liệu mới"]),
      ]),
    ]));
  }
}

function renderWorst(list) {
  const ol = $("worst");
  ol.replaceChildren();
  if (!list.length) ol.append(el("li", { textContent: "Không có số liệu mới." }));
  for (const s of list) {
    const li = el("li", { textContent: `${roadName(s.name)} (${regionName(s.region)}): ${s.speed_kmh} / ${s.free_flow_kmh} km/h` });
    li.addEventListener("click", () => {
      selectSegment(s.segment_id, { zoom: true });
      const line = lines.get(s.segment_id);
      if (line) openPopup(s.segment_id, line.getCenter());
    });
    ol.append(li);
  }
}

// ---------------------------------------------------------------- route inputs
const points = { from: null, to: null };
let picking = null;

function setPoint(which, latlng, label) {
  points[which] = { lat: latlng.lat, lng: latlng.lng };
  $(`${which}-input`).value = label || `${latlng.lat.toFixed(5)}, ${latlng.lng.toFixed(5)}`;
  drawMarkers();
  map.closePopup();
}

function drawMarkers() {
  markerLayer.clearLayers();
  for (const [which, letter, color] of [["from", "A", "#0891b2"], ["to", "B", "#7c3aed"]]) {
    const p = points[which];
    if (!p) continue;
    L.circleMarker([p.lat, p.lng], { radius: 9, color: "#fff", weight: 3, fillColor: color, fillOpacity: 1 })
      .bindTooltip(letter, { permanent: true, direction: "top", offset: [0, -8] })
      .addTo(markerLayer);
  }
}

for (const which of ["from", "to"]) {
  const input = $(`${which}-input`);
  const list = $(`${which}-list`);
  let timer = null;

  input.addEventListener("input", () => {
    points[which] = null;
    drawMarkers();
    clearTimeout(timer);
    const q = input.value.trim();
    if (q.length < 2) { list.hidden = true; return; }
    timer = setTimeout(async () => {
      const { places } = await getJSON(`/api/places?q=${encodeURIComponent(q)}`).catch(() => ({ places: [] }));
      list.replaceChildren();
      if (!places.length) list.append(el("li", { textContent: "Không thấy tên đường này trong dữ liệu" }));
      for (const p of places) {
        const li = el("li", {}, [p.name, el("small", { textContent: regionName(p.region) })]);
        li.addEventListener("mousedown", (ev) => {
          ev.preventDefault();
          setPoint(which, L.latLng(p.lat, p.lng), p.name);
          list.hidden = true;
        });
        list.append(li);
      }
      list.hidden = false;
    }, 250);
  });
  input.addEventListener("blur", () => setTimeout(() => { list.hidden = true; }, 150));

  $(`${which}-pick`).addEventListener("click", () => {
    picking = which;
    $("pick-hint").textContent = `Bấm lên bản đồ để chọn ${which === "from" ? "điểm đi" : "điểm đến"}.`;
    $("pick-hint").hidden = false;
    map.getContainer().style.cursor = "crosshair";
  });
}

map.on("click", (ev) => {
  if (!picking) return;
  setPoint(picking, ev.latlng);
  picking = null;
  $("pick-hint").hidden = true;
  map.getContainer().style.cursor = "";
});

$("swap").addEventListener("click", () => {
  [points.from, points.to] = [points.to, points.from];
  const a = $("from-input").value;
  $("from-input").value = $("to-input").value;
  $("to-input").value = a;
  drawMarkers();
});

// ---------------------------------------------------------------- routing
$("route-btn").addEventListener("click", findRoute);
$("clear-btn").addEventListener("click", clearRoute);

async function findRoute() {
  $("route-error").hidden = true;
  if (!points.from || !points.to) return showRouteError("bad_input");
  const q = `from=${points.from.lat},${points.from.lng}&to=${points.to.lat},${points.to.lng}`;
  let r;
  try {
    r = await getJSON(`/api/route?${q}`);
  } catch (e) {
    return showRouteError(e.body && e.body.reason, e.message);
  }
  routeLayer.clearLayers();
  for (const line of lines.values()) line.setStyle({ opacity: 0.35 });
  const drawn = [];
  for (const p of r.pieces) {
    L.polyline(p.coords, { color: "#fff", weight: 11, opacity: 1 }).addTo(routeLayer);
    drawn.push(L.polyline(p.coords, { color: COLORS[p.status] || COLORS.unknown, weight: 7, opacity: 1 })
      .bindTooltip(`${roadName(p.name)}: ${STATUS_TEXT[p.status]}${p.speed_kmh != null ? `, ${p.speed_kmh} km/h` : ""}`)
      .addTo(routeLayer));
  }
  map.fitBounds(L.featureGroup(drawn).getBounds(), { padding: [40, 40] });

  $("r-distance").textContent = fmtKm(r.distance_m);
  $("r-time").textContent = fmtMin(r.duration_s);
  $("r-free").textContent = fmtMin(r.duration_free_flow_s);
  const c = r.counts;
  $("r-counts").textContent = `Đi qua ${r.pieces.length} đoạn: ${c.congested || 0} tắc, ${c.busy || 0} đông, ${c.free || 0} thoáng` +
    ((c.stale || c.unknown) ? `, ${(c.stale || 0) + (c.unknown || 0)} không có số liệu mới` : "") + ".";
  const roads = $("r-roads");
  roads.replaceChildren();
  let last = null;
  for (const p of r.pieces) {
    const name = roadName(p.name);
    if (name === last) continue;
    roads.append(el("li", { textContent: name }));
    last = name;
  }
  $("route-result").hidden = false;
}

function showRouteError(reason, fallback) {
  $("route-error").textContent = ROUTE_ERRORS[reason] || ("Không tìm được đường: " + (fallback || "lỗi không rõ"));
  $("route-error").hidden = false;
  $("route-result").hidden = true;
}

function clearRoute() {
  routeLayer.clearLayers();
  for (const line of lines.values()) line.setStyle({ opacity: 0.9 });
  points.from = points.to = null;
  $("from-input").value = $("to-input").value = "";
  drawMarkers();
  $("route-result").hidden = true;
  $("route-error").hidden = true;
}

loadMap();
setInterval(loadMap, REFRESH_MS);
