const byId = (id) => document.getElementById(id);
const canvas = byId("map");
const world = { lon: 0, lat: 0, width: 360, height: 180 };
let api, stream, timer, run = 0, land;
let vehicles = [], selected = "", viewport = world, historyCursor;
let refreshing = false, anotherUpdate = false;
let historyRevision = 0;

export function startFleet(request) {
  if (stream) return;
  api = request;
  run += 1;
  stream = new EventSource("/v1/console/events");
  stream.onopen = () => {
    byId("live-status").textContent = "Live updates connected";
    refreshFleet();
  };
  stream.onerror = () => { byId("live-status").textContent = "Reconnecting live updates…"; };
  stream.addEventListener("refresh", refreshFleet);
  if (!land) {
    fetch("/land.geojson").then((response) => response.json()).then((data) => {
      land = data;
      drawMap();
    }).catch(() => { byId("map-attribution").textContent = "Geographic grid"; });
  }
  refreshFleet();
}

export function stopFleet() {
  stream?.close();
  stream = undefined;
  run += 1;
  clearTimeout(timer);
  timer = undefined;
  vehicles = [];
  selected = "";
  viewport = world;
  byId("vehicle-history").replaceChildren();
}

export function refreshFleet() {
  if (!stream || timer) return;
  timer = setTimeout(() => {
    timer = undefined;
    loadVehicles();
  }, 250);
}

async function loadVehicles() {
  if (!stream) return;
  if (refreshing) {
    anotherUpdate = true;
    return;
  }
  refreshing = true;
  const revision = run;
  try {
    let after;
    const result = [];
    do {
      const page = await api("fleet" + (after ? "?after=" + encodeURIComponent(after) : ""));
      if (revision !== run) return;
      result.push(...page.vehicles);
      after = page.next_cursor;
    } while (after);
    const previousEvent = vehicles.find((vehicle) => vehicle.id === selected)?.latest?.event_id;
    vehicles = result;
    byId("vehicle-count").textContent = `${vehicles.length} ${vehicles.length === 1 ? "device" : "devices"}`;
    const options = vehicles.map(({ id, latest }) =>
      new Option(latest ? id : id + " · awaiting telemetry", id)
    );
    byId("vehicle-select").replaceChildren(new Option("Select a device", ""), ...options);
    byId("vehicle-select").value = selected;
    simulationControls();
    byId("zoom-fleet").disabled = !vehicles.some((vehicle) => vehicle.latest);
    drawMap();
    const currentEvent = vehicles.find((vehicle) => vehicle.id === selected)?.latest?.event_id;
    if (selected && previousEvent !== currentEvent) showVehicle();
  } catch (error) {
    if (revision === run) byId("live-status").textContent = error.message;
  } finally {
    refreshing = false;
    if (anotherUpdate) {
      anotherUpdate = false;
      refreshFleet();
    }
  }
}

function coordinates(event) {
  return [event.longitude_e6 / 1e6, event.latitude_e6 / 1e6];
}

function drawMap() {
  const { width, height } = canvas.getBoundingClientRect();
  if (!width || !height) return;
  const dpi = window.devicePixelRatio || 1;
  canvas.width = Math.round(width * dpi);
  canvas.height = Math.round(height * dpi);
  const ctx = canvas.getContext("2d");
  ctx.scale(dpi, dpi);
  const scale = Math.min(width / viewport.width, height / viewport.height);
  const project = ([lon, lat]) => [width / 2 + (lon - viewport.lon) * scale, height / 2 - (lat - viewport.lat) * scale];
  const line = (a, b) => {
    ctx.moveTo(...project(a));
    ctx.lineTo(...project(b));
  };

  ctx.fillStyle = "#e2edeb";
  ctx.fillRect(0, 0, width, height);
  ctx.strokeStyle = "#c2d7d2";
  ctx.beginPath();
  for (let lon = -180; lon <= 180; lon += 30) line([lon, -90], [lon, 90]);
  for (let lat = -90; lat <= 90; lat += 30) line([-180, lat], [180, lat]);
  ctx.stroke();

  ctx.fillStyle = "#f5f3e8";
  ctx.strokeStyle = "#acbbb2";
  for (const { geometry } of land?.features ?? []) {
    const polygons = geometry.type === "Polygon" ? [geometry.coordinates] : geometry.coordinates;
    for (const polygon of polygons) {
      ctx.beginPath();
      for (const ring of polygon) {
        ctx.moveTo(...project(ring[0]));
        for (const coordinate of ring.slice(1)) ctx.lineTo(...project(coordinate));
        ctx.closePath();
      }
      ctx.fill("evenodd");
      ctx.stroke();
    }
  }

  for (const { id, latest } of vehicles) {
    if (!latest) continue;
    const [x, y] = project(coordinates(latest));
    ctx.beginPath();
    ctx.arc(x, y, id === selected ? 7 : 4, 0, 2 * Math.PI);
    ctx.fillStyle = id === selected ? "#b45520" : "#164c39";
    ctx.fill();
    ctx.lineWidth = 1.5;
    ctx.strokeStyle = "#fff";
    ctx.stroke();
  }
}

function zoomToFleet() {
  const points = vehicles.filter(({ latest }) => latest).map(({ latest }) => coordinates(latest));
  if (!points.length) return;
  const longitudes = points.map(([lon]) => lon);
  const latitudes = points.map(([, lat]) => lat);
  const west = Math.min(...longitudes), east = Math.max(...longitudes);
  const south = Math.min(...latitudes), north = Math.max(...latitudes);
  viewport = east - west > 180 ? world : {
    lon: (west + east) / 2,
    lat: (south + north) / 2,
    width: Math.max(0.03, (east - west) * 1.4),
    height: Math.max(0.03, (north - south) * 1.4),
  };
  drawMap();
}

function simulationControls() {
  const vehicle = vehicles.find((vehicle) => vehicle.id === selected);
  byId("start-simulation").disabled = !vehicle?.simulator || vehicle.simulating;
  byId("stop-simulation").disabled = !vehicle?.simulating;
  byId("simulation-status").textContent = vehicle?.simulating
    ? "Simulator running over MQTT. Observations are recorded every ten seconds."
    : "Add a simulator or select a simulator device to start it.";
}

async function simulation(method) {
  if (!selected) return;
  byId("start-simulation").disabled = true;
  byId("stop-simulation").disabled = true;
  try {
    await api("devices/" + encodeURIComponent(selected) + "/simulation", method);
    refreshFleet();
  } catch (error) {
    simulationControls();
    byId("simulation-status").textContent = error.message;
  }
}

async function showVehicle(append = false) {
  const revision = ++historyRevision;
  if (!append) {
    byId("vehicle-history").replaceChildren();
    historyCursor = undefined;
  }
  byId("more-history").hidden = true;
  byId("vehicle-detail").hidden = !selected;
  if (!selected) return;
  const id = selected;
  const vehicle = vehicles.find((vehicle) => vehicle.id === id);
  const latest = vehicle?.latest;
  byId("vehicle-position").textContent = latest
    ? `${(latest.latitude_e6 / 1e6).toFixed(5)}°, ${(latest.longitude_e6 / 1e6).toFixed(5)}° · ${(latest.speed_cm_s * 0.036).toFixed(1)} km/h`
    : "Waiting for the first telemetry event.";
  const path = "devices/" + encodeURIComponent(id) + "/history?limit=20";
  try {
    const result = await api(path + (historyCursor ? "&cursor=" + encodeURIComponent(historyCursor) : ""));
    if (selected !== id || revision !== historyRevision) return;
    for (const event of result.events) {
      const line = document.createElement("li");
      const [lon, lat] = coordinates(event);
      line.textContent = `${new Date(event.observed_at_ms).toLocaleString()} · ${lat.toFixed(5)}°, ${lon.toFixed(5)}°`;
      byId("vehicle-history").append(line);
    }
    historyCursor = result.next_cursor;
    byId("more-history").hidden = !historyCursor;
  } catch (error) {
    if (selected === id && revision === historyRevision) byId("vehicle-position").textContent = error.message;
  }
}

byId("vehicle-select").addEventListener("change", (event) => {
  selected = event.target.value;
  simulationControls();
  drawMap();
  showVehicle();
});
byId("zoom-fleet").addEventListener("click", zoomToFleet);
byId("zoom-world").addEventListener("click", () => { viewport = world; drawMap(); });
byId("more-history").addEventListener("click", () => showVehicle(true));
byId("start-simulation").addEventListener("click", () => simulation("POST"));
byId("add-simulation").addEventListener("click", async () => {
  byId("add-simulation").disabled = true;
  try {
    const created = await api("simulations", "POST");
    selected = created.device_id;
    refreshFleet();
    if (created.message) byId("simulation-status").textContent = created.message;
  } catch (error) {
    refreshFleet();
    byId("simulation-status").textContent = error.message;
  } finally {
    byId("add-simulation").disabled = false;
  }
});
byId("stop-simulation").addEventListener("click", () => simulation("DELETE"));
new ResizeObserver(drawMap).observe(canvas);
