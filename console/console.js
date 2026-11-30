import { startFleet, stopFleet, refreshFleet } from "/fleet.js";

const views = ["loading", "setup", "login", "fleet"];
const byId = (id) => document.getElementById(id);

function show(view) {
  document.body.dataset.view = view;
  for (const name of views) byId(name).hidden = name !== view;
  byId("sign-out").hidden = view !== "fleet";
}

function message(text = "") {
  byId("notice").textContent = text;
  byId("notice").hidden = !text;
}

async function request(path, method = "GET", values) {
  const options = { method, cache: "no-store" };
  if (values) {
    options.headers = { "Content-Type": "application/json" };
    options.body = JSON.stringify(values);
  }
  const response = await fetch("/v1/console/" + path, options);
  if (!response.ok) throw new Error((await response.text()) || `Request failed (${response.status}).`);
  return response.headers.get("Content-Type")?.includes("application/json") ? response.json() : undefined;
}

async function load() {
  const state = await request("installation");
  if (state.owner) {
    byId("organization").textContent = state.owner.tenant_id;
    byId("owner").textContent = `Signed in as ${state.owner.username}`;
    show("fleet");
    startFleet(request);
  } else {
    stopFleet();
    show(state.claimed ? "login" : "setup");
  }
}

function submit(id, action) {
  const form = byId(id);
  form.addEventListener("submit", async (event) => {
    event.preventDefault();
    const button = form.querySelector("button");
    button.disabled = true;
    message();
    try {
      await action(Object.fromEntries(new FormData(form)));
      form.reset();
    } catch (error) {
      message(error.message);
    } finally {
      button.disabled = false;
    }
  });
}

submit("setup-form", async (values) => {
  await request("setup", "POST", values);
  await load();
});

submit("login-form", async (values) => {
  await request("session", "POST", values);
  await load();
});

submit("device-form", async (values) => {
  const device = await request("devices", "POST", values);
  byId("device-token").value = device.http_token;
  byId("credential").hidden = false;
  byId("mqtt-form").elements.id.value = device.id;
  byId("http-form").elements.id.value = device.id;
  refreshFleet();
});

submit("http-form", async ({ id }) => {
  const device = await request("devices/" + encodeURIComponent(id) + "/http", "POST");
  byId("device-token").value = device.http_token;
  byId("credential").hidden = false;
});

submit("mqtt-form", async ({ id }) => {
  const credential = await request("devices/" + encodeURIComponent(id) + "/mqtt", "POST");
  byId("mqtt-username").value = credential.username;
  byId("mqtt-password").value = credential.password;
  byId("mqtt-telemetry").value = credential.telemetry_topic;
  byId("mqtt-receipts").value = credential.receipt_topic;
  byId("mqtt-credential").hidden = false;
});

byId("sign-out").addEventListener("click", async () => {
  message();
  try {
    await request("session", "DELETE");
    byId("device-token").value = "";
    byId("mqtt-password").value = "";
    byId("credential").hidden = true;
    byId("mqtt-credential").hidden = true;
    await load();
  } catch (error) {
    message(error.message);
  }
});

load().catch((error) => {
  byId("loading").hidden = true;
  message(error.message);
});
