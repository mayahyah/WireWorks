// ==========================================
// FIREBASE FIRESTORE CONFIGURATION
// ==========================================
const firebaseConfig = {
  apiKey: "AIzaSyA9RcwZHgwyNI1pCudNvaPUWtO_wuAchfs",
  authDomain: "wireworks-1ecbb.firebaseapp.com",
  projectId: "wireworks-1ecbb",
  storageBucket: "wireworks-1ecbb.firebasestorage.app",
  messagingSenderId: "466024743893",
  appId: "1:466024743893:web:4b5fa4cfcc398c82e5735c",
  measurementId: "G-MH3W15J7LF"
};

let db = null;
if (typeof firebase !== "undefined") {
  try {
    if (!firebase.apps.length) {
      firebase.initializeApp(firebaseConfig);
    }
    db = firebase.firestore();
  } catch (err) {
    console.error("Firebase init failed:", err);
  }
}

// ==========================================
// CONSTANTS & DEFAULTS
// ==========================================
const DEFAULT_BROKER_URL = "wss://broker.hivemq.com:8884/mqtt";
const TELEMETRY_TOPIC = "wireworks/bsit-demo-7f3a91c2/telemetry";
const COMMAND_TOPIC = "wireworks/bsit-demo-7f3a91c2/commands";

const HARD_MAX_CHANNELS = 8;
const DEFAULT_MAX_CHANNELS = 8;
const DEFAULT_DETECTION_INTERVAL_SEC = 5;
const DEFAULT_ACTIVE_WIRES = 8;
const DEFAULT_TECHNICIAN_EMAIL = "technician@example.com";
const DEFAULT_MAINTENANCE_EMAIL = "maintenance@example.com";
const MAX_HISTORY = 500;
const STALE_AFTER_MS = 6000;       // no ESP32 telemetry for this long = device offline
const EMAIL_COOLDOWN_MS = 30000;   // minimum gap between fault emails per wire

const WIRE_COLORS = [
  "#d64545", "#2f6fed", "#e6a700", "#1f9d63",
  "#e57a2b", "#8b5cf6", "#0f9fb0", "#8a5a3c",
  "#db2777", "#0284c7", "#65a30d", "#9333ea",
  "#ea580c", "#0d9488", "#4f46e5", "#78716c"
];

// Fallback demo accounts (used if Firestore users collection is unreachable/empty)
const fallbackAccounts = {
  admin: { password: "admin123", role: "Admin" },
  staff: { password: "staff123", role: "System Maintenance" },
  technician: { password: "tech123", role: "Technician" }
};

// EmailJS credentials
const EMAILJS_PUBLIC_KEY = "KCLd08yNcvXekZe3a";
const EMAILJS_SERVICE_ID = "service_wi9irho";
const EMAILJS_TEMPLATE_ID = "template_bwnonst";

if (typeof emailjs !== "undefined") {
  try {
    emailjs.init({ publicKey: EMAILJS_PUBLIC_KEY });
  } catch (err) {
    console.error("EmailJS init failed:", err);
  }
}

// ==========================================
// APPLICATION STATE
// ==========================================
let settings = {
  maxChannels: DEFAULT_MAX_CHANNELS,
  detectionIntervalSec: DEFAULT_DETECTION_INTERVAL_SEC,
  brokerUrl: DEFAULT_BROKER_URL,
  technicianEmail: DEFAULT_TECHNICIAN_EMAIL,
  maintenanceEmail: DEFAULT_MAINTENANCE_EMAIL,
  notifyTechnician: true,
  notifyMaintenance: true
};

let wires = [];
let history = [];

let currentUser = null;
let mqttClient = null;
let latestWireData = {};
let previousStatuses = {};
let faultsOnlyFilter = false;
let historyFilterMode = "ALL";
let pendingDeleteChannel = null;
let detectionTimerId = null;
let countdownTimerId = null;
let secondsUntilScan = settings.detectionIntervalSec;
let lastTelemetryAt = 0;
let lastOnlineState = false;
let brokerState = "connecting";
let pendingTests = {};
let lastEmailAt = {};

// ==========================================
// FIRESTORE DATABASE HELPERS
// ==========================================
function sanitizeSettings(raw) {
  let maxChannels = DEFAULT_MAX_CHANNELS;
  let detectionIntervalSec = DEFAULT_DETECTION_INTERVAL_SEC;
  let brokerUrl = DEFAULT_BROKER_URL;
  let technicianEmail = DEFAULT_TECHNICIAN_EMAIL;
  let maintenanceEmail = DEFAULT_MAINTENANCE_EMAIL;
  let notifyTechnician = true;
  let notifyMaintenance = true;

  if (raw && typeof raw === "object") {
    const parsedMax = Number(raw.maxChannels);
    if (Number.isInteger(parsedMax) && parsedMax >= 1 && parsedMax <= HARD_MAX_CHANNELS) {
      maxChannels = parsedMax;
    }

    const parsedInterval = Number(raw.detectionIntervalSec);
    if (Number.isInteger(parsedInterval) && parsedInterval >= 1 && parsedInterval <= 60) {
      detectionIntervalSec = parsedInterval;
    }

    if (typeof raw.brokerUrl === "string" && raw.brokerUrl.trim()) {
      brokerUrl = raw.brokerUrl.trim();
    }

    if (typeof raw.technicianEmail === "string" && raw.technicianEmail.trim()) {
      technicianEmail = raw.technicianEmail.trim();
    }

    if (typeof raw.maintenanceEmail === "string" && raw.maintenanceEmail.trim()) {
      maintenanceEmail = raw.maintenanceEmail.trim();
    }

    if (typeof raw.notifyTechnician === "boolean") {
      notifyTechnician = raw.notifyTechnician;
    }

    if (typeof raw.notifyMaintenance === "boolean") {
      notifyMaintenance = raw.notifyMaintenance;
    }
  }

  return {
    maxChannels,
    detectionIntervalSec,
    brokerUrl,
    technicianEmail,
    maintenanceEmail,
    notifyTechnician,
    notifyMaintenance
  };
}

async function seedDefaultUsersIfNeeded() {
  if (!db) return;
  try {
    const snap = await db.collection("users").limit(1).get();
    if (snap.empty) {
      const batch = db.batch();
      Object.entries(fallbackAccounts).forEach(([username, info]) => {
        batch.set(db.collection("users").doc(username), {
          username,
          password: info.password,
          role: info.role,
          createdAt: firebase.firestore.FieldValue.serverTimestamp()
        });
      });
      await batch.commit();
    }
  } catch (err) {
    console.error("Failed to seed default users:", err);
  }
}

async function loadSettingsFromDB() {
  if (!db) return;
  try {
    const snap = await db.collection("config").doc("settings").get();
    if (snap.exists) {
      settings = sanitizeSettings(snap.data());
    } else {
      await saveSettingsToDB();
    }
  } catch (err) {
    console.error("Failed to load settings from Firestore:", err);
  }
}

async function saveSettingsToDB() {
  if (!db) return;
  try {
    await db.collection("config").doc("settings").set({
      ...settings,
      updatedAt: firebase.firestore.FieldValue.serverTimestamp()
    }, { merge: true });
  } catch (err) {
    console.error("Failed to save settings to Firestore:", err);
    throw err;
  }
}

async function loadWiresFromDB() {
  if (!db) return;
  try {
    const snap = await db.collection("wires").orderBy("channel", "asc").get();
    if (!snap.empty) {
      wires = snap.docs
        .map(doc => doc.data())
        .filter(w =>
          w &&
          Number.isInteger(w.channel) &&
          w.channel >= 1 &&
          w.channel <= settings.maxChannels &&
          typeof w.name === "string" &&
          w.name.trim().length > 0
        )
        .map(w => ({ channel: w.channel, name: w.name.trim().slice(0, 24) }))
        .sort((a, b) => a.channel - b.channel);
    } else {
      // Seed default channels 1..maxChannels if collection is empty
      const batch = db.batch();
      const seeded = [];
      for (let ch = 1; ch <= settings.maxChannels; ch++) {
        const wireObj = { channel: ch, name: `Wire ${ch}` };
        seeded.push(wireObj);
        batch.set(db.collection("wires").doc(`ch_${ch}`), {
          ...wireObj,
          updatedAt: firebase.firestore.FieldValue.serverTimestamp()
        });
      }
      await batch.commit();
      wires = seeded;
    }
  } catch (err) {
    console.error("Failed to load wires from Firestore:", err);
  }
}

async function saveWireToDB(channel, name) {
  if (!db) return;
  await db.collection("wires").doc(`ch_${channel}`).set({
    channel,
    name,
    updatedAt: firebase.firestore.FieldValue.serverTimestamp()
  });
}

async function deleteWireFromDB(channel) {
  if (!db) return;
  await db.collection("wires").doc(`ch_${channel}`).delete();
}

async function loadHistoryFromDB() {
  if (!db) return;
  try {
    const snap = await db.collection("history")
      .orderBy("timestamp", "desc")
      .limit(MAX_HISTORY)
      .get();
    history = snap.docs.map(doc => ({ id: doc.id, ...doc.data() }));
  } catch (err) {
    console.error("Failed to load history from Firestore:", err);
  }
}

async function clearHistoryFromDB() {
  if (!db) return;
  const snap = await db.collection("history").get();
  if (snap.empty) return;

  // Firestore batches support up to 500 operations
  for (let i = 0; i < snap.docs.length; i += 450) {
    const batch = db.batch();
    snap.docs.slice(i, i + 450).forEach(doc => batch.delete(doc.ref));
    await batch.commit();
  }
}

// ==========================================
// UTILITY HELPERS
// ==========================================
function wireColor(channel) {
  return WIRE_COLORS[(channel - 1) % WIRE_COLORS.length];
}

function wireName(channel) {
  const found = wires.find(w => w.channel === channel);
  return found ? found.name : `Wire ${channel}`;
}

function hasWire(channel) {
  return wires.some(w => w.channel === channel);
}

function esc(text) {
  return String(text ?? "").replace(/[&<>"']/g, c => ({
    "&": "&",
    "<": "<",
    ">": ">",
    '"': '"',
    "'": "'"
  }[c]));
}

// ==========================================
// ROLE PERMISSIONS & VIEW CUSTOMIZATION
// ==========================================
function isAdmin() {
  return Boolean(currentUser && currentUser.role === "Admin");
}

function isSystemMaintenance() {
  return Boolean(currentUser && currentUser.role === "System Maintenance");
}

function isTechnician() {
  return Boolean(currentUser && currentUser.role === "Technician");
}

function canManageWires() {
  return isAdmin() || isSystemMaintenance();
}

function canEditSystemSettings() {
  return isAdmin();
}

function canClearRecords() {
  return isAdmin();
}

function canSendTestEmail() {
  return isAdmin();
}

// ==========================================
// DOM ELEMENTS
// ==========================================
const $ = id => document.getElementById(id);

const loginPage = $("loginPage");
const dashboardPage = $("dashboardPage");
const loginForm = $("loginForm");
const loginError = $("loginError");
const wireGrid = $("wireGrid");
const addWireBtn = $("addWireBtn");
const openSettingsBtn = $("openSettingsBtn");
const faultsOnlyToggleBtn = $("faultsOnlyToggleBtn");
const historyFilterSelect = $("historyFilterSelect");
const testAllBtn = $("testAllBtn");
const logoutBtn = $("logoutBtn");
const clearHistoryBtn = $("clearHistoryBtn");
const exportLogBtn = $("exportLogBtn");
const exportFaultBtn = $("exportFaultBtn");

const manageDialog = $("manageDialog");
const addWireForm = $("addWireForm");
const newWireName = $("newWireName");
const newWireChannel = $("newWireChannel");
const wireList = $("wireList");
const manageMsg = $("manageMsg");

const settingsDialog = $("settingsDialog");
const settingsForm = $("settingsForm");
const maxChannelsInput = $("maxChannelsInput");
const detectionIntervalInput = $("detectionIntervalInput");
const brokerUrlInput = $("brokerUrlInput");
const technicianEmailInput = $("technicianEmailInput");
const maintenanceEmailInput = $("maintenanceEmailInput");
const notifyTechnicianCheck = $("notifyTechnicianCheck");
const notifyMaintenanceCheck = $("notifyMaintenanceCheck");
const settingsMsg = $("settingsMsg");

function showToast(message, type = "info") {
  const stack = $("toastStack");
  if (!stack) return;
  const el = document.createElement("div");
  el.className = `toast ${type}`;
  el.textContent = message;
  stack.appendChild(el);
  setTimeout(() => {
    el.style.opacity = "0";
    el.style.transform = "translateY(6px)";
    el.style.transition = "opacity 0.2s ease, transform 0.2s ease";
    setTimeout(() => el.remove(), 220);
  }, 3800);
}

// ==========================================
// LOGIN & LOGOUT (FIRESTORE AUTHENTICATION)
// ==========================================
document.querySelectorAll("[data-fill]").forEach(btn => {
  btn.addEventListener("click", () => {
    const key = btn.dataset.fill;
    const acc = fallbackAccounts[key];
    if (!acc) return;
    $("username").value = key;
    $("password").value = acc.password;
    loginError.textContent = "";
  });
});

loginForm.addEventListener("submit", async event => {
  event.preventDefault();
  const username = $("username").value.trim();
  const password = $("password").value;
  const submitBtn = loginForm.querySelector('button[type="submit"]');

  if (!username || !password) {
    loginError.textContent = "Enter both username and password.";
    return;
  }

  submitBtn.disabled = true;
  loginError.textContent = "Signing in...";

  try {
    let authenticatedUser = null;

    if (db) {
      await seedDefaultUsersIfNeeded();
      const userDoc = await db.collection("users").doc(username).get();
      if (userDoc.exists && userDoc.data().password === password) {
        authenticatedUser = {
          username,
          role: userDoc.data().role || "Technician"
        };
      }
    } else if (fallbackAccounts[username] && fallbackAccounts[username].password === password) {
      authenticatedUser = {
        username,
        role: fallbackAccounts[username].role
      };
    }

    if (!authenticatedUser) {
      loginError.textContent = "Invalid username or password.";
      return;
    }

    currentUser = authenticatedUser;
    faultsOnlyFilter = false;
    historyFilterMode = "ALL";
    historyFilterSelect.value = "ALL";
    loginError.textContent = "";

    await Promise.all([
      loadSettingsFromDB(),
      loadWiresFromDB(),
      loadHistoryFromDB()
    ]);

    loginPage.classList.add("hidden");
    dashboardPage.classList.remove("hidden");

    applyRoleLayout();
    initializeDashboard();
    showToast(`Signed in as ${currentUser.role}.`, "ok");
  } catch (err) {
    console.error("Login error:", err);
    loginError.textContent = "Database error during sign in. Check Firebase setup.";
  } finally {
    submitBtn.disabled = false;
  }
});

logoutBtn.addEventListener("click", () => {
  stopDetectionLoop();
  if (mqttClient) {
    try { mqttClient.end(); } catch (e) { /* ignore */ }
    mqttClient = null;
  }
  document.body.classList.remove("role-admin", "role-maintenance", "role-technician");
  currentUser = null;
  latestWireData = {};
  previousStatuses = {};
  faultsOnlyFilter = false;
  pendingDeleteChannel = null;
  pendingTests = {};
  lastOnlineState = false;
  brokerState = "connecting";

  dashboardPage.classList.add("hidden");
  loginPage.classList.remove("hidden");
  $("password").value = "";
});

function applyRoleLayout() {
  document.body.classList.remove("role-admin", "role-maintenance", "role-technician");
  const badge = $("userDisplay");
  badge.className = "role-pill";
  badge.textContent = `${currentUser.username} · ${currentUser.role}`;

  if (isAdmin()) {
    document.body.classList.add("role-admin");
    badge.classList.add("admin");
    $("roleBannerTitle").textContent = "Admin Control Workspace";
    $("roleBannerDesc").textContent = "Full access to wire add/rename/delete, channel, interval, and broker settings, EmailJS alerts, exports, and history clearing.";
    $("wireSectionTitle").textContent = "Wire status & diagnostics";
  } else if (isSystemMaintenance()) {
    document.body.classList.add("role-maintenance");
    badge.classList.add("maintenance");
    $("roleBannerTitle").textContent = "System Maintenance Workspace";
    $("roleBannerDesc").textContent = "Operational view for managing wire channels, polling interval, Technician & System Maintenance alerts, and CSV exports.";
    $("wireSectionTitle").textContent = "Managed wire lines";
  } else {
    document.body.classList.add("role-technician");
    badge.classList.add("technician");
    $("roleBannerTitle").textContent = "Technician Field Workspace";
    $("roleBannerDesc").textContent = "Field triage view to filter faults, test continuity, and export CSV logs.";
    $("wireSectionTitle").textContent = "Field wire continuity";
  }

  addWireBtn.classList.toggle("hidden", !canManageWires());
  openSettingsBtn.classList.toggle("hidden", !canEditSystemSettings());
  clearHistoryBtn.classList.toggle("hidden", !canClearRecords());
  faultsOnlyToggleBtn.classList.toggle("hidden", !isTechnician());
  testAllBtn.classList.remove("hidden");
  testAllBtn.disabled = false;

  $("maxChannelsCard").classList.toggle("hidden", !isAdmin());
  $("brokerUrlCard").classList.toggle("hidden", !isAdmin());
  $("detectionIntervalCard").classList.toggle("hidden", !isAdmin() && !isSystemMaintenance());

  syncFaultsOnlyButton();
}

function syncFaultsOnlyButton() {
  faultsOnlyToggleBtn.textContent = faultsOnlyFilter ? "Show all wires" : "Show faults only";
}

faultsOnlyToggleBtn.addEventListener("click", () => {
  faultsOnlyFilter = !faultsOnlyFilter;
  syncFaultsOnlyButton();
  renderWires();
});

historyFilterSelect.addEventListener("change", () => {
  historyFilterMode = historyFilterSelect.value;
  renderHistory();
});

function initializeDashboard() {
  applySettingsLabels();
  renderWires();
  renderHistory();
  startDetectionLoop();
  connectMQTT(false);
}

function applySettingsLabels() {
  const intervalBadge = $("intervalBadge");
  if (intervalBadge) {
    intervalBadge.textContent = `Interval: ${settings.detectionIntervalSec}s`;
  }

  const thresholdBadge = $("thresholdBadge");
  if (thresholdBadge) {
    thresholdBadge.textContent = "Continuity Monitoring Active";
  }

  const maxChannelsLabel = $("maxChannelsLabel");
  if (maxChannelsLabel) {
    maxChannelsLabel.textContent = `${settings.maxChannels} Configured`;
  }

  const detectionMeta = $("detectionMeta");
  if (detectionMeta) {
    detectionMeta.textContent = `Detection every ${settings.detectionIntervalSec}s`;
  }

  const techEmailBadge = $("techEmailBadge");
  if (techEmailBadge) {
    techEmailBadge.textContent = settings.notifyTechnician
      ? settings.technicianEmail
      : "Off";
  }

  const maintenanceEmailBadge = $("maintenanceEmailBadge");
  if (maintenanceEmailBadge) {
    maintenanceEmailBadge.textContent = settings.notifyMaintenance
      ? settings.maintenanceEmail
      : "Off";
  }

  if (!currentUser) return;

  const roleNotice = $("roleNotice");
  if (!roleNotice) return;

  if (isAdmin()) {
    roleNotice.textContent = `Admin mode: manage up to ${settings.maxChannels} channels, MQTT communication settings, email notifications, and database records.`;
  } else if (isSystemMaintenance()) {
    roleNotice.textContent = "System Maintenance mode: manage wire channels, continuity monitoring settings, email notifications, and testing records.";
  } else {
    roleNotice.textContent = "Technician mode: monitor continuity faults and export monitoring records.";
  }
}

// ==========================================
// RENDER WIRES & SUMMARY
// ==========================================
function deviceOnline() {
  return lastTelemetryAt > 0 && (Date.now() - lastTelemetryAt) <= STALE_AFTER_MS;
}

function liveData(id) {
  return deviceOnline() ? latestWireData[id] : null;
}

function wireView(id) {
  const data = latestWireData[id];

  if (!data) {
    return { cls: "waiting", text: "Waiting for data", raw: "--", isFault: false };
  }

  if (!deviceOnline()) {
    return {
      cls: "waiting",
      text: "No device data",
      raw: data.raw,
      isFault: false
    };
  }

  return {
    cls: data.connected ? "connected" : "fault",
    text: data.connected ? "Connected" : "Continuity Loss",
    raw: data.raw,
    isFault: !data.connected
  };
}

function renderWires() {
  let list = [...wires];

  if (isTechnician()) {
    list.sort((a, b) => {
      const aFault = latestWireData[`wire${a.channel}`]?.connected === false ? 0 : 1;
      const bFault = latestWireData[`wire${b.channel}`]?.connected === false ? 0 : 1;
      return aFault - bFault || a.channel - b.channel;
    });
    if (faultsOnlyFilter) {
      list = list.filter(w => latestWireData[`wire${w.channel}`]?.connected === false);
    }
  }

  if (!list.length) {
    const msg = isTechnician() && faultsOnlyFilter
      ? "No active wire faults right now."
      : `No wires configured yet.${canManageWires() ? " Use “Add / manage wires” to add a channel." : ""}`;
    wireGrid.innerHTML = `<div class="empty">${esc(msg)}</div>`;
    updateSummary();
    return;
  }

  wireGrid.innerHTML = list.map(w => {
    const id = `wire${w.channel}`;
    const v = wireView(id);
    const showEdit = canManageWires();
    const showRaw = isAdmin() || isSystemMaintenance();

    return `
      <article class="wire-card ${v.cls}" id="card-${id}" style="--wire:${esc(wireColor(w.channel))}">
        <div>
          <div class="wire-head">
            <span class="led" aria-hidden="true"></span>
            <h3>${esc(w.name)}</h3>
            ${showEdit
              ? `<button type="button" class="edit-wire-btn secondary sm" data-channel="${w.channel}">Edit</button>`
              : ""}
          </div>
          <div class="wire-status-row">
            <span class="status ${v.cls}" id="status-${id}">${v.text}</span>
            <span class="ch-tag mono">CH ${w.channel}</span>
          </div>
          <div class="wire-details">
            ${showRaw ? `<span>Input: <b class="mono" id="raw-${id}">${esc(v.raw)}</b></span>` : `<span>Mode: <b>Field check</b></span>`}
            <span>Slot: <b class="mono">${w.channel}/${settings.maxChannels}</b></span>
          </div>
        </div>
        <div class="card-actions">
          <button type="button" class="test-wire-btn secondary" data-wire="${id}">Test wire</button>
        </div>
      </article>`;
  }).join("");

  updateSummary();
}

function updateWireCard(channel) {
  const id = `wire${channel}`;
  const card = $(`card-${id}`);
  if (!card) return;
  const v = wireView(id);
  card.className = `wire-card ${v.cls}`;
  const statusEl = $(`status-${id}`);
  if (statusEl) {
    statusEl.className = `status ${v.cls}`;
    statusEl.textContent = v.text;
  }
  const rawEl = $(`raw-${id}`);
  if (rawEl) rawEl.textContent = v.raw;
}

function updateSummary() {
  let connected = 0;
  let faulty = 0;

  wires.forEach(w => {
    const id = `wire${w.channel}`;
    const data = liveData(id);
    if (!data) return;
    if (data.connected) {
      connected++;
    } else {
      faulty++;
    }
  });

  const freeSlots = Math.max(0, settings.maxChannels - wires.length);
  $("totalWires").textContent = String(wires.length);
  $("freeChannelsMeta").textContent = `${freeSlots} of ${settings.maxChannels} channels free`;
  $("connectedCount").textContent = String(connected);
  $("faultCount").textContent = String(faulty);
  $("faultSummaryMeta").textContent = faulty > 0
    ? `${faulty} active fault${faulty > 1 ? "s" : ""}`
    : "No active faults";
  $("faultSummaryCard").classList.toggle("alert", faulty > 0);
}

// ==========================================
// ADD / RENAME / DELETE WIRES (FIRESTORE)
// ==========================================
function showManageMsg(text, ok = false) {
  manageMsg.textContent = text;
  manageMsg.className = ok ? "msg ok" : "msg";
}

function nameTaken(name, exceptChannel) {
  return wires.some(w =>
    w.channel !== exceptChannel &&
    w.name.toLowerCase() === name.toLowerCase()
  );
}

function renderManage() {
  const free = Array.from({ length: settings.maxChannels }, (_, i) => i + 1)
    .filter(c => !hasWire(c));

  newWireChannel.innerHTML = free
    .map(c => `<option value="${c}">Channel ${c}</option>`)
    .join("");

  const noSlots = free.length === 0;
  newWireName.disabled = noSlots;
  newWireChannel.disabled = noSlots;
  addWireForm.querySelector('button[type="submit"]').disabled = noSlots;
  newWireName.placeholder = noSlots
    ? `All ${settings.maxChannels} channels are in use`
    : "Wire name, e.g. Garage lights";

  wireList.innerHTML = wires.length
    ? wires.map(w => {
        const confirmRow = pendingDeleteChannel === w.channel
          ? `<div class="confirm-box">
               <span>Delete <b>${esc(w.name)}</b> (Channel ${w.channel})? Past history stays intact.</span>
               <div class="confirm-actions">
                 <button type="button" class="danger-solid sm" data-confirm-delete="${w.channel}">Confirm delete</button>
                 <button type="button" class="secondary sm" data-cancel-delete="${w.channel}">Cancel</button>
               </div>
             </div>`
          : "";

        return `
          <form class="wire-row" data-channel="${w.channel}">
            <span class="chip" style="background:${esc(wireColor(w.channel))}"></span>
            <span class="row-ch">Channel ${w.channel}</span>
            <input type="text" value="${esc(w.name)}" maxlength="24" required
              aria-label="Wire name for channel ${w.channel}">
            <button type="submit" class="secondary sm">Rename</button>
            <button type="button" class="danger sm" data-delete="${w.channel}">Delete</button>
            ${confirmRow}
          </form>`;
      }).join("")
    : `<p class="notice">No wires configured yet. Add one above.</p>`;
}

function openManageModal(focusChannel = null) {
  if (!canManageWires()) return;
  pendingDeleteChannel = null;
  showManageMsg("");
  renderManage();
  if (!manageDialog.open) {
    manageDialog.showModal();
  }
  if (focusChannel !== null) {
    const input = wireList.querySelector(`[data-channel="${focusChannel}"] input`);
    if (input) {
      input.focus();
      input.select();
    }
  }
}

addWireBtn.addEventListener("click", () => openManageModal(null));
$("closeManageBtn").addEventListener("click", () => manageDialog.close());
$("closeManageX").addEventListener("click", () => manageDialog.close());

addWireForm.addEventListener("submit", async event => {
  event.preventDefault();
  if (!canManageWires()) return;

  const name = newWireName.value.trim();
  const channel = Number(newWireChannel.value);

  if (!name) return showManageMsg("Enter a wire name.");
  if (!Number.isInteger(channel) || channel < 1 || channel > settings.maxChannels) {
    return showManageMsg(`Channel must be between 1 and ${settings.maxChannels}.`);
  }
  if (hasWire(channel)) return showManageMsg("That channel is already in use.");
  if (nameTaken(name, channel)) return showManageMsg("Another wire already uses that name.");

  try {
    await saveWireToDB(channel, name);
    wires.push({ channel, name });
    wires.sort((a, b) => a.channel - b.channel);

    addWireForm.reset();
    renderWires();
    renderManage();
    showManageMsg(`Added “${name}” on Channel ${channel}.`, true);
    showToast(`Added “${name}” (Channel ${channel}).`, "ok");
  } catch (err) {
    console.error("Add wire DB error:", err);
    showManageMsg("Failed to save wire to database.");
  }
});

wireList.addEventListener("submit", async event => {
  event.preventDefault();
  if (!canManageWires()) return;

  const row = event.target.closest(".wire-row");
  if (!row) return;
  const channel = Number(row.dataset.channel);
  const input = row.querySelector("input");
  const name = input ? input.value.trim() : "";
  const wire = wires.find(w => w.channel === channel);

  if (!wire || !name) return showManageMsg("Wire name cannot be empty.");
  if (wire.name === name) return showManageMsg("No name change detected.");
  if (nameTaken(name, channel)) return showManageMsg("Another wire already uses that name.");

  try {
    await saveWireToDB(channel, name);
    wire.name = name;
    renderWires();
    renderManage();
    showManageMsg(`Renamed Channel ${channel} to “${name}”.`, true);
    showToast(`Renamed Channel ${channel} to “${name}”.`, "ok");
  } catch (err) {
    console.error("Rename wire DB error:", err);
    showManageMsg("Failed to update wire name in database.");
  }
});

wireList.addEventListener("click", async event => {
  if (!canManageWires()) return;

  const delBtn = event.target.closest("[data-delete]");
  if (delBtn) {
    pendingDeleteChannel = Number(delBtn.dataset.delete);
    renderManage();
    return;
  }

  const cancelBtn = event.target.closest("[data-cancel-delete]");
  if (cancelBtn) {
    pendingDeleteChannel = null;
    renderManage();
    return;
  }

  const confirmBtn = event.target.closest("[data-confirm-delete]");
  if (confirmBtn) {
    const channel = Number(confirmBtn.dataset.confirmDelete);
    const targetWire = wires.find(w => w.channel === channel);
    const removedName = targetWire ? targetWire.name : `Wire ${channel}`;

    try {
      await deleteWireFromDB(channel);
      wires = wires.filter(w => w.channel !== channel);
      delete latestWireData[`wire${channel}`];
      delete previousStatuses[`wire${channel}`];
      pendingDeleteChannel = null;

      renderWires();
      renderManage();
      showManageMsg(`Deleted “${removedName}” from Channel ${channel}.`, true);
      showToast(`Deleted “${removedName}”.`, "ok");
    } catch (err) {
      console.error("Delete wire DB error:", err);
      showManageMsg("Failed to delete wire from database.");
    }
  }
});

// ==========================================
// SETTINGS (FIRESTORE)
// ==========================================
function showSettingsMsg(text, ok = false) {
  settingsMsg.textContent = text;
  settingsMsg.className = ok ? "msg ok" : "msg";
}

function openSettingsModal() {
  if (!canEditSystemSettings()) return;
  showSettingsMsg("");
  maxChannelsInput.value = String(settings.maxChannels);
  detectionIntervalInput.value = String(settings.detectionIntervalSec);
  brokerUrlInput.value = settings.brokerUrl;
  technicianEmailInput.value = settings.technicianEmail;
  maintenanceEmailInput.value = settings.maintenanceEmail;
  notifyTechnicianCheck.checked = settings.notifyTechnician;
  notifyMaintenanceCheck.checked = settings.notifyMaintenance;
  if (!settingsDialog.open) {
    settingsDialog.showModal();
  }
}

openSettingsBtn.addEventListener("click", openSettingsModal);
$("cancelSettingsBtn").addEventListener("click", () => settingsDialog.close());
$("closeSettingsX").addEventListener("click", () => settingsDialog.close());

$("resetSettingsBtn").addEventListener("click", () => {
  maxChannelsInput.value = String(DEFAULT_MAX_CHANNELS);
  detectionIntervalInput.value = String(DEFAULT_DETECTION_INTERVAL_SEC);
  brokerUrlInput.value = DEFAULT_BROKER_URL;
  technicianEmailInput.value = DEFAULT_TECHNICIAN_EMAIL;
  maintenanceEmailInput.value = DEFAULT_MAINTENANCE_EMAIL;
  notifyTechnicianCheck.checked = true;
  notifyMaintenanceCheck.checked = true;
  showSettingsMsg("Defaults loaded. Click Save settings to apply.", true);
});

settingsForm.addEventListener("submit", async event => {
  event.preventDefault();
  if (!canEditSystemSettings()) return;

  const nextMax = isAdmin() ? Number(maxChannelsInput.value) : settings.maxChannels;
  const nextInterval = Number(detectionIntervalInput.value);
  const nextBroker = isAdmin() ? brokerUrlInput.value.trim() : settings.brokerUrl;
  const nextTechEmail = technicianEmailInput.value.trim();
  const nextMaintenanceEmail = maintenanceEmailInput.value.trim();
  const nextNotifyTech = notifyTechnicianCheck.checked;
  const nextNotifyMaintenance = notifyMaintenanceCheck.checked;

  if (!Number.isInteger(nextMax) || nextMax < 1 || nextMax > HARD_MAX_CHANNELS) {
    return showSettingsMsg(`Maximum channels must be a whole number from 1 to ${HARD_MAX_CHANNELS}.`);
  }
  if (!Number.isInteger(nextInterval) || nextInterval < 1 || nextInterval > 60) {
    return showSettingsMsg("Detection interval must be a whole number from 1 to 60 seconds.");
  }
  if (isAdmin() && !nextBroker.startsWith("wss://")) {
    return showSettingsMsg("MQTT broker URL must start with wss://");
  }
  if (nextNotifyTech && !nextTechEmail.includes("@")) {
    return showSettingsMsg("Enter a valid Technician email address.");
  }
  if (nextNotifyMaintenance && !nextMaintenanceEmail.includes("@")) {
    return showSettingsMsg("Enter a valid System Maintenance email address.");
  }

  let removedCount = 0;
  try {
    if (isAdmin()) {
      const outOfRange = wires.filter(w => w.channel > nextMax);
      if (outOfRange.length > 0) {
        removedCount = outOfRange.length;
        await Promise.all(outOfRange.map(w => deleteWireFromDB(w.channel)));
        wires = wires.filter(w => w.channel <= nextMax);
        outOfRange.forEach(w => {
          delete latestWireData[`wire${w.channel}`];
          delete previousStatuses[`wire${w.channel}`];
        });
      }
    }

    const brokerChanged = isAdmin() && nextBroker !== settings.brokerUrl;

    settings = {
      maxChannels: nextMax,
      detectionIntervalSec: nextInterval,
      brokerUrl: nextBroker || DEFAULT_BROKER_URL,
      technicianEmail: nextTechEmail || DEFAULT_TECHNICIAN_EMAIL,
      maintenanceEmail: nextMaintenanceEmail || DEFAULT_MAINTENANCE_EMAIL,
      notifyTechnician: nextNotifyTech,
      notifyMaintenance: nextNotifyMaintenance
    };

    await saveSettingsToDB();
    applySettingsLabels();
    startDetectionLoop();
    renderWires();
    publishCommand({ action: "poll", intervalSec: settings.detectionIntervalSec });

    if (brokerChanged) {
      connectMQTT(true);
    }

    const note = removedCount > 0
      ? `Saved (removed ${removedCount} wire(s) above channel ${nextMax}).`
      : "Settings saved.";
    showSettingsMsg(note, true);
    showToast(note, "ok");
    settingsDialog.close();
  } catch (err) {
    console.error("Save settings DB error:", err);
    showSettingsMsg("Failed to save settings to database.");
  }
});

// ==========================================
// TEST COMMANDS, TECHNICIAN TRIAGE & TELEMETRY
// ==========================================
wireGrid.addEventListener("click", event => {
  const edit = event.target.closest(".edit-wire-btn");
  if (edit && canManageWires()) {
    openManageModal(Number(edit.dataset.channel));
    return;
  }

  const button = event.target.closest(".test-wire-btn");
  if (!button) return;

  const wireId = button.dataset.wire;
  const ch = Number(wireId.replace("wire", ""));
  requestTest([ch]);
});

testAllBtn.addEventListener("click", () => {
  if (!currentUser) return;
  if (!wires.length) {
    showToast("No wires configured to test.", "err");
    return;
  }
  requestTest(wires.map(w => w.channel));
});

function publishCommand(command) {
  if (!mqttClient || !mqttClient.connected) return false;
  mqttClient.publish(COMMAND_TOPIC, JSON.stringify(command), error => {
    if (error) console.error("Command publishing failed:", error);
  });
  return true;
}

function requestTest(channels) {
  const who = currentUser ? currentUser.username : "user";
  if (!publishCommand({ action: "test", channels, by: who })) {
    showToast("Broker is offline, so the test could not be sent.", "err");
    return;
  }
  channels.forEach(ch => { pendingTests[`wire${ch}`] = who; });
  showToast(
    channels.length > 1 ? "Testing all wires..." : `Testing ${wireName(channels[0])}...`,
    "info"
  );
  setTimeout(() => {
    if (channels.some(ch => pendingTests[`wire${ch}`])) {
      channels.forEach(ch => { delete pendingTests[`wire${ch}`]; });
      showToast("No reply from the ESP32. Is the Wokwi simulation running?", "err");
    }
  }, 3500);
}

// ==========================================
// REAL EMAILJS DISPATCH (TECHNICIAN & SYSTEM MAINTENANCE)
// ==========================================
async function dispatchFaultNotifications(label, isTest = false) {
  if (typeof emailjs === "undefined") {
    showToast("EmailJS library not loaded.", "err");
    return;
  }

  const recipients = [];
  if (settings.notifyTechnician && settings.technicianEmail) {
    recipients.push({ role: "Technician", to_email: settings.technicianEmail });
  }
  if (settings.notifyMaintenance && settings.maintenanceEmail) {
    recipients.push({ role: "System Maintenance", to_email: settings.maintenanceEmail });
  }

  if (!recipients.length) {
    showToast("Turn on Technician or System Maintenance email in Settings first.", "err");
    return;
  }

  const baseParams = {
    wire_id: label,
    voltage: "Continuity lost (digital check)",
    detected_at: new Date().toLocaleString(),
    message: isTest
      ? "Test notification from WireWorks."
      : "A continuity loss has been detected on a monitored wire channel."
  };

  const sentRoles = [];
  const failedRoles = [];

  for (const r of recipients) {
    try {
      await emailjs.send(
        EMAILJS_SERVICE_ID,
        EMAILJS_TEMPLATE_ID,
        {
          ...baseParams,
          to_email: r.to_email,
          recipient_email: r.to_email,
          recipient_role: r.role
        },
        { publicKey: EMAILJS_PUBLIC_KEY }
      );
      sentRoles.push(`${r.role} (${r.to_email})`);
    } catch (err) {
      console.error(`EmailJS error for ${r.role}:`, err);
      failedRoles.push(`${r.role} (${err?.text || err?.message || "send failed"})`);
    }
  }

  if (sentRoles.length && !failedRoles.length) {
    showToast(`Email sent to ${sentRoles.join(" & ")}.`, "ok");
  } else if (sentRoles.length && failedRoles.length) {
    showToast(`Sent to ${sentRoles.join(", ")}; failed for ${failedRoles.join(", ")}.`, "err");
  } else {
    showToast(`EmailJS failed: ${failedRoles.join(", ")}.`, "err");
  }
}

// ==========================================
// MQTT CLIENT
// ==========================================
function setBrokerStatus(text) {
  const el = $("mqttStatus");
  if (el) el.textContent = text;
}

function refreshLiveState(force = false) {
  if (!currentUser) return;
  const online = deviceOnline();
  let label;
  if (brokerState === "online") {
    label = online ? "Live · ESP32" : "Online · no ESP32 data";
  } else {
    label = ({
      connecting: "Connecting...",
      reconnecting: "Reconnecting...",
      offline: "Offline",
      error: "MQTT error"
    })[brokerState] || "Connecting...";
  }
  setBrokerStatus(label);

  if (force || online !== lastOnlineState) {
    lastOnlineState = online;
    renderWires();
  }
}

function connectMQTT(reconnectFresh = false) {
  if (reconnectFresh && mqttClient) {
    try { mqttClient.end(true); } catch (e) { /* ignore */ }
    mqttClient = null;
  }
  if (mqttClient) return;

  if (typeof mqtt === "undefined") {
    setBrokerStatus("MQTT library not loaded");
    return;
  }

  brokerState = "connecting";
  refreshLiveState();

  try {
    mqttClient = mqtt.connect(settings.brokerUrl, {
      clientId: "wireworks_dashboard_" + Math.random().toString(16).slice(2, 10),
      clean: true,
      connectTimeout: 8000,
      reconnectPeriod: 4000
    });
  } catch (e) {
    console.error("MQTT connect failed:", e);
    brokerState = "error";
    refreshLiveState();
    return;
  }

  mqttClient.on("connect", () => {
    console.log("MQTT connected, subscribing to", TELEMETRY_TOPIC);
    brokerState = "online";
    mqttClient.subscribe(TELEMETRY_TOPIC, err => {
      if (err) console.error("Subscribe error:", err);
    });
    refreshLiveState();
    publishCommand({ action: "poll", intervalSec: settings.detectionIntervalSec });
  });

  mqttClient.on("reconnect", () => { brokerState = "reconnecting"; refreshLiveState(); });
  mqttClient.on("offline",   () => { brokerState = "offline";      refreshLiveState(); });
  mqttClient.on("error", err => {
    console.error("MQTT error:", err);
    brokerState = "error";
    refreshLiveState();
  });

  mqttClient.on("message", (topic, message) => {
    if (topic !== TELEMETRY_TOPIC) return;
    try {
      const payload = JSON.parse(message.toString());
      const items = payload.channels || payload.wires || [];
      if (!Array.isArray(items)) return;

      lastTelemetryAt = Date.now();
      const changedAny = items.map(processTelemetryItem).some(Boolean);

      if (!currentUser) return;
      refreshLiveState();
      if (isTechnician() && changedAny) {
        renderWires();
      } else {
        wires.forEach(w => updateWireCard(w.channel));
        updateSummary();
      }
    } catch (error) {
      console.error("Invalid telemetry message:", error);
    }
  });
}

function processTelemetryItem(item) {
  const channel = Number(item.id);
  if (!Number.isInteger(channel) || channel < 1 || channel > HARD_MAX_CHANNELS) {
    return false;
  }

  const id = `wire${channel}`;
  const connected =
    item.connected === true ||
    item.connected === 1 ||
    item.connected === "true" ||
    item.connected === "1";

  latestWireData[id] = {
    connected,
    raw: item.raw !== undefined ? item.raw : (connected ? "HIGH" : "LOW")
  };

  if (!hasWire(channel)) return false;

  const oldStatus = previousStatuses[id];
  const newStatus = connected ? "CONNECTED" : "FAULT";
  const result = connected ? "Continuity detected" : "Continuity loss";
  const changed = oldStatus !== newStatus;

  const tester = pendingTests[id];
  if (tester) {
    delete pendingTests[id];
    addHistory(channel, newStatus, result, `Manual test by ${tester}`);
  } else if ((oldStatus !== undefined && changed) || (oldStatus === undefined && !connected)) {
    addHistory(channel, newStatus, result, "Status change");
  }

  const newFault = newStatus === "FAULT" && (oldStatus === "CONNECTED" || oldStatus === undefined);
  if (newFault) {
    const now = Date.now();
    if (now - (lastEmailAt[id] || 0) >= EMAIL_COOLDOWN_MS) {
      lastEmailAt[id] = now;
      dispatchFaultNotifications(`${wireName(channel)} (Channel ${channel})`);
    }
  }

  previousStatuses[id] = newStatus;
  return changed;
}

// ==========================================
// DETECTION INTERVAL LOOP
// ==========================================
function stopDetectionLoop() {
  if (detectionTimerId) {
    clearInterval(detectionTimerId);
    detectionTimerId = null;
  }
  if (countdownTimerId) {
    clearInterval(countdownTimerId);
    countdownTimerId = null;
  }
}

function startDetectionLoop() {
  stopDetectionLoop();
  secondsUntilScan = settings.detectionIntervalSec;
  $("nextScanCountdown").textContent = `Next: ${secondsUntilScan}s`;

  countdownTimerId = setInterval(() => {
    if (!currentUser) return;
    secondsUntilScan = Math.max(0, secondsUntilScan - 1);
    $("nextScanCountdown").textContent = `Next: ${secondsUntilScan}s`;
    refreshLiveState();
  }, 1000);

  detectionTimerId = setInterval(() => {
    if (!currentUser) return;
    secondsUntilScan = settings.detectionIntervalSec;
    $("nextScanCountdown").textContent = `Next: ${secondsUntilScan}s`;
    publishCommand({ action: "poll", intervalSec: settings.detectionIntervalSec });
  }, settings.detectionIntervalSec * 1000);
}

// ==========================================
// HISTORY (FIRESTORE) & CSV EXPORTS
// ==========================================
async function addHistory(channel, status, result = "", note = "") {
  const entry = {
    date: new Date().toLocaleString(),
    timestamp: Date.now(),
    wire: wireName(channel),
    channel,
    status,
    result,
    note
  };

  history.unshift(entry);
  history = history.slice(0, MAX_HISTORY);
  renderHistory();

  if (db) {
    try {
      const docRef = await db.collection("history").add(entry);
      entry.id = docRef.id;
    } catch (err) {
      console.error("Failed to save history entry to Firestore:", err);
    }
  }
}

function filteredHistory() {
  if (historyFilterMode === "FAULT") {
    return history.filter(item => item.status === "FAULT");
  }
  if (historyFilterMode === "CONNECTED") {
    return history.filter(item => item.status === "CONNECTED");
  }
  return history;
}

function renderHistory() {
  const body = $("historyBody");
  const rows = filteredHistory();
  if (!rows.length) {
    body.innerHTML = `<tr><td colspan="6">No matching history entries.</td></tr>`;
    return;
  }

  body.innerHTML = rows.map(item => {
    const cls = item.status === "FAULT" ? "fault" : "connected";
    const label = item.status === "FAULT" ? "Fault" : "Connected";
    return `
      <tr>
        <td class="mono">${esc(item.date)}</td>
        <td>${esc(item.wire)}</td>
        <td class="mono">${esc(item.channel ?? "--")}</td>
        <td><span class="pill ${cls}">${label}</span></td>
        <td class="mono">${esc(item.result ?? item.voltage ?? "--")}</td>
        <td>${esc(item.note || "--")}</td>
      </tr>`;
  }).join("");
}

clearHistoryBtn.addEventListener("click", async () => {
  if (!canClearRecords()) return;
  if (!history.length) {
    showToast("History is already empty.", "info");
    return;
  }

  try {
    await clearHistoryFromDB();
    history = [];
    renderHistory();
    renderWires();
    showToast("Cleared detection history.", "ok");
  } catch (err) {
    console.error("Clear history DB error:", err);
    showToast("Failed to clear history in database.", "err");
  }
});

function csvCell(value) {
  let text = String(value ?? "");
  if (/^[=+\-@]/.test(text)) text = "'" + text;
  return `"${text.replace(/"/g, '""')}"`;
}

function downloadCSV(filename, rows) {
  const csv = rows.map(row => row.map(csvCell).join(",")).join("\r\n");
  const blob = new Blob(["\ufeff" + csv], { type: "text/csv;charset=utf-8" });
  const url = URL.createObjectURL(blob);
  const link = document.createElement("a");
  link.href = url;
  link.download = filename;
  document.body.appendChild(link);
  link.click();
  link.remove();
  setTimeout(() => URL.revokeObjectURL(url), 500);
}

function exportHistory(faultsOnly) {
  const rows = faultsOnly
    ? history.filter(item => item.status === "FAULT")
    : filteredHistory();

  if (!rows.length) {
    showToast(
      faultsOnly
        ? "No fault records available to export yet."
        : "No log entries available to export yet.",
      "err"
    );
    return;
  }

  const stamp = new Date().toISOString().slice(0, 10);
  const slug = faultsOnly ? "fault-record" : "log";
  downloadCSV(`wireworks-${slug}-${stamp}.csv`, [
    ["Date and Time", "Wire", "Channel", "Status", "Detection Result", "Notes"],
    ...rows.map(item => [
      item.date,
      item.wire,
      item.channel ?? "",
      item.status,
      item.result ?? item.voltage ?? "",
      item.note || ""
    ])
  ]);

  showToast(
    faultsOnly
      ? `Exported ${rows.length} fault record(s).`
      : `Exported ${rows.length} log entry(ies).`,
    "ok"
  );
}

$("exportLogBtn").addEventListener("click", () => exportHistory(false));
$("exportFaultBtn").addEventListener("click", () => exportHistory(true));