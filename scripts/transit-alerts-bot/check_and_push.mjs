#!/usr/bin/env node
/**
 * MiRuta Valle MX — $0 Real-Time Transit Alert Push Bot (Node.js 20+, zero dependencies)
 *
 * Monitors official CDMX / Valle de México live status feeds:
 *  1. SEMOVI Bandeja Estado Servicio (Metro L1–L12, Metrobús L1–L7, Trolebús & Tren Ligero, Cablebús L1–L3)
 *  2. Metrobús ServicioMB live page
 *
 * Compares live state against the previous run snapshot to detect:
 *  - New disruptions (closures, detours, interventions, major delays)
 *  - Service restorations ("✅ <Línea> reanuda servicio regular")
 *
 * Sends high-priority data-only FCM HTTP v1 pushes to topic "alertas_vallemx"
 * so Android invokes MiRutaMessagingService immediately (even in background/Doze)
 * and cross-deduplicates with FavoriteAlertsWorker using the exact same dedup_key.
 *
 * Usage:
 *   node scripts/transit-alerts-bot/check_and_push.mjs --dry-run
 *   node scripts/transit-alerts-bot/check_and_push.mjs --test-push
 *   FIREBASE_SERVICE_ACCOUNT_JSON='...' node scripts/transit-alerts-bot/check_and_push.mjs
 */

import crypto from "node:crypto";
import fs from "node:fs";
import path from "node:path";

const SEMOVI_BASE_URL =
  "https://incidentesmovilidad.cdmx.gob.mx/public/bandejaEstadoServicio.xhtml?idMedioTransporte=";
const SERVICIO_MB_URL = "https://www.metrobus.cdmx.gob.mx/ServicioMB";
const DEFAULT_TOPIC = process.env.FCM_TOPIC || "alertas_vallemx";
const MAX_PUSHES_PER_RUN = Number(process.env.MAX_PUSHES_PER_RUN || 5);
const RESEND_COOLDOWN_MS = 2 * 60 * 60 * 1000; // 2 hours anti-flapping cooldown
const FETCH_TIMEOUT_MS = 14_000;

const args = process.argv.slice(2);
const DRY_RUN = args.includes("--dry-run") || process.env.DRY_RUN === "true";
const TEST_PUSH = args.includes("--test-push") || process.env.TEST_PUSH === "true";
const NOTIFY_ON_COLD_START =
  args.includes("--notify-on-cold-start") || process.env.NOTIFY_ON_COLD_START === "true";
const stateFileArg = args.find((a) => a.startsWith("--state-file="))?.split("=")[1];
const STATE_FILE =
  stateFileArg ||
  process.env.STATE_FILE ||
  path.resolve(process.cwd(), ".cache/transit-alerts-state.json");

// ---------------------------------------------------------------------------
// Text normalization & dedup helpers (mirrors Kotlin FavoriteAlertsWorker)
// ---------------------------------------------------------------------------

function decodeHtmlEntities(text) {
  return text
    .replace(/&nbsp;/gi, " ")
    .replace(/&amp;/gi, "&")
    .replace(/&quot;/gi, '"')
    .replace(/&#39;|&apos;/gi, "'")
    .replace(/&lt;/gi, "<")
    .replace(/&gt;/gi, ">")
    .replace(/&aacute;|&#225;/gi, "á")
    .replace(/&eacute;|&#233;/gi, "é")
    .replace(/&iacute;|&#237;/gi, "í")
    .replace(/&oacute;|&#243;/gi, "ó")
    .replace(/&uacute;|&#250;/gi, "ú")
    .replace(/&ntilde;|&#241;/gi, "ñ")
    .replace(/&Aacute;/g, "Á")
    .replace(/&Eacute;/g, "É")
    .replace(/&Iacute;/g, "Í")
    .replace(/&Oacute;/g, "Ó")
    .replace(/&Uacute;/g, "Ú")
    .replace(/&Ntilde;/g, "Ñ");
}

/**
 * Matches TransitNetworkRepository.normalizeName() in Android so dedup_key is identical.
 */
function normalizeName(text) {
  return String(text || "")
    .normalize("NFD")
    .replace(/[\u0300-\u036f]/g, "")
    .toLowerCase()
    .replace(/[^a-z0-9\s]/g, " ")
    .replace(/\s+/g, " ")
    .trim();
}

function buildDedupKey(lineId, title) {
  return `dedup_${String(lineId).toLowerCase()}_${normalizeName(title)}`;
}

async function fetchWithTimeout(url, options = {}) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), FETCH_TIMEOUT_MS);
  try {
    return await fetch(url, { ...options, signal: controller.signal });
  } finally {
    clearTimeout(timer);
  }
}

// ---------------------------------------------------------------------------
// 1. Official SEMOVI Live Status Scraper (stc, mb, ste, cb + PrimeFaces p.2)
// ---------------------------------------------------------------------------

function mapIconToLine(code, iconSrc) {
  const file = String(iconSrc || "")
    .split("/")
    .pop()
    .split(".")[0]
    .toLowerCase();

  if (code === "stc") {
    const suffix = file.replace(/^stc/, "").toUpperCase();
    if (suffix === "A") return { system: "stc", lineId: "metro_la", lineName: "Metro Línea A" };
    if (suffix === "B") return { system: "stc", lineId: "metro_lb", lineName: "Metro Línea B" };
    const num = Number.parseInt(suffix, 10);
    if (num >= 1 && num <= 12) {
      return { system: "stc", lineId: `metro_l${num}`, lineName: `Metro Línea ${num}` };
    }
    return { system: "stc", lineId: "metro_l1", lineName: "Metro CDMX" };
  }

  if (code === "mb") {
    const num = Number.parseInt(file.replace(/^mb/, ""), 10) || 1;
    return { system: "mb", lineId: `mb_l${num}`, lineName: `Metrobús Línea ${num}` };
  }

  if (code === "cb") {
    const num = Number.parseInt(file.replace(/^cb/, ""), 10) || 1;
    return { system: "cb", lineId: `cb_l${num}`, lineName: `Cablebús Línea ${num}` };
  }

  if (code === "ste") {
    if (file.startsWith("te")) {
      const num = Number.parseInt(file.replace(/^te/, ""), 10) || 1;
      return { system: "ste", lineId: `tb_l${num}`, lineName: `Trolebús Línea ${num}` };
    }
    if (file.includes("tl")) {
      return { system: "tl", lineId: "tl_l1", lineName: "Tren Ligero" };
    }
    return { system: "ste", lineId: "tb_l10", lineName: "Trolebús / Tren Ligero" };
  }

  return { system: "stc", lineId: "metro_l1", lineName: "Movilidad Integrada" };
}

function parseSemoviRowsHtml(code, html, updatedTime) {
  const rowRegex = /<tr[^>]*class="ui-widget-content[^"]*"[^>]*>([\s\S]*?)<\/tr>/gi;
  const tdRegex = /<td[^>]*>([\s\S]*?)<\/td>/gi;
  const srcRegex = /src="([^"]+)"/i;

  const alerts = [];
  let rowMatch;
  while ((rowMatch = rowRegex.exec(html)) !== null) {
    const rowHtml = rowMatch[1];
    const iconSrc = srcRegex.exec(rowHtml)?.[1] || "";
    const tds = [];
    let tdMatch;
    tdRegex.lastIndex = 0;
    while ((tdMatch = tdRegex.exec(rowHtml)) !== null) {
      const clean = decodeHtmlEntities(
        tdMatch[1].replace(/<[^>]+>/g, " ").replace(/\s+/g, " ").trim()
      );
      tds.push(clean);
    }
    if (tds.length < 3) continue;

    const status = tds[1];
    const affectedStations = tds[2] || "Línea Completa";
    const extraInfo = tds[3] || "";
    const statusLower = status.toLowerCase();

    if (
      !statusLower ||
      statusLower.includes("servicio regular") ||
      statusLower.includes("sin afectaci") ||
      statusLower.includes("operación normal") ||
      statusLower.includes("operacion normal")
    ) {
      continue;
    }

    const line = mapIconToLine(code, iconSrc);
    const extraLower = extraInfo.toLowerCase();
    let severity = "MODERATE";
    if (
      statusLower.includes("sin servicio") ||
      statusLower.includes("cerrad") ||
      statusLower.includes("suspensi") ||
      statusLower.includes("interrupci") ||
      extraLower.includes("sin servicio") ||
      statusLower.includes("intervenci") ||
      statusLower.includes("evento") ||
      statusLower.includes("provisional") ||
      statusLower.includes("desv")
    ) {
      severity = "HIGH";
    }

    const cleanStation =
      !affectedStations || affectedStations.toLowerCase() === "ninguna"
        ? "Línea Completa"
        : affectedStations;

    const bodyParts = [];
    if (cleanStation !== "Línea Completa") {
      bodyParts.push(`Estaciones afectadas: ${cleanStation}`);
    } else if (!extraInfo || !extraInfo.toLowerCase().startsWith(statusLower)) {
      bodyParts.push(status);
    }
    if (extraInfo) {
      bodyParts.push(extraInfo);
    }

    const title = `${line.lineName}: ${status}`;
    alerts.push({
      feed: `semovi_${code}`,
      system: line.system,
      lineId: line.lineId,
      lineName: line.lineName,
      stationName: cleanStation,
      severity,
      title,
      body: bodyParts.join(" · "),
      updatedTime,
    });
  }
  return alerts;
}

function extractSetCookies(headers) {
  if (typeof headers.getSetCookie === "function") {
    return headers
      .getSetCookie()
      .map((c) => c.split(";")[0])
      .filter(Boolean)
      .join("; ");
  }
  const raw = headers.get("set-cookie") || "";
  return raw
    .split(/,(?=\s*[A-Za-z0-9_.-]+=)/)
    .map((c) => c.split(";")[0].trim())
    .filter(Boolean)
    .join("; ");
}

async function fetchSemoviSystem(code, fetchPage2) {
  const url = `${SEMOVI_BASE_URL}${code}`;
  const resp = await fetchWithTimeout(url, {
    headers: { "User-Agent": "Mozilla/5.0 (Linux; Android 14) AppleWebKit/537.36" },
  });
  if (!resp.ok) {
    throw new Error(`SEMOVI ${code} HTTP ${resp.status}`);
  }
  const cookie = extractSetCookies(resp.headers);
  const page1Html = await resp.text();

  const timeMatch = /Actualizaci[oó]n:\s*([0-9]{1,2}:[0-9]{2})/i.exec(page1Html);
  const updatedTime = timeMatch?.[1] || "";

  const alerts = parseSemoviRowsHtml(code, page1Html, updatedTime);

  if (fetchPage2 && cookie) {
    const vsMatch = /name="jakarta\.faces\.ViewState"[^>]*value="([^"]+)"/i.exec(page1Html);
    if (vsMatch?.[1]) {
      const form = new URLSearchParams({
        "jakarta.faces.partial.ajax": "true",
        "jakarta.faces.source": "frmEstadoServicio:tblEstadoServicio",
        "jakarta.faces.partial.execute": "frmEstadoServicio:tblEstadoServicio",
        "jakarta.faces.partial.render": "frmEstadoServicio:tblEstadoServicio",
        "frmEstadoServicio:tblEstadoServicio": "frmEstadoServicio:tblEstadoServicio",
        "frmEstadoServicio:tblEstadoServicio_pagination": "true",
        "frmEstadoServicio:tblEstadoServicio_first": "10",
        "frmEstadoServicio:tblEstadoServicio_rows": "10",
        "frmEstadoServicio:tblEstadoServicio_skipChildren": "true",
        "frmEstadoServicio:tblEstadoServicio_encodeFeature": "true",
        frmEstadoServicio: "frmEstadoServicio",
        "jakarta.faces.ViewState": vsMatch[1],
      });
      try {
        const resp2 = await fetchWithTimeout(url, {
          method: "POST",
          headers: {
            "User-Agent": "Mozilla/5.0 (Linux; Android 14) AppleWebKit/537.36",
            Cookie: cookie,
            "Faces-Request": "partial/ajax",
            "Content-Type": "application/x-www-form-urlencoded",
          },
          body: form.toString(),
        });
        if (resp2.ok) {
          const page2Html = await resp2.text();
          alerts.push(...parseSemoviRowsHtml(code, page2Html, updatedTime));
        }
      } catch (err) {
        console.warn(`[warn] SEMOVI ${code} page 2 failed: ${err.message}`);
      }
    }
  }

  return alerts;
}

// ---------------------------------------------------------------------------
// 2. Official Metrobús ServicioMB Scraper
// ---------------------------------------------------------------------------

async function fetchServicioMb() {
  const resp = await fetchWithTimeout(SERVICIO_MB_URL, {
    headers: { "User-Agent": "MiRutaValleMX-Bot/1.0" },
  });
  if (!resp.ok) {
    throw new Error(`ServicioMB HTTP ${resp.status}`);
  }
  const html = await resp.text();
  const plain = decodeHtmlEntities(
    html
      .replace(/<script[\s\S]*?<\/script>/gi, " ")
      .replace(/<style[\s\S]*?<\/style>/gi, " ")
      .replace(/<[^>]+>/g, "\n")
  );
  const lines = plain
    .split("\n")
    .map((l) => l.trim())
    .filter(Boolean);

  const lineHeaderRegex = /L[ií]nea\s+([1-7])\b/i;
  const issueKeywords = [
    "sin servicio",
    "servicio provisional",
    "desvío",
    "desvio",
    "estación cerrada",
    "estacion cerrada",
    "interrupción",
    "interrupcion",
    "obstrucción",
    "obstruccion",
    "marcha lenta",
    "afectación",
    "afectacion",
    "movilización",
    "movilizacion",
    "manifestación",
    "manifestacion",
  ];

  let currentLineNum = null;
  const alerts = [];
  for (const text of lines) {
    const m = lineHeaderRegex.exec(text);
    if (m) currentLineNum = Number.parseInt(m[1], 10);
    const lower = text.toLowerCase();
    const hasIssue = issueKeywords.some((k) => lower.includes(k));
    const isNormal = lower.includes("servicio regular") || lower.includes("sin afectaciones");
    if (hasIssue && !isNormal && text.length >= 14 && text.length <= 320) {
      const ln = currentLineNum || 1;
      const severity =
        lower.includes("sin servicio") ||
        lower.includes("cerrada") ||
        lower.includes("interrupci")
          ? "HIGH"
          : "MODERATE";
      const lineName = `Metrobús Línea ${ln}`;
      alerts.push({
        feed: "serviciomb",
        system: "mb",
        lineId: `mb_l${ln}`,
        lineName,
        stationName: "Línea Completa",
        severity,
        title: `${lineName}: Afectación en servicio`,
        body: text,
        updatedTime: "",
      });
    }
  }
  return alerts;
}

// ---------------------------------------------------------------------------
// 3. Strict Breaking-Transit Google News RSS (catches Mexibús, Suburbano,
//    El Insurgente, and sudden Metro/Metrobús/Trolebús outages within 45 min)
// ---------------------------------------------------------------------------

async function fetchBreakingTransitRss(nowMs) {
  const query =
    '("Metro CDMX" OR "Metrobús" OR "Trolebús" OR "Cablebús" OR "Tren Ligero" OR "Mexibús" OR "Mexicable" OR "Tren Suburbano" OR "El Insurgente") ' +
    '("sin servicio" OR "cierra estación" OR "cierran estación" OR "estación cerrada" OR "suspende servicio" OR "suspenden servicio" OR "marcha lenta" OR "desalojo" OR "bloqueo" OR "desvío" OR "falla" OR "detenido" OR "aglomeración") when:1d';
  const url = `https://news.google.com/rss/search?q=${encodeURIComponent(query)}&hl=es-419&gl=MX&ceid=MX:es-419`;

  const resp = await fetchWithTimeout(url, {
    headers: { "User-Agent": "MiRutaValleMX-Bot/1.0" },
  });
  if (!resp.ok) {
    throw new Error(`BreakingRSS HTTP ${resp.status}`);
  }
  const xml = await resp.text();

  const MAX_AGE_MS = 45 * 60 * 1000; // Only breaking incidents published within last 45 min
  const excludePatterns = [
    /congreso|presupuesto|rehabilitaci[oó]n|renovaci[oó]n|licitaci[oó]n|2027|2028|as[ií]\s+quedar[aá]|historia|aniversario|tarifa|pasaje|mota-engil|inversi[oó]n|proyecto|inaugur/i,
  ];
  const disruptionPatterns = [
    /sin servicio|cierr[ae]n?\s+(la\s+)?estaci[oó]n|estaci[oó]n(es)?\s+cerrada|suspend[ae]n?\s+(el\s+)?servicio|marcha lenta|desaloj|bloque[oa]|desv[ií]o|falla\s+(el[eé]ctrica|mec[aá]nica|t[eé]cnica|en)|cortocircuito|humo|inundaci[oó]n|aglomeraci[oó]n|choque|detenid[oa]/i,
  ];

  const detectSystem = (text) => {
    const l = text.toLowerCase();
    if (l.includes("metrobús") || l.includes("metrobus")) return { system: "mb", lineId: "mb_rss", lineName: "Metrobús CDMX" };
    if (l.includes("trolebús") || l.includes("trolebus")) return { system: "ste", lineId: "tb_rss", lineName: "Trolebús CDMX" };
    if (l.includes("tren ligero")) return { system: "tl", lineId: "tl_l1", lineName: "Tren Ligero" };
    if (l.includes("cablebús") || l.includes("cablebus")) return { system: "cb", lineId: "cb_rss", lineName: "Cablebús CDMX" };
    if (l.includes("mexibús") || l.includes("mexibus")) return { system: "mb", lineId: "mexibus_rss", lineName: "Mexibús Edomex" };
    if (l.includes("mexicable")) return { system: "cb", lineId: "mexicable_rss", lineName: "Mexicable Edomex" };
    if (l.includes("suburbano")) return { system: "stc", lineId: "suburbano_l1", lineName: "Tren Suburbano" };
    if (l.includes("insurgente")) return { system: "stc", lineId: "insurgente_l1", lineName: "Tren El Insurgente" };
    if (l.includes("metro")) return { system: "stc", lineId: "metro_rss", lineName: "Metro CDMX" };
    return null;
  };

  const itemRegex = /<item>([\s\S]*?)<\/item>/gi;
  const alerts = [];
  let match;
  while ((match = itemRegex.exec(xml)) !== null) {
    const block = match[1];
    const rawTitle = decodeHtmlEntities(/<title>([\s\S]*?)<\/title>/i.exec(block)?.[1] || "").trim();
    const pubDateStr = (/<pubDate>([\s\S]*?)<\/pubDate>/i.exec(block)?.[1] || "").trim();
    const outlet = decodeHtmlEntities(/<source[^>]*>([\s\S]*?)<\/source>/i.exec(block)?.[1] || "").trim();

    if (!rawTitle || !pubDateStr) continue;
    const pubMs = Date.parse(pubDateStr);
    if (!Number.isFinite(pubMs) || nowMs - pubMs > MAX_AGE_MS || pubMs - nowMs > 10 * 60 * 1000) {
      continue;
    }

    const cleanTitle = rawTitle.replace(/\s+-\s+[^-]+$/, "").trim();
    if (excludePatterns.some((re) => re.test(cleanTitle))) continue;
    if (!disruptionPatterns.some((re) => re.test(cleanTitle))) continue;

    const sys = detectSystem(cleanTitle);
    if (!sys) continue;

    const severity = /sin servicio|cerrada|cierra|suspend|desaloj|choque|cortocircuito|humo|bloqueo/i.test(cleanTitle)
      ? "HIGH"
      : "MODERATE";

    const shortHeadline =
      cleanTitle.length > 76 ? `${cleanTitle.slice(0, 73).trim()}...` : cleanTitle;
    const title = cleanTitle.toLowerCase().includes(sys.lineName.split(" ")[0].toLowerCase())
      ? shortHeadline
      : `${sys.lineName}: ${shortHeadline}`;

    alerts.push({
      feed: "breaking_rss",
      system: sys.system,
      lineId: sys.lineId,
      lineName: sys.lineName,
      stationName: "Línea Completa",
      severity,
      title,
      body: outlet ? `${cleanTitle} · Fuente: ${outlet}` : cleanTitle,
      updatedTime: "",
    });
  }

  return alerts.slice(0, 3);
}

// ---------------------------------------------------------------------------
// Merge & group incidents by semantic dedup_key (matches FavoriteAlertsWorker)
// ---------------------------------------------------------------------------

function mergeAlerts(rawAlerts) {
  const byDedup = new Map();
  for (const alert of rawAlerts) {
    const dedupKey = buildDedupKey(alert.lineId, alert.title);
    if (!byDedup.has(dedupKey)) {
      byDedup.set(dedupKey, []);
    }
    byDedup.get(dedupKey).push(alert);
  }

  const merged = new Map();
  for (const [dedupKey, group] of byDedup.entries()) {
    const primary = group[0];
    const stations = [
      ...new Set(
        group
          .map((a) => a.stationName.trim())
          .filter((s) => s && s.toLowerCase() !== "línea completa")
      ),
    ];
    let body = primary.body;
    if (stations.length > 1) {
      const joined = stations.slice(0, 5).join(", ");
      const extraSuffix = stations.length > 5 ? ` (+${stations.length - 5} más)` : "";
      body = `Estaciones afectadas: ${joined}${extraSuffix}`;
    }
    merged.set(dedupKey, {
      dedupKey,
      feed: primary.feed,
      system: primary.system,
      lineId: primary.lineId,
      lineName: primary.lineName,
      severity: group.some((a) => a.severity === "HIGH") ? "HIGH" : primary.severity,
      title: primary.title,
      body: body.slice(0, 240),
      updatedTime: primary.updatedTime,
    });
  }
  return merged;
}

// ---------------------------------------------------------------------------
// FCM HTTP v1 Auth & Publisher (zero external packages)
// ---------------------------------------------------------------------------

function loadServiceAccount() {
  const raw = process.env.FIREBASE_SERVICE_ACCOUNT_JSON;
  if (!raw || !raw.trim()) {
    throw new Error(
      "Missing FIREBASE_SERVICE_ACCOUNT_JSON environment variable. " +
        "Set it in GitHub Repository Secrets (or run with --dry-run)."
    );
  }
  const trimmed = raw.trim();
  const jsonText = trimmed.startsWith("{")
    ? trimmed
    : Buffer.from(trimmed, "base64").toString("utf8");
  const sa = JSON.parse(jsonText);
  if (!sa.client_email || !sa.private_key || !sa.project_id) {
    throw new Error("Invalid Firebase service account JSON (missing client_email/private_key/project_id).");
  }
  return sa;
}

function base64UrlEncode(input) {
  return Buffer.from(input)
    .toString("base64")
    .replace(/\+/g, "-")
    .replace(/\//g, "_")
    .replace(/=+$/g, "");
}

async function getGoogleAccessToken(sa) {
  const nowSec = Math.floor(Date.now() / 1000);
  const header = base64UrlEncode(JSON.stringify({ alg: "RS256", typ: "JWT" }));
  const claimSet = base64UrlEncode(
    JSON.stringify({
      iss: sa.client_email,
      scope: "https://www.googleapis.com/auth/firebase.messaging",
      aud: "https://oauth2.googleapis.com/token",
      iat: nowSec,
      exp: nowSec + 3600,
    })
  );
  const unsignedJwt = `${header}.${claimSet}`;
  const signer = crypto.createSign("RSA-SHA256");
  signer.update(unsignedJwt);
  const signature = signer
    .sign(sa.private_key, "base64")
    .replace(/\+/g, "-")
    .replace(/\//g, "_")
    .replace(/=+$/g, "");
  const assertion = `${unsignedJwt}.${signature}`;

  const resp = await fetchWithTimeout("https://oauth2.googleapis.com/token", {
    method: "POST",
    headers: { "Content-Type": "application/x-www-form-urlencoded" },
    body: new URLSearchParams({
      grant_type: "urn:ietf:params:oauth:grant-type:jwt-bearer",
      assertion,
    }).toString(),
  });
  const payload = await resp.json();
  if (!resp.ok || !payload.access_token) {
    throw new Error(`OAuth2 token exchange failed (${resp.status}): ${JSON.stringify(payload)}`);
  }
  return payload.access_token;
}

async function sendFcmDataMessage({ projectId, accessToken, topic, data }) {
  const url = `https://fcm.googleapis.com/v1/projects/${projectId}/messages:send`;
  const body = {
    message: {
      topic,
      android: {
        priority: "HIGH",
        ttl: "1800s",
      },
      data: Object.fromEntries(
        Object.entries(data).map(([k, v]) => [k, String(v ?? "")])
      ),
    },
  };

  if (DRY_RUN) {
    console.log("[DRY-RUN] Would push to FCM topic", topic, "->", JSON.stringify(body.message.data));
    return { dryRun: true };
  }

  const resp = await fetchWithTimeout(url, {
    method: "POST",
    headers: {
      Authorization: `Bearer ${accessToken}`,
      "Content-Type": "application/json",
    },
    body: JSON.stringify(body),
  });
  const result = await resp.json();
  if (!resp.ok) {
    throw new Error(`FCM send failed (${resp.status}): ${JSON.stringify(result)}`);
  }
  console.log("[FCM] Sent:", result.name, "|", data.title);
  return result;
}

// ---------------------------------------------------------------------------
// State persistence
// ---------------------------------------------------------------------------

function loadState() {
  try {
    if (fs.existsSync(STATE_FILE)) {
      return JSON.parse(fs.readFileSync(STATE_FILE, "utf8"));
    }
  } catch (err) {
    console.warn(`[warn] Could not read state file ${STATE_FILE}: ${err.message}`);
  }
  return null;
}

function saveState(state) {
  fs.mkdirSync(path.dirname(STATE_FILE), { recursive: true });
  fs.writeFileSync(STATE_FILE, JSON.stringify(state, null, 2), "utf8");
}

// ---------------------------------------------------------------------------
// Main orchestration
// ---------------------------------------------------------------------------

async function main() {
  const nowMs = Date.now();

  if (TEST_PUSH) {
    const sa = DRY_RUN ? { project_id: "miruta-valle-mx" } : loadServiceAccount();
    const accessToken = DRY_RUN ? "dry-run-token" : await getGoogleAccessToken(sa);
    await sendFcmDataMessage({
      projectId: sa.project_id,
      accessToken,
      topic: DEFAULT_TOPIC,
      data: {
        title: "MiRuta Valle MX · Alertas activas",
        body: "Las notificaciones en tiempo real de Metro, Metrobús, Trolebús y Cablebús están funcionando.",
        dedup_key: `test_${nowMs}`,
        line_id: "metro_l1",
        system: "stc",
        severity: "HIGH",
        event_type: "restored",
        updated_at: new Date(nowMs).toISOString(),
      },
    });
    return;
  }

  const feedSpecs = [
    { name: "semovi_stc", fn: () => fetchSemoviSystem("stc", true) },
    { name: "semovi_mb", fn: () => fetchSemoviSystem("mb", true) },
    { name: "semovi_ste", fn: () => fetchSemoviSystem("ste", true) },
    { name: "semovi_cb", fn: () => fetchSemoviSystem("cb", false) },
    { name: "serviciomb", fn: () => fetchServicioMb() },
    { name: "breaking_rss", fn: () => fetchBreakingTransitRss(nowMs) },
  ];

  const settled = await Promise.allSettled(feedSpecs.map((f) => f.fn()));
  const succeededFeeds = new Set();
  const rawAlerts = [];

  settled.forEach((res, idx) => {
    const name = feedSpecs[idx].name;
    if (res.status === "fulfilled") {
      succeededFeeds.add(name);
      // Avoid duplicating Metrobús ServicioMB rows when SEMOVI mb already reported active alerts on same line
      if (name === "serviciomb") {
        const semoviMbLines = new Set(
          rawAlerts.filter((a) => a.feed === "semovi_mb").map((a) => a.lineId)
        );
        rawAlerts.push(...res.value.filter((a) => !semoviMbLines.has(a.lineId)));
      } else {
        rawAlerts.push(...res.value);
      }
      console.log(`[feed] ${name}: OK (${res.value.length} active rows)`);
    } else {
      console.warn(`[feed] ${name}: FAILED (${res.reason?.message || res.reason})`);
    }
  });

  if (succeededFeeds.size === 0) {
    console.error("[error] All official transit feeds failed; preserving previous state.");
    process.exitCode = 1;
    return;
  }

  const currentMerged = mergeAlerts(rawAlerts);
  const prevState = loadState();
  const isColdStart = prevState === null;
  const prevActive = prevState?.active || {};
  const recentSent = prevState?.recentSent || {};

  // Prune expired cooldown records (> 24h)
  const prunedRecent = {};
  for (const [k, ts] of Object.entries(recentSent)) {
    if (nowMs - ts < 24 * 60 * 60 * 1000) {
      prunedRecent[k] = ts;
    }
  }

  const pushesToSend = [];

  if (isColdStart && !NOTIFY_ON_COLD_START) {
    console.log(
      `[init] Cold start: seeded ${currentMerged.size} active official alerts without blasting notifications.`
    );
  } else {
    // A. Detect NEW incidents
    for (const [dedupKey, alert] of currentMerged.entries()) {
      const wasActive = Boolean(prevActive[dedupKey]);
      const lastSentAt = prunedRecent[dedupKey] || 0;
      const inCooldown = nowMs - lastSentAt < RESEND_COOLDOWN_MS;
      if (!wasActive && !inCooldown) {
        pushesToSend.push({
          title: alert.title,
          body: alert.body,
          dedup_key: dedupKey,
          line_id: alert.lineId,
          system: alert.system,
          severity: alert.severity,
          event_type: "incident",
          updated_at: new Date(nowMs).toISOString(),
        });
      }
    }

    // B. Detect SERVICE RESTORED on lines whose feed succeeded and now have 0 active incidents
    const currentLinesWithAlerts = new Set([...currentMerged.values()].map((a) => a.lineId));
    const restoredLinesAlreadyQueued = new Set();

    for (const [oldDedupKey, oldAlert] of Object.entries(prevActive)) {
      if (oldAlert.feed === "breaking_rss") continue; // RSS items age out, never imply service restored
      if (currentMerged.has(oldDedupKey)) continue;
      if (!succeededFeeds.has(oldAlert.feed)) continue; // Don't falsely announce restored if feed failed
      if (currentLinesWithAlerts.has(oldAlert.lineId)) continue; // Line still has another disruption
      if (restoredLinesAlreadyQueued.has(oldAlert.lineId)) continue;

      const restoredKey = `restored_${oldAlert.lineId}`;
      const lastRestoredAt = prunedRecent[restoredKey] || 0;
      if (nowMs - lastRestoredAt < RESEND_COOLDOWN_MS) continue;

      restoredLinesAlreadyQueued.add(oldAlert.lineId);
      pushesToSend.push({
        title: `${oldAlert.lineName} reanuda servicio regular`,
        body: `Se normalizó la circulación en ${oldAlert.lineName} tras el aviso previo (${oldAlert.title}).`,
        dedup_key: oldDedupKey,
        line_id: oldAlert.lineId,
        system: oldAlert.system,
        severity: "INFO",
        event_type: "restored",
        updated_at: new Date(nowMs).toISOString(),
      });
    }
  }

  console.log(
    `[summary] Active merged alerts: ${currentMerged.size} | New pushes queued: ${pushesToSend.length}`
  );

  if (pushesToSend.length > 0) {
    const rank = (p) =>
      p.event_type === "restored" ? 1 : p.severity === "HIGH" ? 0 : 2;
    pushesToSend.sort((a, b) => rank(a) - rank(b));
    const batch = pushesToSend.slice(0, MAX_PUSHES_PER_RUN);
    const sa = DRY_RUN ? { project_id: "miruta-valle-mx" } : loadServiceAccount();
    const accessToken = DRY_RUN ? "dry-run-token" : await getGoogleAccessToken(sa);

    for (const data of batch) {
      await sendFcmDataMessage({
        projectId: sa.project_id,
        accessToken,
        topic: DEFAULT_TOPIC,
        data,
      });
      const stampKey =
        data.event_type === "restored" ? `restored_${data.line_id}` : data.dedup_key;
      prunedRecent[stampKey] = nowMs;
    }
  }

  // Build next state, preserving alerts for any feed that failed temporarily this run
  const nextActive = {};
  for (const [k, oldAlert] of Object.entries(prevActive)) {
    if (!succeededFeeds.has(oldAlert.feed)) {
      nextActive[k] = oldAlert;
    }
  }
  for (const [k, alert] of currentMerged.entries()) {
    nextActive[k] = alert;
  }

  saveState({
    updatedAt: new Date(nowMs).toISOString(),
    active: nextActive,
    recentSent: prunedRecent,
  });
}

main().catch((err) => {
  console.error("[fatal]", err);
  process.exitCode = 1;
});
