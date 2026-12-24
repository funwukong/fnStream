// guoapp_host.mjs —— guoapp 模块（manifest.json + main.js，同步 CommonJS）的
// Node 宿主垫片 + 契约映射。由 sidecar.mjs 在 site.engine == "guoapp" 时分流。
//
// guoapp 契约（同步）：categories() / catalogPage(page, category, filters) /
// search(page, query) / detail(sourceId) -> {drama, chapters} /
// resolveMedia(task) -> {url, variants, credentials}，模块经全局 host.* 访问
// 网络（host.fetch / host.fetchText 均为同步返回）。
// 本桥把同步 host 垫在 sidecar 既有 sync_http（Atomics.wait + Worker）上，
// 并把结果映射成 idj 插件同形输出（{items} / {id,title,lines} / {streams}），
// 使 Python 侧搜索/独立库/详情/播放链无需新增源类型即可复用。
import {
  createHash, createHmac, createCipheriv, createDecipheriv,
  randomBytes as cryptoRandomBytes, createECDH, hkdfSync,
} from "node:crypto";
import { gzipSync, gunzipSync } from "node:zlib";
import { load as cheerioLoad } from "./node_vendor/cheerio.min.js";
import path from "node:path";
import fs from "node:fs";
import { fileURLToPath } from "node:url";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const modules = new Map(); // script+mtime+size -> {mod, siteId}
const storages = new Map(); // siteId -> Map
const caches = new Map(); // source -> Map(key -> {value, expires})

let _syncRequest = null;
async function ensureSync() {
  if (!_syncRequest) {
    const m = await import(path.join(HERE, "sync_http.mjs"));
    _syncRequest = m.syncRequest;
  }
  return _syncRequest;
}

function elog(...a) {
  try {
    process.stderr.write("[guoapp] " + a.map((x) =>
      typeof x === "string" ? x : JSON.stringify(x)).join(" ") + "\n");
  } catch (_) { /* 日志失败不影响调用 */ }
}

// ---------------- 域名授权（manifest hosts/hostSuffixes/aliases/baseUrl） ----------------
function allowPatterns(site) {
  const man = (site && site.guoapp_manifest) || {};
  const out = [];
  for (const k of ["hosts", "hostSuffixes", "aliases"]) {
    if (Array.isArray(man[k])) for (const v of man[k]) out.push(String(v || ""));
  }
  if (man.baseUrl) {
    try { out.push(new URL(String(man.baseUrl)).hostname); } catch (_) { /* 忽略坏 baseUrl */ }
  }
  return out.map((s) => s.trim().toLowerCase()).filter(Boolean);
}

function checkAllowed(u, patterns) {
  let url;
  try { url = new URL(String(u)); } catch (_) { throw new Error("地址无效：" + u); }
  if (url.protocol !== "https:" && url.protocol !== "http:") {
    throw new Error("只允许 http(s)：" + u);
  }
  if (url.username || url.password) throw new Error("网址不可携带凭证");
  const host = url.hostname.toLowerCase();
  const declared = patterns.some((pat) => {
    if (pat.startsWith("*.")) return host.endsWith(pat.slice(1)) && host.length > pat.length - 1;
    if (pat.startsWith(".")) return host === pat.slice(1) || host.endsWith(pat);
    return host === pat;
  });
  // manifest 明确声明的 IP 主机（如 nyku baseUrl http://152.69.197.88:8787）
  // 是模块作者自报的源站，放行该 IP；未声明的 IP/本机仍拦（防 SSRF）。
  const declaredIp = declared && /^\d{1,3}(\.\d{1,3}){3}$/.test(host);
  if (!declaredIp && (/^\d{1,3}(\.\d{1,3}){3}$/.test(host) || host === "localhost"
      || host.endsWith(".local") || host.endsWith(".lan")
      || host.endsWith(".internal") || /^\[?[0-9a-f:]+\]?$/i.test(host))) {
    throw new Error("不允许直接访问 IP/本机：" + host);
  }
  if (url.port && !["80", "443"].includes(String(url.port)) && !declaredIp) {
    throw new Error("不允许非标准端口：" + host + ":" + url.port);
  }
  if (patterns.length && !declared) {
    throw new Error("域名未在模块 manifest 声明：" + host);
  }
  return url;
}

// ---------------- 同步 HTTP（sync_http 桥） ----------------
function syncFetch(site, opts) {
  const o = opts || {};
  const url = checkAllowed(o.url, allowPatterns(site));
  const headers = Object.assign({}, o.headers || {});
  const has = (name) => Object.keys(headers).some((k) => k.toLowerCase() === name);
  if (o.userAgent && !has("user-agent")) headers["User-Agent"] = String(o.userAgent);
  if (o.referer && !has("referer")) headers["Referer"] = String(o.referer);
  if (o.cookie && !has("cookie")) headers["Cookie"] = String(o.cookie);
  if (!has("accept-language")) headers["Accept-Language"] = "zh-CN,zh;q=0.9,en;q=0.7";
  let timeout = Math.min(Math.max(Number(o.timeoutMs || o.timeout || 20000), 1000), 45000);
  const _dl = Number(globalThis.__fnDeadlineMs || 0);
  if (_dl) timeout = Math.max(1000, Math.min(timeout, _dl - Date.now()));
  // 二进制模式（binary:true 或 body 为字节）：请求体 base64 过桥、
  // 响应 body 回 Uint8Array（黄豆等加密接口靠它，文本通道会毁密文）。
  const binary = !!o.binary || o.body instanceof Uint8Array
    || Array.isArray(o.body);
  const req = {
    method: String(o.method || "GET").toUpperCase(),
    headers,
    timeout,
    redirect: o.followRedirects === false ? "manual" : "follow",
  };
  if (binary) {
    req.bodyBase64 = Buffer.from(toBytes(o.body)).toString("base64");
    req.responseType = "bytes";
  } else if (o.body != null && o.body !== ""
      && !["GET", "HEAD"].includes(req.method)) {
    // 模块常给 GET 带 body:""（剧果），Node fetch 直接抛错；空 body 丢弃
    req.body = o.body;
  }
  const res = _syncRequest(url.href, req);
  if (res.error && !res.status) throw new Error("网络错误：" + res.error);
  const limit = Number(o.limit || 0);
  if (binary) {
    let bytes = new Uint8Array(
      Buffer.from(String(res.contentBase64 || ""), "base64"));
    if (limit > 0 && bytes.length > limit) bytes = bytes.slice(0, limit);
    return {
      status: res.status || 0,
      url: res.url || url.href,
      headers: res.headers || {},
      body: bytes,
      text: dec.decode(bytes),
    };
  }
  let body = String(res.content || "");
  if (limit > 0 && body.length > limit) body = body.slice(0, limit);
  return {
    status: res.status || 0,
    url: res.url || url.href,
    headers: res.headers || {},
    body,
    text: body,
  };
}

// ---------------- HTML 树（host.parseHtml） ----------------
function domToTree(node) {
  if (!node) return { tag: undefined, text: "", children: [] };
  if (node.type === "text") return { text: node.data || "", children: [] };
  const children = (node.children || []).map(domToTree);
  if (node.type === "root") return { tag: "#root", attrs: {}, children };
  return {
    tag: String(node.name || node.tagName || "").toLowerCase(),
    attrs: Object.assign({}, node.attribs || {}),
    children,
  };
}
function parseHtml(body) {
  const $ = cheerioLoad(String(body == null ? "" : body));
  return domToTree($.root().get(0));
}

// ---------------- URL / 编解码小件 ----------------
function parseUrl(raw) {
  const s = String(raw == null ? "" : raw).trim();
  try {
    const u = new URL(s);
    return {
      href: u.href, scheme: u.protocol.replace(/:$/, ""), host: u.host,
      hostname: u.hostname, port: u.port, path: u.pathname,
      query: u.search.replace(/^\?/, ""), fragment: u.hash.replace(/^#/, ""),
      userInfo: u.username ? (u.password ? u.username + ":" + u.password : u.username) : "",
    };
  } catch (_) {
    const m = /^([^?#]*)(\?([^#]*))?(#(.*))?$/.exec(s) || [];
    return {
      href: s, scheme: "", host: "", hostname: "", port: "",
      path: m[1] || "", query: m[3] || "", fragment: m[5] || "", userInfo: "",
    };
  }
}
function resolveUrl(base, ref) {
  try { return new URL(String(ref), String(base)).href; }
  catch (_) { return String(ref == null ? "" : ref); }
}
const enc = new TextEncoder();
const dec = new TextDecoder();
function toBytes(v) {
  if (Array.isArray(v)) return Uint8Array.from(v.map((x) => Number(x) & 0xff));
  if (v instanceof Uint8Array) return v;
  return enc.encode(String(v == null ? "" : v));
}

// ---------------- guoapp 原生 host 能力补齐 ----------------
// 实测缺失会整模块失败：cacheGet/Set（剧果/黄豆/女優庫…）、randomBytes、
// aesCbc*（果果/黄豆）、gzip/gunzip、exclusive、reserve、preferredSite、
// finishMedia、preserveIntegers、aesGcm*/ecdhP256*/hkdfSha256（黄果AI）、
// fetchPlaylist（剧果）。按原生签名补齐，字节统一 Uint8Array。
function aesCbc(key, iv, data, encrypt) {
  const k = toBytes(key);
  const algo = "aes-" + (k.length * 8) + "-cbc";
  const fn = encrypt ? createCipheriv : createDecipheriv;
  const c = fn(algo, k, toBytes(iv));
  c.setAutoPadding(false); // 模块自己 pad/unpad
  return new Uint8Array(Buffer.concat([c.update(toBytes(data)), c.final()]));
}
function preserveIntegers(text) {
  // 大整数（>15 位）转字符串防 JSON.parse 精度丢失；跳过字符串内内容
  const s = String(text == null ? "" : text);
  let out = "", i = 0;
  while (i < s.length) {
    const ch = s[i];
    if (ch === '"') {
      let j = i + 1;
      while (j < s.length && s[j] !== '"') { if (s[j] === "\\") j++; j++; }
      out += s.slice(i, j + 1); i = j + 1; continue;
    }
    const m = /^-?\d{16,}(?![\d.])/.exec(s.slice(i));
    if (m && (i === 0 || /[\s:[{,]/.test(s[i - 1]))) {
      out += '"' + m[0] + '"'; i += m[0].length; continue;
    }
    out += ch; i++;
  }
  return out;
}

function makeHost(site) {
  // host.source 是模块 id 本身（dramaId=source:sid、chapterId=
  // source:sid:key，模块靠 split(":")[1] 还原 sid）；此前拼成
  // guoapp:guoapp:<id> 多一层，zhibo 多线路/剧果分集校验全错位。
  const source = String(site.guoapp_module_id
    || String(site.id || "module").replace(/^guoapp:/, ""));
  const host = {
    source,
    version: { app: "fnStream", spec: "guoapp-bridge" },
    dramaId: (sid) => source + ":" + String(sid == null ? "" : sid),
    chapterId: (sid, key) => source + ":" + String(sid == null ? "" : sid)
      + ":" + String(key == null ? "" : key),
    fetch: (opts) => syncFetch(site, opts),
    fetchText: (opts) => syncFetch(site, opts),
    parseHtml,
    parseUrl,
    resolveUrl,
    utf8Encode: (s) => Array.from(enc.encode(String(s == null ? "" : s))),
    utf8Decode: (bytes) => dec.decode(toBytes(bytes)),
    base64Encode: (s) => Buffer.from(toBytes(s)).toString("base64"),
    base64Decode: (s) => Array.from(Buffer.from(String(s || ""), "base64")),
    hexEncode: (s) => Buffer.from(toBytes(s)).toString("hex"),
    hexDecode: (s) => Array.from(Buffer.from(String(s || ""), "hex")),
    // 原生 host 的 hash 返回字节（模块 hexEncode(sha256(bytes)) 取 hex）
    md5: (s) => new Uint8Array(createHash("md5").update(toBytes(s)).digest()),
    sha1: (s) => new Uint8Array(createHash("sha1").update(toBytes(s)).digest()),
    sha256: (s) => new Uint8Array(
      createHash("sha256").update(toBytes(s)).digest()),
    hmacSha256: (key, data) => createHmac("sha256", String(key || ""))
      .update(String(data == null ? "" : data), "utf8").digest("hex"),
    now: () => Date.now(),
    log: (...a) => elog(...a),
    settings: (site && site.settings) || {},
    storage: {
      get: (k) => {
        const m = storages.get(source);
        return m && m.has(String(k)) ? m.get(String(k)) : null;
      },
      set: (k, v) => {
        if (!storages.has(source)) storages.set(source, new Map());
        storages.get(source).set(String(k), v === undefined ? null : v);
      },
      remove: (k) => {
        const m = storages.get(source);
        if (m) m.delete(String(k));
      },
    },
    // guoapp 原生宿主把媒体交给播放器准备；桥里原样透传给契约映射层。
    prepareWebMedia: (media, _channel) => media || {},
    finishMedia: (media) => media || {},
    cacheGet: (k) => {
      const m = caches.get(source);
      const row = m && m.get(String(k));
      if (!row) return null;
      if (row.expires && Date.now() > row.expires) {
        m.delete(String(k)); return null;
      }
      return row.value;
    },
    cacheSet: (k, v, ttlMs) => {
      if (!caches.has(source)) caches.set(source, new Map());
      const m = caches.get(source);
      if (v === null || v === undefined) { m.delete(String(k)); return; }
      const ttl = Number(ttlMs || 0);
      m.set(String(k), { value: v, expires: ttl > 0 ? Date.now() + ttl : 0 });
    },
    randomBytes: (n) => new Uint8Array(
      cryptoRandomBytes(Math.max(0, Math.min(Number(n) || 0, 4096)))),
    exclusive: (fn) => fn(),
    reserve: (opts) => String((opts && opts.url) || ""),
    preferredSite: () => String(
      ((site.guoapp_manifest || {}).baseUrl) || ""),
    preserveIntegers,
    aesCbcEncrypt: (key, iv, data) => aesCbc(key, iv, data, true),
    aesCbcDecrypt: (key, iv, data) => aesCbc(key, iv, data, false),
    aesGcmSeal: (key, nonce, data, aad) => {
      const k = toBytes(key);
      const c = createCipheriv("aes-" + (k.length * 8) + "-gcm",
        k, toBytes(nonce));
      if (aad != null) c.setAAD(toBytes(aad));
      const body = Buffer.concat([c.update(toBytes(data)), c.final()]);
      return new Uint8Array(Buffer.concat([body, c.getAuthTag()]));
    },
    aesGcmOpen: (key, nonce, data, aad) => {
      const k = toBytes(key);
      const bytes = Buffer.from(toBytes(data));
      const c = createDecipheriv("aes-" + (k.length * 8) + "-gcm",
        k, toBytes(nonce));
      if (aad != null) c.setAAD(toBytes(aad));
      c.setAuthTag(bytes.subarray(bytes.length - 16));
      return new Uint8Array(Buffer.concat([
        c.update(bytes.subarray(0, bytes.length - 16)), c.final()]));
    },
    hkdfSha256: (secret, salt, info, len) => new Uint8Array(hkdfSync(
      "sha256", toBytes(secret), toBytes(salt), toBytes(info),
      Math.max(1, Math.min(Number(len) || 32, 8160)))),
    ecdhP256KeyPair: () => {
      const e = createECDH("prime256v1");
      const publicKey = new Uint8Array(e.generateKeys());
      return { privateKey: new Uint8Array(e.getPrivateKey()), publicKey };
    },
    ecdhP256: (privateKey, publicKey) => {
      const e = createECDH("prime256v1");
      e.setPrivateKey(Buffer.from(toBytes(privateKey)));
      return new Uint8Array(e.computeSecret(Buffer.from(toBytes(publicKey))));
    },
    gzip: (data) => new Uint8Array(gzipSync(Buffer.from(toBytes(data)))),
    gunzip: (data) => new Uint8Array(gunzipSync(Buffer.from(toBytes(data)))),
    fetchPlaylist: (opts) => {
      const o = opts || {};
      const url = checkAllowed(o.url, []);
      const headers = {};
      if (o.referer) headers.Referer = String(o.referer);
      const creds = o.credentials || {};
      if (creds.userAgent) headers["User-Agent"] = String(creds.userAgent);
      if (creds.cookie) headers.Cookie = String(creds.cookie);
      const res = _syncRequest(url.href, {
        method: "GET", headers, timeout: 20000, redirect: "follow",
      });
      if (res.error && !res.status) throw new Error("网络错误：" + res.error);
      if (res.status < 200 || res.status >= 300) {
        throw new Error("HTTP " + res.status);
      }
      const playlist = String(res.content || "");
      let durationMs = 0;
      for (const m of playlist.matchAll(/#EXTINF:([\d.]+)/g)) {
        durationMs += Math.round(Number(m[1]) * 1000);
      }
      return { playlist, url: res.url || url.href, durationMs };
    },
  };
  return host;
}

function loadModule(site) {
  const script = String(site.script || "");
  if (!script) throw new Error("缺少 guoapp 模块脚本");
  const candidate = path.isAbsolute(script) ? script : path.join(HERE, script);
  let st;
  try { st = fs.statSync(candidate); }
  catch (_) { throw new Error("guoapp 模块脚本不存在：" + script); }
  const key = candidate + "::" + st.mtimeMs + "::" + st.size;
  if (modules.has(key)) return modules.get(key);
  const source = fs.readFileSync(candidate, "utf8");
  const host = makeHost(site);
  const moduleObj = { exports: {} };
  const runner = new Function("host", "console", "module", "exports", `
    (function(){ 'use strict';
      ${source}
    })();
    return module.exports;
  `);
  const mod = runner(host, {
    log: (...a) => elog(...a), info: (...a) => elog(...a),
    warn: (...a) => elog(...a), error: (...a) => elog(...a),
  }, moduleObj, moduleObj.exports);
  if (!mod || typeof mod !== "object") throw new Error("guoapp 模块未导出对象");
  const rec = { mod, host };
  modules.set(key, rec);
  return rec;
}

// ---------------- 契约映射：guoapp -> idj 同形 ----------------
function mapItem(it) {
  if (!it || typeof it !== "object") return null;
  const sid = String(it.sourceId != null ? it.sourceId : (it.id || "")).trim();
  const title = String(it.title || it.name || "").trim();
  if (!sid || !title) return null;
  const eps = Number(it.episodeCount || it.totalEpisode || 0);
  const remarks = String(it.remark || it.badge || it.desc || it.intro || "").trim()
    || (eps > 0 ? eps + "集" : "");
  return {
    id: sid,
    title,
    cover: String(it.cover || it.coverUrl || ""),
    remarks,
    type_name: String(it.categoryName || it.channelName || "短剧"),
    desc: String(it.intro || it.desc || ""),
    year: String(it.onlineDate || it.year || "").slice(0, 4),
  };
}
function mapItems(res) {
  const rows0 = Array.isArray(res) ? res : ((res && res.items) || []);
  const rows = Array.isArray(rows0) ? rows0 : [];
  return { items: rows.map(mapItem).filter(Boolean),
           hasMore: !!(res && res.hasMore) };
}
// 修 bug「黄豆guoapp cats.map宿主兼容」：categories() 返回形态
// 不统一——数组 / {categories|items|list:[...]} / {id:name} 字典
// 都有模块在用（黄豆回字典，旧代码 cats.map 直接抛错 home 必挂）。
// 统一归一成 [{id,name}]，认不出的回空表不抛错。
function normCats(raw) {
  let rows = raw;
  if (rows && !Array.isArray(rows) && typeof rows === "object") {
    rows = rows.categories || rows.items || rows.list || rows.data || rows;
  }
  if (Array.isArray(rows)) {
    return rows.map((c) => {
      if (c && typeof c === "object") {
        return { id: String(c.id != null ? c.id : (c.value != null ? c.value : "")),
                 name: String(c.name || c.title || c.label || c.id || "") };
      }
      return { id: String(c == null ? "" : c), name: String(c == null ? "" : c) };
    }).filter((c) => c.id !== "");
  }
  if (rows && typeof rows === "object") {
    return Object.entries(rows).map(([id, v]) => ({
      id: String(id),
      name: String((v && typeof v === "object")
        ? (v.name || v.title || id) : (v == null ? id : v)),
    })).filter((c) => c.id !== "");
  }
  return [];
}
function modCats(mod) {
  if (typeof mod.categories !== "function") return [];
  try { return normCats(mod.categories()); } catch (_) { return []; }
}

function encodeEpisode(sourceId, chapter) {
  const payload = JSON.stringify({ d: String(sourceId), c: chapter || {} });
  return "guo1." + Buffer.from(payload, "utf8").toString("base64url");
}
function decodeEpisode(episodeId) {
  const s = String(episodeId || "");
  if (!s.startsWith("guo1.")) return null;
  try {
    const obj = JSON.parse(Buffer.from(s.slice(5), "base64url").toString("utf8"));
    return obj && typeof obj === "object" ? obj : null;
  } catch (_) { return null; }
}

function mapDetail(site, res, fallbackId) {
  const drama = (res && res.drama) || res || {};
  const chapters = (res && res.chapters) || drama.chapters || [];
  const sid = String(drama.sourceId != null ? drama.sourceId
    : (fallbackId || drama.id || "")).trim();
  const base = mapItem(Object.assign({}, drama, { sourceId: sid })) || {
    id: sid, title: String(drama.title || drama.name || sid), cover: "",
    remarks: "", type_name: "短剧", desc: "", year: "",
  };
  const episodes = (Array.isArray(chapters) ? chapters : []).map((ch, i) => ({
    id: encodeEpisode(sid, ch),
    name: String((ch && ch.title) || ("第" + (i + 1) + "集")),
  }));
  return Object.assign({}, base, {
    lines: episodes.length
      ? [{ name: String(site.name || "guoapp"), episodes }] : [],
  });
}

function streamHeaders(media, variant) {
  const creds = (variant && variant.credentials) || (media && media.credentials) || {};
  const headers = {};
  const put = (k, v) => { if (v) headers[k] = String(v); };
  put("User-Agent", creds.userAgent || creds.user_agent);
  put("Referer", (variant && variant.referer) || (media && media.referer) || creds.referer);
  put("Origin", creds.origin);
  put("Cookie", creds.cookie);
  for (const src of [creds.headers, variant && variant.headers, media && media.headers]) {
    if (src && typeof src === "object") {
      for (const [k, v] of Object.entries(src)) put(k, v);
    }
  }
  return headers;
}
function mapPlay(media) {
  if (!media || typeof media !== "object") return { streams: [] };
  // 主线路（media.url）必须排第一，variants 是备用线；此前有
  // variants 时只取 variants，最优主线路被丢掉（zhibo 多线路中招）。
  const variants = [media].concat(
    Array.isArray(media.variants) ? media.variants : []);
  const streams = [];
  const seen = new Set();
  for (const v of variants) {
    const url = String((v && (v.url || v.src)) || "");
    if (!/^https?:\/\//i.test(url) || seen.has(url)) continue;
    seen.add(url);
    streams.push({ url, headers: streamHeaders(media, v),
                   label: String((v && v.label) || "") });
  }
  return { streams };
}

export async function handleGuoappRequest(req) {
  const site = req.site || {};
  const method = String(req.method || "");
  const args = Array.isArray(req.args) ? req.args : [];
  const arg = (args.length && args[0] && typeof args[0] === "object") ? args[0] : {};
  try {
    await ensureSync();
    const { mod, host } = loadModule(site);
    let result;
    if (method === "home") {
      let cat = "";
      const homeCats = modCats(mod);
      if (homeCats.length) cat = homeCats[0].id;
      if (typeof mod.catalogPage !== "function") {
        throw new Error("guoapp 模块未实现 catalogPage");
      }
      result = mapItems(mod.catalogPage(1, cat, {}));
      // 带回分类表：独立库深翻要按分类逐页 category，此前丢弃导致
      // 深翻只能用空分类（模块可能返空/错分类）。
      result.categories = homeCats;
    } else if (method === "category") {
      if (typeof mod.catalogPage !== "function") {
        throw new Error("guoapp 模块未实现 catalogPage");
      }
      let catId = String(arg.id || "");
      if (!catId) {
        const cats = modCats(mod);
        if (cats.length) catId = cats[0].id;
      }
      result = mapItems(mod.catalogPage(
        Number(arg.page || 1), catId, arg.filters || {}));
    } else if (method === "search") {
      if (typeof mod.search !== "function") {
        throw new Error("guoapp 模块未实现 search");
      }
      result = mapItems(mod.search(
        Number(arg.page || 1), String(arg.keyword || "")));
    } else if (method === "detail") {
      if (typeof mod.detail !== "function") {
        throw new Error("guoapp 模块未实现 detail");
      }
      result = mapDetail(site, mod.detail(String(arg.id || "")), String(arg.id || ""));
    } else if (method === "play") {
      if (typeof mod.resolveMedia !== "function") {
        throw new Error("guoapp 模块未实现 resolveMedia");
      }
      const decoded = decodeEpisode(arg.episodeId);
      const sourceId = decoded ? String(decoded.d || "") : String(arg.id || "");
      const chapter = decoded ? (decoded.c || {}) : { id: String(arg.episodeId || "") };
      const task = {
        dramaId: host.dramaId(sourceId),
        sourceId,
        chapter,
      };
      result = mapPlay(mod.resolveMedia(task));
      if (!result.streams.length) throw new Error("guoapp 模块未返回可用播放地址");
    } else {
      return { ok: false, code: "E_UNSUPPORTED",
               message: "guoapp 桥未实现 " + method };
    }
    return { ok: true, result };
  } catch (e) {
    return { ok: false, code: (e && e.code) || "E_INTERNAL",
             message: String((e && e.message) || e) };
  }
}
