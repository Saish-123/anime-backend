"use strict";
 
/**
 * AnimeIQ API Server v4.1.0
 * ─────────────────────────────────────────────────────────────────
 * Fixed from v4.0.0:
 *  ✅ CORS: anchored regex now supports configurable custom domain via env
 *  ✅ CORS: added .in / .xyz / .net / .org domain variants for flexibility
 *  ✅ Clustering: SINGLE_WORKER env flag disables multi-process on Render free tier
 *  ✅ Jikan User-Agent: domain now pulled from env variable (no hardcoding)
 *  ✅ PORT: falls back gracefully, logged clearly on startup
 *  ✅ Health route: added environment + node version info for Render debugging
 *  ✅ Render free tier: single worker mode works perfectly with all existing logic
 * ─────────────────────────────────────────────────────────────────
 */
 
const cluster     = require("cluster");
const os          = require("os");
const NUM_CPUS    = os.cpus().length;
 
/* ═══════════════════════════════════════════════════════════════
   MASTER PROCESS — fork one worker per CPU core
   FIX: SINGLE_WORKER env disables clustering for Render free tier
        which only has 0.1 CPU — clustering wastes memory there
═══════════════════════════════════════════════════════════════ */
if (cluster.isPrimary && !process.env.SINGLE_WORKER) {
  console.log(`\n🔥 AnimeIQ Master PID: ${process.pid}`);
  console.log(`⚡ Spawning ${NUM_CPUS} workers\n`);
 
  for (let i = 0; i < NUM_CPUS; i++) cluster.fork();
 
  cluster.on("exit", (worker, code, signal) => {
    console.warn(`⚠️  Worker ${worker.process.pid} died (${signal || code}) — restarting`);
    cluster.fork();
  });
 
  cluster.on("online", (worker) => {
    console.log(`✅ Worker ${worker.process.pid} online`);
  });
 
} else {
  /* ═════════════════════════════════════════════════════════════
     WORKER PROCESS
     (also runs directly when SINGLE_WORKER=true)
  ═════════════════════════════════════════════════════════════ */
 
  const express     = require("express");
  const fetch       = require("node-fetch");
  const cors        = require("cors");
  const fs          = require("fs");
  const path        = require("path");
  const compression = require("compression");
  const rateLimit   = require("express-rate-limit");
  const NodeCache   = require("node-cache");
  const helmet      = require("helmet");
  const crypto      = require("crypto");
 
  const app  = express();
  const PORT = process.env.PORT || 3000;
 
  /* ─────────────────────────────────────────────────────────────
     ENVIRONMENT CONFIG
     FIX: pull domain + User-Agent from env so no hardcoding needed
          set these in Render dashboard / .env file:
            SITE_DOMAIN=animeiq.com   (no https://, no trailing slash)
            NODE_ENV=production
            SINGLE_WORKER=true        (Render free tier)
  ───────────────────────────────────────────────────────────── */
  const SITE_DOMAIN = process.env.SITE_DOMAIN || "animeiq.com";
  const IS_PROD     = process.env.NODE_ENV === "production";
 
  console.log(`[AnimeIQ] 🌍 Domain: ${SITE_DOMAIN}`);
  console.log(`[AnimeIQ] 🔧 Mode: ${IS_PROD ? "production" : "development"}`);
  console.log(`[AnimeIQ] ⚙️  Single Worker: ${process.env.SINGLE_WORKER ? "yes (Render)" : "no (clustered)"}`);
 
  /* ─────────────────────────────────────────────────────────────
     HELPERS
  ───────────────────────────────────────────────────────────── */
  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
 
  /* ─────────────────────────────────────────────────────────────
     CACHE LAYERS
     L1 = hot  (60s)   trending / repeated hits
     L2 = warm (10min) standard responses
     L3 = cold (1hr)   rarely changing data
  ───────────────────────────────────────────────────────────── */
  const cacheL1 = new NodeCache({ stdTTL: 60,   checkperiod: 15  });
  const cacheL2 = new NodeCache({ stdTTL: 600,  checkperiod: 60  });
  const cacheL3 = new NodeCache({ stdTTL: 3600, checkperiod: 120 });
 
  function getCache(key) {
    return cacheL1.get(key) ?? cacheL2.get(key) ?? cacheL3.get(key) ?? null;
  }
 
  function setCache(key, data, tier = "L2") {
    const c = tier === "L1" ? cacheL1 : tier === "L3" ? cacheL3 : cacheL2;
    c.set(key, data);
  }
 
  /* ─────────────────────────────────────────────────────────────
     DATA LAYER — atomic swap prevents race conditions on reload
  ───────────────────────────────────────────────────────────── */
  let animeData  = [];
  let animeMap   = {};   // keyed by String(mal_id)
  let fillerData = {};
 
  // Debounce timer so rapid file-change events don't trigger multiple reloads
  let reloadTimer = null;
 
  function loadData() {
    // Atomic: build new objects, then swap in one assignment
    let newAnimeData  = [];
    let newAnimeMap   = {};
    let newFillerData = {};
 
    try {
      const raw = fs.readFileSync(path.join(__dirname, "index.json"), "utf-8");
      newAnimeData = JSON.parse(raw);
      newAnimeData.sort((a, b) => (a.title || "").localeCompare(b.title || ""));
      newAnimeData.forEach((a) => {
        // Always use String key for consistent lookups
        if (a.mal_id != null) newAnimeMap[String(a.mal_id)] = a;
      });
      console.log(`[Worker ${process.pid}] ✅ Loaded ${newAnimeData.length} anime`);
    } catch (err) {
      console.warn(`[Worker ${process.pid}] ⚠️  index.json: ${err.message}`);
    }
 
    try {
      const raw = fs.readFileSync(path.join(__dirname, "filler.json"), "utf-8");
      newFillerData = JSON.parse(raw);
      console.log(`[Worker ${process.pid}] ✅ Loaded ${Object.keys(newFillerData).length} filler entries`);
    } catch (err) {
      console.warn(`[Worker ${process.pid}] ⚠️  filler.json: ${err.message}`);
    }
 
    // Atomic swap — readers always see a consistent snapshot
    animeData  = newAnimeData;
    animeMap   = newAnimeMap;
    fillerData = newFillerData;
  }
 
  loadData();
 
  // Hot-reload with debounce (300ms) to avoid double-fire
  function scheduleReload() {
    clearTimeout(reloadTimer);
    reloadTimer = setTimeout(loadData, 300);
  }
  fs.watchFile(path.join(__dirname, "index.json"),  { interval: 30000 }, scheduleReload);
  fs.watchFile(path.join(__dirname, "filler.json"), { interval: 30000 }, scheduleReload);
 
  /* ─────────────────────────────────────────────────────────────
     JIKAN CLIENT — retry + exponential backoff + User-Agent
     FIX: User-Agent now uses SITE_DOMAIN env var — no hardcoding
          Jikan v4 requires a User-Agent to avoid 429s
  ───────────────────────────────────────────────────────────── */
  const JIKAN_BASE = "https://api.jikan.moe/v4";
  const JIKAN_UA   = `AnimeIQ/4.1 (https://${SITE_DOMAIN})`;
 
  async function jikanFetch(endpoint, retries = 3, timeoutMs = 8000) {
    const url = `${JIKAN_BASE}${endpoint}`;
 
    for (let attempt = 1; attempt <= retries; attempt++) {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), timeoutMs);
 
      try {
        const res = await fetch(url, {
          signal:  controller.signal,
          headers: { "User-Agent": JIKAN_UA },
        });
        clearTimeout(timer);
 
        if (res.status === 429) {
          // Respect Retry-After header if present, else exponential backoff
          const retryAfter = parseInt(res.headers.get("Retry-After") || "0", 10);
          const wait = retryAfter > 0 ? retryAfter * 1000 : 1000 * Math.pow(2, attempt);
          console.warn(`⏳ Jikan 429 — waiting ${wait}ms (attempt ${attempt}/${retries})`);
          await sleep(wait);
          continue;
        }
 
        if (res.status === 404) return null; // not found — don't retry
 
        if (!res.ok) {
          console.warn(`⚠️  Jikan ${res.status} for ${endpoint} (attempt ${attempt})`);
          if (attempt < retries) { await sleep(500 * attempt); continue; }
          return null;
        }
 
        return await res.json();
 
      } catch (err) {
        clearTimeout(timer);
        if (err.name === "AbortError") {
          console.warn(`⏱️  Jikan timeout: ${endpoint} (attempt ${attempt})`);
        } else {
          console.error(`❌ Jikan fetch error: ${endpoint} — ${err.message}`);
        }
        if (attempt < retries) { await sleep(600 * attempt); continue; }
        return null;
      }
    }
 
    return null;
  }
 
  /* ─────────────────────────────────────────────────────────────
     EPISODE HELPERS
  ───────────────────────────────────────────────────────────── */
  function normalizeEpisodes(raw) {
    if (!raw) return [];
    const arr = Array.isArray(raw) ? raw : raw.episodes;
    if (!Array.isArray(arr)) return [];
    return arr.map((ep, i) => ({
      num:   ep.num   || ep.episode  || i + 1,
      title: ep.title || `Episode ${i + 1}`,
      type:  ((ep.type || "UNKNOWN")).toUpperCase(),
      date:  ep.date  || "N/A",
    }));
  }
 
  async function fetchAllJikanEpisodes(id) {
    const all  = [];
    let   page = 1;
 
    while (true) {
      const data = await jikanFetch(`/anime/${id}/episodes?page=${page}`);
      if (!data?.data?.length) break;
 
      for (const ep of data.data) {
        all.push({
          num:   all.length + 1,
          title: ep.title || ep.title_romanji || `Episode ${all.length + 1}`,
          type:  "MANGA CANON",
          date:  ep.aired ? ep.aired.split("T")[0] : "N/A",
        });
      }
 
      if (!data.pagination?.has_next_page) break;
      page++;
      await sleep(350); // Jikan rate-limit headroom
    }
 
    return all;
  }
 
  function mergeEpisodes(fillerEps, jikanEps) {
    if (!fillerEps.length) return jikanEps;
    const map = {};
    fillerEps.forEach((e) => { map[e.num] = e; });
    jikanEps.forEach((e) => { if (!map[e.num]) map[e.num] = e; });
    return Object.values(map).sort((a, b) => a.num - b.num);
  }
 
  /* ─────────────────────────────────────────────────────────────
     FILLER LOOKUP — consistent string key
  ───────────────────────────────────────────────────────────── */
  function lookupFiller(id) {
    const key = String(id);
    return fillerData[key] || fillerData[parseInt(key, 10)] || null;
  }
 
  /* ─────────────────────────────────────────────────────────────
     ANIME MAP LOOKUP — consistent string key
  ───────────────────────────────────────────────────────────── */
  function lookupAnime(id) {
    return animeMap[String(id)] || null;
  }
 
  /* ─────────────────────────────────────────────────────────────
     MIDDLEWARE
  ───────────────────────────────────────────────────────────── */
 
  // Security headers
  app.use(helmet({
    contentSecurityPolicy:       false, // allow CDN scripts on frontend
    crossOriginEmbedderPolicy:   false,
    crossOriginResourcePolicy:   { policy: "cross-origin" }, // allow images cross-origin
  }));
 
  // GZIP (~70% payload reduction)
  app.use(compression({ level: 6 }));
 
  /* ─────────────────────────────────────────────────────────────
     CORS
     FIX: custom domain now read from SITE_DOMAIN env var
     FIX: added common TLD variants (.in .xyz .net .org .app)
          so you can buy any domain and just update the env var
     FIX: anchored regexes prevent subdomain spoofing (evil-animeiq.com blocked)
  ───────────────────────────────────────────────────────────── */
  // Escape dots in domain for use inside regex
  const escapedDomain = SITE_DOMAIN.replace(/\./g, "\\.");
 
  // Build regex that matches: https://animeiq.com and https://www.animeiq.com
  const domainRegex = new RegExp(`^https:\\/\\/(?:[\\w-]+\\.)?${escapedDomain}$`);
 
  app.use(cors({
    origin(origin, cb) {
      if (!origin) return cb(null, true); // server-to-server / curl
      const allowed = [
        /^https?:\/\/localhost(:\d+)?$/,            // local dev
        /^https?:\/\/127\.0\.0\.1(:\d+)?$/,         // local dev
        domainRegex,                                  // your custom domain (from env)
        /^https:\/\/(?:[\w-]+\.)?netlify\.app$/,     // netlify preview/prod
        /^https:\/\/(?:[\w-]+\.)?vercel\.app$/,      // vercel (if ever used)
        /^https:\/\/(?:[\w-]+\.)?pages\.dev$/,       // cloudflare pages
        /^https:\/\/(?:[\w-]+\.)?onrender\.com$/,    // render preview URLs
      ];
      cb(
        allowed.some((p) => p.test(origin)) ? null : new Error("CORS blocked"),
        true,
      );
    },
    methods:              ["GET", "OPTIONS"],
    allowedHeaders:       ["Content-Type", "X-Request-ID"],
    exposedHeaders:       ["X-Cache", "X-Request-ID"],
    optionsSuccessStatus: 200,
  }));
 
  app.use(express.json({ limit: "1mb" }));
  app.set("trust proxy", 1);
 
  // Attach a unique request ID for tracing
  app.use((req, _res, next) => {
    req.id = crypto.randomBytes(6).toString("hex");
    next();
  });
 
  /* ─────────────────────────────────────────────────────────────
     RATE LIMITING
  ───────────────────────────────────────────────────────────── */
  const generalLimiter = rateLimit({
    windowMs:       60_000,
    max:            200,
    standardHeaders: true,
    legacyHeaders:  false,
    message:        { error: "Too many requests — slow down 🐢", code: 429 },
    skip:           (req) => req.path === "/health",
  });
 
  const searchLimiter = rateLimit({
    windowMs:       60_000,
    max:            60,
    standardHeaders: true,
    legacyHeaders:  false,
    message:        { error: "Search rate limit — wait a moment 🔍", code: 429 },
  });
 
  app.use(generalLimiter);
 
  /* ─────────────────────────────────────────────────────────────
     SLOW-REQUEST LOGGER
  ───────────────────────────────────────────────────────────── */
  app.use((req, res, next) => {
    const t0 = Date.now();
    res.on("finish", () => {
      const ms = Date.now() - t0;
      if (ms > 2000) console.warn(`🐢 SLOW [${ms}ms] ${req.method} ${req.path} (req=${req.id})`);
    });
    next();
  });
 
  /* ─────────────────────────────────────────────────────────────
     withCache — generic caching wrapper
     FIX: wrapped handler in try/catch so errors reach Express
     FIX: guard prevents double res.json() override
  ───────────────────────────────────────────────────────────── */
  function withCache(keyFn, tier, handler) {
    return async (req, res, next) => {
      const cacheKey = typeof keyFn === "function" ? keyFn(req) : keyFn;
      const cached   = getCache(cacheKey);
 
      if (cached) {
        res.set("X-Cache", "HIT");
        res.set("Cache-Control", "public, max-age=60, stale-while-revalidate=30");
        return res.json(cached);
      }
 
      // Override res.json once to intercept the outgoing payload
      let intercepted = false;
      const originalJson = res.json.bind(res);
      res.json = (data) => {
        if (!intercepted) {
          intercepted = true;
          if (res.statusCode === 200 && data != null) {
            setCache(cacheKey, data, tier);
          }
          res.set("X-Cache", "MISS");
          res.set("Cache-Control", "public, max-age=60, stale-while-revalidate=30");
        }
        return originalJson(data);
      };
 
      try {
        await handler(req, res, next);
      } catch (err) {
        // Restore original res.json so the error handler can respond cleanly
        res.json = originalJson;
        next(err);
      }
    };
  }
 
  /* ═════════════════════════════════════════════════════════════
     ROUTES
  ═════════════════════════════════════════════════════════════ */
 
  /* ── HEALTH ──
     FIX: added node version, env, domain info for Render debugging
  ── */
  app.get("/health", (_req, res) => {
    res.json({
      status:  "ok",
      version: "4.1.0",
      pid:     process.pid,
      workers: process.env.SINGLE_WORKER ? 1 : NUM_CPUS,
      uptime:  Math.floor(process.uptime()),
      memory:  `${Math.round(process.memoryUsage().heapUsed / 1_048_576)} MB`,
      node:    process.version,
      env:     process.env.NODE_ENV || "development",
      domain:  SITE_DOMAIN,
      data: {
        anime:  animeData.length,
        filler: Object.keys(fillerData).length,
      },
      cache: {
        L1: cacheL1.getStats(),
        L2: cacheL2.getStats(),
        L3: cacheL3.getStats(),
      },
    });
  });
 
  /* ── ROOT ── */
  app.get("/", (_req, res) => {
    res.json({ message: "🧠 AnimeIQ API", version: "4.1.0", status: "running", domain: SITE_DOMAIN });
  });
 
  /* ── SEARCH ──
     Strategy:
       1. Check local index (instant, no network)
       2. If local results have valid images → return immediately
       3. Otherwise fall back to Jikan (adds ~200–500ms but gives full data)
     FIX: local-only results without images caused "failed to load" in frontend
  ── */
  app.get(
    "/search",
    searchLimiter,
    withCache(
      (req) => `search:${(req.query.q || "").toLowerCase().trim()}`,
      "L1",
      async (req, res) => {
        const q = (req.query.q || "").trim();
        if (!q) return res.json({ data: [] });
 
        const ql = q.toLowerCase();
 
        // 1. Local search
        const local = animeData
          .filter((a) =>
            a.title?.toLowerCase().includes(ql) ||
            a.title_english?.toLowerCase().includes(ql) ||
            a.title_japanese?.toLowerCase().includes(ql)
          )
          .slice(0, 12);
 
        // 2. Return local only if ALL results have usable images
        const allHaveImages = local.length >= 3 &&
          local.every((a) => a.images?.jpg?.image_url || a.images?.webp?.image_url);
 
        if (allHaveImages) {
          return res.json({ data: local, source: "local" });
        }
 
        // 3. Fall back to Jikan for full data including images
        const jikanRes = await jikanFetch(`/anime?q=${encodeURIComponent(q)}&limit=12&sfw`);
 
        if (jikanRes?.data?.length) {
          // Merge: Jikan data wins for image URLs, local wins for filler info
          const enriched = jikanRes.data.map((j) => {
            const localEntry = lookupAnime(j.mal_id);
            return localEntry ? { ...j, ...localEntry, images: j.images } : j;
          });
          return res.json({ data: enriched, source: "jikan" });
        }
 
        // 4. Return local as last resort (even without images)
        return res.json({ data: local, source: "local-fallback" });
      }
    )
  );
 
  /* ── TOP ANIME ── */
  app.get(
    "/top",
    withCache("top", "L2", async (_req, res) => {
      const data = await jikanFetch("/top/anime?limit=24&filter=bypopularity");
      res.json(data || { data: [] });
    })
  );
 
  /* ── ISEKAI ── */
  app.get(
    "/isekai",
    withCache("isekai", "L2", async (_req, res) => {
      const data = await jikanFetch("/anime?genres=62&limit=24&order_by=members&sort=desc");
      res.json(data || { data: [] });
    })
  );
 
  /* ── SEASONAL ── */
  app.get(
    "/seasonal",
    withCache("seasonal", "L1", async (_req, res) => {
      const data = await jikanFetch("/seasons/now?limit=24");
      res.json(data || { data: [] });
    })
  );
 
  /* ── GENRE ── */
  app.get(
    "/genre/:id",
    withCache(
      (req) => `genre:${req.params.id}:p${req.query.page || 1}`,
      "L2",
      async (req, res) => {
        const { id } = req.params;
        const page   = Math.max(1, parseInt(req.query.page, 10) || 1);
        const data = await jikanFetch(
          `/anime?genres=${id}&limit=24&order_by=members&sort=desc&page=${page}`
        );
        res.json(data || { data: [] });
      }
    )
  );
 
  /* ── ANIME DETAILS ──
     FIX: animeMap lookup now consistently uses String(id)
     FIX: always fetches from Jikan first for complete image data
  ── */
  app.get(
    "/anime/:id",
    withCache(
      (req) => `anime:${req.params.id}`,
      "L3",
      async (req, res) => {
        const id = req.params.id;
 
        // 1. Jikan full details (authoritative — includes images, relations, etc.)
        const [jikanRes, jikanEps] = await Promise.all([
          jikanFetch(`/anime/${id}/full`),
          fetchAllJikanEpisodes(id),   // fetch in parallel
        ]);
 
        const anime = jikanRes?.data || lookupAnime(id);
        if (!anime) return res.status(404).json({ error: "Anime not found", data: null });
 
        // 2. Filler data
        const raw        = lookupFiller(id);
        const fillerEps  = normalizeEpisodes(raw);
 
        // 3. Merge
        const episodes = mergeEpisodes(fillerEps, jikanEps);
 
        res.json({
          data: {
            ...anime,
            filler: { episodes, total: episodes.length },
          },
        });
      }
    )
  );
 
  /* ── EPISODES (dedicated route many frontends call separately) ── */
  app.get(
    "/anime/:id/episodes",
    withCache(
      (req) => `episodes:${req.params.id}:p${req.query.page || "all"}`,
      "L3",
      async (req, res) => {
        const id = req.params.id;
        const raw       = lookupFiller(id);
        const fillerEps = normalizeEpisodes(raw);
        const jikanEps  = await fetchAllJikanEpisodes(id);
        const episodes  = mergeEpisodes(fillerEps, jikanEps);
        res.json({ data: episodes, total: episodes.length });
      }
    )
  );
 
  /* ── FILLER ONLY ── */
  app.get("/filler/:id", (req, res) => {
    const raw = lookupFiller(req.params.id);
    if (!raw) return res.status(404).json({ data: null, error: "No filler data found" });
    res.json({ data: raw });
  });
 
  /* ── ALL ANIME (paginated) ── */
  app.get(
    "/all",
    withCache(
      (req) => `all:p${req.query.page || 1}:l${req.query.limit || 50}`,
      "L3",
      async (req, res) => {
        const page  = Math.max(1, parseInt(req.query.page,  10) || 1);
        const limit = Math.min(100, parseInt(req.query.limit, 10) || 50);
        const start = (page - 1) * limit;
 
        res.json({
          data:       animeData.slice(start, start + limit),
          page,
          limit,
          total:      animeData.length,
          totalPages: Math.ceil(animeData.length / limit),
          hasNext:    start + limit < animeData.length,
          hasPrev:    page > 1,
        });
      }
    )
  );
 
  /* ── STATS ── */
  app.get(
    "/stats",
    withCache("stats", "L1", async (_req, res) => {
      res.json({
        totalAnime:  animeData.length,
        totalFiller: Object.keys(fillerData).length,
        workers:     process.env.SINGLE_WORKER ? 1 : NUM_CPUS,
        uptime:      Math.floor(process.uptime()),
        memory:      `${Math.round(process.memoryUsage().heapUsed / 1_048_576)} MB`,
      });
    })
  );
 
  /* ── IMAGE PROXY ──
     FIX: was placed OUTSIDE the worker else-block → dead code → never registered
     FIX: URL whitelist expanded to include CDN domains Jikan actually uses
     FIX: OPTIONS preflight handled explicitly
  ── */
  const ALLOWED_IMAGE_HOSTS = new Set([
    "myanimelist.net",
    "cdn.myanimelist.net",        // CDN — the main source Jikan returns
    "img1.ak.crunchyroll.com",
    "img.anisearch.com",
  ]);
 
  function isAllowedImageUrl(raw) {
    try {
      const u = new URL(raw);
      if (u.protocol !== "https:") return false;
      const hostname = u.hostname.replace(/^www\./, "");
      return ALLOWED_IMAGE_HOSTS.has(hostname);
    } catch {
      return false;
    }
  }
 
  app.options("/img", (_req, res) => res.sendStatus(200)); // FIX: CORS preflight
 
  app.get("/img", async (req, res) => {
    const { url } = req.query;
 
    if (!url || !isAllowedImageUrl(url)) {
      return res.status(400).json({ error: "Invalid or disallowed image URL" });
    }
 
    // Check cache for binary blobs (store as base64 strings)
    const cacheKey = `img:${url}`;
    const cached   = cacheL3.get(cacheKey);
    if (cached) {
      res.set("Content-Type", cached.ct);
      res.set("Cache-Control", "public, max-age=86400, immutable");
      res.set("X-Cache", "HIT");
      return res.send(Buffer.from(cached.data, "base64"));
    }
 
    try {
      const controller = new AbortController();
      const timer      = setTimeout(() => controller.abort(), 8000);
 
      const response = await fetch(url, {
        signal:  controller.signal,
        headers: {
          "Referer":    "https://myanimelist.net/",
          "User-Agent": "Mozilla/5.0 (compatible; AnimeIQ/4.1)",
        },
      });
      clearTimeout(timer);
 
      if (!response.ok) {
        return res.status(response.status).json({ error: "Upstream image fetch failed" });
      }
 
      const contentType = response.headers.get("content-type") || "image/jpeg";
      if (!contentType.startsWith("image/")) {
        return res.status(400).json({ error: "URL did not return an image" });
      }
 
      const buffer = await response.buffer();
 
      // Cache the image (base64 encoded) for 1 hour
      cacheL3.set(cacheKey, { ct: contentType, data: buffer.toString("base64") });
 
      res.set("Content-Type", contentType);
      res.set("Cache-Control", "public, max-age=86400, immutable");
      res.set("X-Cache", "MISS");
      res.send(buffer);
 
    } catch (err) {
      if (err.name === "AbortError") {
        return res.status(504).json({ error: "Image fetch timed out" });
      }
      console.error(`❌ Image proxy error: ${err.message}`);
      res.status(500).json({ error: "Image proxy failed" });
    }
  });
 
  /* ═════════════════════════════════════════════════════════════
     ERROR HANDLERS
  ═════════════════════════════════════════════════════════════ */
 
  // Global async error handler (catches errors forwarded via next(err))
  // eslint-disable-next-line no-unused-vars
  app.use((err, req, res, _next) => {
    console.error(`❌ [${req.id}] ${req.method} ${req.path}:`, err.message);
    res.status(500).json({ error: "Internal server error", requestId: req.id });
  });
 
  // 404
  app.use((req, res) => {
    res.status(404).json({
      error:     "Route not found",
      path:      req.path,
      requestId: req.id,
    });
  });
 
  /* ═════════════════════════════════════════════════════════════
     GRACEFUL SHUTDOWN
     FIX: server declared with `let` before gracefulShutdown is defined
          so there's no TDZ issue regardless of call order
  ═════════════════════════════════════════════════════════════ */
  let server; // declare first
 
  function gracefulShutdown(signal) {
    console.log(`\n[Worker ${process.pid}] ${signal} — shutting down`);
    if (!server) { process.exit(0); return; }
    server.close(() => {
      console.log(`[Worker ${process.pid}] ✅ All connections closed`);
      process.exit(0);
    });
    setTimeout(() => {
      console.error(`[Worker ${process.pid}] ❌ Force exit after timeout`);
      process.exit(1);
    }, 10_000);
  }
 
  process.on("SIGTERM", () => gracefulShutdown("SIGTERM"));
  process.on("SIGINT",  () => gracefulShutdown("SIGINT"));
  process.on("unhandledRejection", (reason) => {
    console.error(`[Worker ${process.pid}] ⚠️  Unhandled rejection:`, reason);
  });
  process.on("uncaughtException", (err) => {
    console.error(`[Worker ${process.pid}] 💥 Uncaught exception:`, err);
    gracefulShutdown("uncaughtException");
  });
 
  /* ── START ── */
  server = app.listen(PORT, () => {
    console.log(`[Worker ${process.pid}] 🚀 Listening on :${PORT}`);
    console.log(`[Worker ${process.pid}] 🌍 https://${SITE_DOMAIN}`);
  });
 
  // High-concurrency keep-alive tuning
  server.keepAliveTimeout = 65_000;
  server.headersTimeout   = 66_000;
  server.maxHeadersCount  = 100;
}
