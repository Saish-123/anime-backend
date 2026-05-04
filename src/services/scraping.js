/**
 * ╔══════════════════════════════════════════════════════════════╗
 * ║         AnimeIQ Scraper v3 — GOD MODE                       ║
 * ║                                                              ║
 * ║  Coverage  : Top by popularity + score + airing + seasonal  ║
 * ║              + every franchise season / OVA / movie / ONA   ║
 * ║  Filler    : animefillerlist.com (slug discovery + scrape)   ║
 * ║              + Jikan /episodes fallback                       ║
 * ║  Rate limit: Token-bucket, 2.5 req/s, 55 req/min             ║
 * ║  Concurrency: Parallel franchise roots (pool of 3)           ║
 * ║  Resume    : Full crash recovery — never re-fetches done IDs ║
 * ║  Output    : index.json + filler.json + progress.json        ║
 * ╚══════════════════════════════════════════════════════════════╝
 */
 
"use strict";
 
const fetch   = require("node-fetch");
const fs      = require("fs");
const cheerio = require("cheerio");
const path    = require("path");
 
/* ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
   CONFIG
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━ */
const CFG = {
  // Jikan API
  JIKAN_BASE:          "https://api.jikan.moe/v4",
  JIKAN_MAX_PER_SEC:   2.5,
  JIKAN_MAX_PER_MIN:   55,
 
  // animefillerlist.com
  AFL_BASE:            "https://www.animefillerlist.com",
  AFL_TIMEOUT_MS:      14_000,
 
  // Scraping targets (how many "root" entries to collect from each source)
  TARGET_TOP_POPULARITY: 500,  // top by members
  TARGET_TOP_SCORE:      300,  // top by score (overlaps but catches gems)
  TARGET_AIRING:         100,  // currently airing
  TARGET_SEASONAL:       100,  // current season complete entries
 
  // Franchise BFS
  FRANCHISE_MAX_DEPTH:   6,    // deep enough to catch all One Piece movies etc.
  FRANCHISE_CONCURRENCY: 3,    // parallel franchise-root workers
 
  // Retry
  MAX_ATTEMPTS:          8,
  BASE_DELAY_MS:         2_000,
 
  // Output
  INDEX_FILE:     "index.json",
  FILLER_FILE:    "filler.json",
  PROGRESS_FILE:  "progress.json",
  REL_CACHE_FILE: "relations_cache.json",
  AFL_CACHE_FILE: "afl_slugs.json",   // discovered valid AFL slugs
  LOG_FILE:       "scraper.log",
};
 
/* ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
   STATE
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━ */
const state = {
  allAnime:       new Map(),   // mal_id → formatted anime object
  fillerData:     {},          // mal_id → { mal_id, slug, episodes[] }
  processedIds:   new Set(),   // IDs whose details + filler have been fetched
  rootsDone:      new Set(),   // IDs whose *franchise* has been fully expanded
  relationsCache: {},          // mal_id → [related mal_ids]
  aflSlugs:       {},          // mal_id → verified AFL slug (or false = no page)
};
 
/* ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
   LOGGING
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━ */
const logStream = fs.createWriteStream(CFG.LOG_FILE, { flags: "a" });
 
function log(msg, level = "INFO") {
  const ts   = new Date().toISOString();
  const line = `[${ts}] [${level.padEnd(4)}] ${msg}`;
  console.log(msg);
  logStream.write(line + "\n");
}
 
const info  = (m) => log(m, "INFO");
const warn  = (m) => log(m, "WARN");
const error = (m) => log(m, "ERR ");
const debug = (m) => log(m, "DBG ");
 
/* ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
   SLEEP / UTILITY
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━ */
const sleep = (ms) => new Promise((r) => setTimeout(r, Math.max(0, ms)));
 
function jitter(ms) {
  return ms + Math.random() * Math.round(ms * 0.2);
}
 
function mb(bytes) {
  return (bytes / 1024 / 1024).toFixed(1);
}
 
/* ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
   TOKEN-BUCKET RATE LIMITER (Jikan)
   Tracks both per-second AND per-minute budgets.
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━ */
const JikanLimiter = (() => {
  const MIN_INTERVAL = 1_000 / CFG.JIKAN_MAX_PER_SEC;  // ~400ms
  let lastCall   = 0;
  let callsThisMin   = 0;
  let minuteStart    = Date.now();
 
  return {
    async wait() {
      // Reset per-minute window
      const now = Date.now();
      if (now - minuteStart >= 60_000) {
        callsThisMin = 0;
        minuteStart  = now;
      }
 
      // Per-minute cap
      if (callsThisMin >= CFG.JIKAN_MAX_PER_MIN) {
        const wait = minuteStart + 60_000 - Date.now() + 500;
        if (wait > 0) {
          info(`⏸  Minute cap (${callsThisMin} calls). Cooling ${Math.ceil(wait / 1000)}s…`);
          await sleep(wait);
          callsThisMin = 0;
          minuteStart  = Date.now();
        }
      }
 
      // Per-second gap
      const gap = Date.now() - lastCall;
      if (gap < MIN_INTERVAL) {
        await sleep(MIN_INTERVAL - gap + 20);
      }
 
      lastCall = Date.now();
      callsThisMin++;
    },
  };
})();
 
/* ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
   RATE-LIMIT-SAFE JSON FETCH (Jikan)
   Exponential backoff with jitter. Respects Retry-After header.
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━ */
async function jikanFetch(url, attempt = 0) {
  await JikanLimiter.wait();
 
  let res;
  try {
    res = await fetch(url, {
      headers: {
        "User-Agent": "AnimeIQ-Scraper/3.0 (contact: support@animeiq.com)",
        "Accept":     "application/json",
      },
      timeout: 15_000,
    });
  } catch (err) {
    if (attempt < CFG.MAX_ATTEMPTS) {
      const delay = jitter(Math.min(CFG.BASE_DELAY_MS * 2 ** attempt, 32_000));
      warn(`🔌 Network error (${err.message}). Retry ${attempt + 1} in ${Math.round(delay)}ms — ${url}`);
      await sleep(delay);
      return jikanFetch(url, attempt + 1);
    }
    error(`❌ Permanent network fail: ${url}`);
    return null;
  }
 
  // Rate limited — respect server hint
  if (res.status === 429) {
    const retryAfter = parseInt(res.headers.get("retry-after") || "0") * 1000;
    const delay = retryAfter > 0
      ? retryAfter + jitter(500)
      : jitter(Math.min(CFG.BASE_DELAY_MS * 2 ** (attempt + 1), 32_000));
 
    warn(`⏳ 429 — back off ${Math.round(delay / 1000)}s (attempt ${attempt + 1})`);
    await sleep(delay);
    return jikanFetch(url, attempt + 1);
  }
 
  if (res.status === 404) return null;
 
  if (!res.ok) {
    if (attempt < CFG.MAX_ATTEMPTS) {
      const delay = jitter(Math.min(CFG.BASE_DELAY_MS * 2 ** attempt, 16_000));
      warn(`⚠️  HTTP ${res.status}. Retry ${attempt + 1} in ${Math.round(delay)}ms`);
      await sleep(delay);
      return jikanFetch(url, attempt + 1);
    }
    error(`❌ HTTP ${res.status} permanent fail: ${url}`);
    return null;
  }
 
  try {
    return await res.json();
  } catch {
    error(`❌ JSON parse error: ${url}`);
    return null;
  }
}
 
/* ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
   HTML FETCH (animefillerlist.com) — separate limiter, no auth
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━ */
// AFL is much more lenient — we just add a polite 1.5s gap per request
let _lastAflCall = 0;
async function aflFetch(url, attempt = 0) {
  const gap = Date.now() - _lastAflCall;
  if (gap < 1500) await sleep(1500 - gap + jitter(200));
  _lastAflCall = Date.now();
 
  let res;
  try {
    res = await fetch(url, {
      headers: {
        "User-Agent":      "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/122 Safari/537.36",
        "Accept":          "text/html,application/xhtml+xml",
        "Accept-Language": "en-US,en;q=0.9",
        "Cache-Control":   "no-cache",
      },
      timeout: CFG.AFL_TIMEOUT_MS,
    });
  } catch (err) {
    if (attempt < 3) {
      await sleep(jitter(3000 * (attempt + 1)));
      return aflFetch(url, attempt + 1);
    }
    return null;
  }
 
  if (res.status === 404) return null;
  if (res.status === 429 || res.status === 503) {
    if (attempt < 3) {
      await sleep(jitter(8_000 * (attempt + 1)));
      return aflFetch(url, attempt + 1);
    }
    return null;
  }
  if (!res.ok) return null;
 
  return res.text();
}
 
/* ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
   FORMAT ANIME (complete, no fields dropped)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━ */
function formatAnime(a) {
  return {
    mal_id:           a.mal_id,
    url:              a.url              || `https://myanimelist.net/anime/${a.mal_id}`,
    title:            a.title            || "",
    title_english:    a.title_english    || null,
    title_japanese:   a.title_japanese   || null,
    title_synonyms:   a.title_synonyms   || [],
    image:            a.images?.jpg?.large_image_url || a.images?.jpg?.image_url || "",
    image_small:      a.images?.jpg?.small_image_url  || "",
    image_webp:       a.images?.webp?.large_image_url || a.images?.webp?.image_url || "",
    score:            a.score            ?? null,
    scored_by:        a.scored_by        ?? 0,
    rank:             a.rank             ?? null,
    popularity:       a.popularity       ?? null,
    episodes:         a.episodes         ?? 0,
    status:           a.status           || "",
    type:             a.type             || "",
    source:           a.source           || "",
    aired:            a.aired?.string    || "",
    aired_from:       a.aired?.from      || null,
    aired_to:         a.aired?.to        || null,
    duration:         a.duration         || "",
    rating:           a.rating           || "",
    season:           a.season           || null,
    year:             a.year             || null,
    genres:           a.genres?.map((g) => g.name)       || [],
    themes:           a.themes?.map((t) => t.name)       || [],
    demographics:     a.demographics?.map((d) => d.name) || [],
    studios:          a.studios?.map((s) => s.name)      || [],
    producers:        a.producers?.map((p) => p.name)    || [],
    licensors:        a.licensors?.map((l) => l.name)    || [],
    synopsis:         a.synopsis         || "",
    background:       a.background       || "",
    trailer_url:      a.trailer?.url     || null,
    trailer_thumb:    a.trailer?.images?.medium_image_url || null,
    favorites:        a.favorites        ?? 0,
    members:          a.members          ?? 0,
    approved:         a.approved         ?? true,
    explicit_genres:  a.explicit_genres?.map((g) => g.name) || [],
  };
}
 
/* ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
   SLUG SYSTEM (animefillerlist.com)
 
   Priority:
   1. Hardcoded map (100% reliable)
   2. AFL show-list cache (discovered from site)
   3. Generated slug variants (try multiple patterns)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━ */
 
// Hand-curated for the most popular series — these never fail
const SLUG_MAP = {
  21:    "one-piece",
  20:    "naruto",
  1735:  "naruto-shippuden",
  16498: "attack-on-titan",
  40748: "jujutsu-kaisen",
  5114:  "fullmetal-alchemist-brotherhood",
  1:     "cowboy-bebop",
  269:   "bleach",
  11061: "hunter-x-hunter-2011",
  74:    "dragon-ball",
  813:   "dragon-ball-z",
  6033:  "dragon-ball-z-kai",
  39165: "dragon-ball-super",
  47778: "boruto-naruto-next-generations",
  9969:  "fairy-tail",
  4181:  "fairy-tail",
  31478: "fairy-tail-2014",
  14227: "sword-art-online",
  2904:  "code-geass-lelouch-of-the-rebellion-r2",
  1575:  "code-geass-lelouch-of-the-rebellion",
  457:   "mushishi",
  44511: "blue-lock",
  1482:  "yu-yu-hakusho",
  753:   "school-rumble",
  7:     "dragon-ball-z",
  226:   "elfen-lied",
  10165: "toriko",
  2993:  "hajime-no-ippo",
  263:   "hajime-no-ippo",
  1517:  "detective-conan",
  164:   "detective-conan",
  587:   "ergo-proxy",
  1535:  "death-note",
  16:    "detective-conan",
  569:   "inuyasha",
  22:    "inuyasha",
  99:    "inuyasha-the-final-act",
  1376:  "inuyasha-the-final-act",
  235:   "inuyasha",
  8092:  "katekyo-hitman-reborn",
  587:   "ergo-proxy",
  786:   "pokemon",
  527:   "pokemon-advanced-generation",
  2497:  "pokemon-diamond-and-pearl",
  7803:  "pokemon-black-and-white",
};
 
// Build candidate slugs from a title — multiple variants to maximise hit rate
function buildSlugCandidates(title) {
  const base = title
    .toLowerCase()
    .replace(/[:\u2019\u2018''`]/g, "")
    .replace(/\bthe\b/gi, "")
    .replace(/&/g, "and")
    .replace(/[!?]/g, "")
    .trim();
 
  // Variant A: replace all non-alphanum with hyphens
  const varA = base.replace(/[^\w]+/g, "-").replace(/^-+|-+$/g, "").replace(/-+/g, "-");
 
  // Variant B: no parenthetical content (e.g. " (TV)")
  const varB = base.replace(/\(.*?\)/g, "").replace(/[^\w]+/g, "-").replace(/^-+|-+$/g, "").replace(/-+/g, "-");
 
  // Variant C: first 4 words only (AFL slugs are often short)
  const varC = varB.split("-").slice(0, 4).join("-");
 
  // Variant D: remove season/part numbers
  const varD = varA.replace(/-(season|part|ii|iii|iv|v|vi|vii|2|3|4|5|6)$/i, "");
 
  return [...new Set([varA, varB, varC, varD].filter(Boolean))];
}
 
// Global AFL slug index — loaded once from the AFL show list
let _aflIndexLoaded = false;
let _aflSlugToTitle = {}; // slug → display title from AFL
 
async function loadAFLIndex() {
  if (_aflIndexLoaded) return;
  _aflIndexLoaded = true;
 
  info("📖 Loading AFL show index…");
  const html = await aflFetch(`${CFG.AFL_BASE}/shows`);
  if (!html) { warn("⚠️  Could not load AFL show index"); return; }
 
  const $ = cheerio.load(html);
 
  // AFL /shows lists all series in a structured format
  $("li.showItem a, .showTable a, .shows-list a, a[href*='/shows/']").each((_, el) => {
    const href = $(el).attr("href") || "";
    const m    = href.match(/\/shows\/([^/?\s]+)/);
    if (m) {
      const slug  = m[1].toLowerCase();
      const title = $(el).text().trim();
      _aflSlugToTitle[slug] = title;
    }
  });
 
  info(`  ✅ AFL index: ${Object.keys(_aflSlugToTitle).length} shows discovered`);
}
 
// Given a list of slug candidates, test them against the AFL index
function bestAFLSlug(candidates) {
  const known = Object.keys(_aflSlugToTitle);
  for (const c of candidates) {
    if (known.includes(c)) return c;
  }
  // Fuzzy: find the closest prefix match
  for (const c of candidates) {
    const match = known.find((k) => k.startsWith(c.split("-").slice(0, 3).join("-")));
    if (match) return match;
  }
  return null;
}
 
/* ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
   SCRAPE FILLER FROM AFL
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━ */
 
// Type label normalizer — handles all known AFL label variants
function normalizeEpType(raw) {
  const r = raw.toUpperCase().trim();
  if (r.includes("FILLER"))                           return "FILLER";
  if (r.includes("MIXED") || r.includes("PARTIAL"))  return "MIXED CANON/FILLER";
  if (r.includes("MANGA"))                            return "MANGA CANON";
  if (r.includes("ANIME"))                            return "ANIME CANON";
  if (r.includes("NOVEL") || r.includes("LIGHT"))    return "LIGHT NOVEL CANON";
  if (r.includes("MOVIE"))                            return "MOVIE";
  if (r.includes("RECAP"))                            return "RECAP";
  return r || "MANGA CANON";
}
 
async function scrapeAFLBySlug(slug) {
  const url  = `${CFG.AFL_BASE}/shows/${slug}`;
  const html = await aflFetch(url);
  if (!html) return null;
 
  const $ = cheerio.load(html);
 
  // AFL uses an HTML table with 3-4 columns: Ep# | Title | Type | Air Date
  const episodes = [];
 
  // Try multiple selectors for robustness across AFL's varying page structures
  const rows = $("table tbody tr, #episodeList tbody tr, .EpisodeList tbody tr");
 
  rows.each((_, row) => {
    const tds = $(row).find("td");
    if (tds.length < 3) return;
 
    const numRaw  = $(tds[0]).text().trim();
    const title   = $(tds[1]).text().trim();
    const typeRaw = $(tds[2]).text().trim();
    const date    = tds.length >= 4 ? $(tds[3]).text().trim() : "N/A";
 
    // Handle ranges like "1-5" — expand them
    if (numRaw.includes("-")) {
      const [from, to] = numRaw.split("-").map((n) => parseInt(n.trim()));
      if (!isNaN(from) && !isNaN(to)) {
        for (let n = from; n <= to; n++) {
          episodes.push({ num: n, title: title || `Episode ${n}`, type: normalizeEpType(typeRaw), date });
        }
        return;
      }
    }
 
    const num = parseInt(numRaw);
    if (!num || isNaN(num)) return;
 
    episodes.push({ num, title: title || `Episode ${num}`, type: normalizeEpType(typeRaw), date });
  });
 
  if (!episodes.length) {
    // Some pages use a different structure — try list items
    $("li.episode, .ep-row, [class*='episode-row']").each((_, el) => {
      const num   = parseInt($(el).find("[class*='num'], .ep-num, td:first").text());
      const title = $(el).find("[class*='title'], .ep-title, td:nth-child(2)").text().trim();
      const type  = $(el).find("[class*='type'], .ep-type, td:nth-child(3)").text().trim();
      if (!isNaN(num) && num > 0) {
        episodes.push({ num, title: title || `Episode ${num}`, type: normalizeEpType(type), date: "N/A" });
      }
    });
  }
 
  return episodes.length ? episodes : null;
}
 
async function fetchFiller(anime) {
  // Skip types that never have filler data
  if (["Music", "CM", "PV"].includes(anime.type)) return null;
  if (anime.episodes === 1 && anime.type !== "Movie") return null;
 
  const malId = anime.mal_id;
 
  // 1. Check persistent cache (already verified good/bad)
  if (state.aflSlugs[malId] !== undefined) {
    if (state.aflSlugs[malId] === false) return null;  // known: no AFL page
    const cached = await scrapeAFLBySlug(state.aflSlugs[malId]);
    if (cached) {
      debug(`  ✅ AFL (cached slug): ${anime.title}`);
      return { mal_id: malId, slug: state.aflSlugs[malId], episodes: cached };
    }
  }
 
  // 2. Hardcoded slug map
  if (SLUG_MAP[malId]) {
    const eps = await scrapeAFLBySlug(SLUG_MAP[malId]);
    if (eps) {
      state.aflSlugs[malId] = SLUG_MAP[malId];
      debug(`  ✅ AFL (mapped slug): ${anime.title}`);
      return { mal_id: malId, slug: SLUG_MAP[malId], episodes: eps };
    }
  }
 
  // 3. Match against the AFL index
  const allTitles = [anime.title, anime.title_english, ...(anime.title_synonyms || [])].filter(Boolean);
  let foundSlug   = null;
 
  for (const t of allTitles) {
    const candidates = buildSlugCandidates(t);
    const best       = bestAFLSlug(candidates);
    if (best) { foundSlug = best; break; }
  }
 
  if (foundSlug) {
    const eps = await scrapeAFLBySlug(foundSlug);
    if (eps) {
      state.aflSlugs[malId] = foundSlug;
      debug(`  ✅ AFL (index match): ${anime.title} → ${foundSlug}`);
      return { mal_id: malId, slug: foundSlug, episodes: eps };
    }
  }
 
  // 4. Brute-force slug variants (limited to 3 attempts to stay polite)
  const allCandidates = [];
  for (const t of allTitles) {
    allCandidates.push(...buildSlugCandidates(t));
  }
  const unique = [...new Set(allCandidates)].slice(0, 3);
 
  for (const slug of unique) {
    const eps = await scrapeAFLBySlug(slug);
    if (eps) {
      state.aflSlugs[malId] = slug;
      debug(`  ✅ AFL (brute-force): ${anime.title} → ${slug}`);
      return { mal_id: malId, slug, episodes: eps };
    }
    // Small gap between probes — AFL would 429 us otherwise
    await sleep(jitter(1200));
  }
 
  // 5. No AFL page found — mark as false so we don't retry
  state.aflSlugs[malId] = false;
  return null;
}
 
/* ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
   FALLBACK: EPISODE LIST FROM JIKAN /episodes
   Now with proper multi-page collection and error recovery.
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━ */
async function fetchEpisodesFromJikan(anime) {
  // Movie → single synthetic entry
  if (anime.type === "Movie") {
    return {
      mal_id:    anime.mal_id,
      slug:      null,
      episodes: [{
        num:   1,
        title: anime.title,
        type:  "MOVIE",
        date:  anime.aired || "N/A",
      }],
    };
  }
 
  // OVA/ONA/Special with ≤3 episodes — synthesize
  if (["OVA", "ONA", "Special"].includes(anime.type) && anime.episodes > 0 && anime.episodes <= 3) {
    return {
      mal_id:    anime.mal_id,
      slug:      null,
      episodes:  Array.from({ length: anime.episodes }, (_, i) => ({
        num:   i + 1,
        title: `${anime.title} Episode ${i + 1}`,
        type:  anime.type === "OVA" ? "OVA" : "ANIME CANON",
        date:  "N/A",
      })),
    };
  }
 
  // Paginated episode list from Jikan
  const allEps   = [];
  let page       = 1;
  let hasNext    = true;
  let errorCount = 0;
 
  while (hasNext) {
    const data = await jikanFetch(`${CFG.JIKAN_BASE}/anime/${anime.mal_id}/episodes?page=${page}`);
 
    if (!data) {
      errorCount++;
      if (errorCount >= 3) break;  // give up after 3 consecutive failures
      await sleep(jitter(3000));
      continue;
    }
 
    errorCount = 0;
 
    if (data.data?.length) {
      allEps.push(...data.data);
    }
 
    hasNext = data.pagination?.has_next_page === true;
    page++;
 
    // Safety valve: stop if we've collected >3000 eps (One Piece limit)
    if (allEps.length > 3000) break;
  }
 
  if (!allEps.length) return null;
 
  debug(`  🔄 Jikan episodes fallback: ${anime.title} (${allEps.length} eps)`);
 
  return {
    mal_id:   anime.mal_id,
    slug:     null,
    episodes: allEps.map((ep, i) => ({
      num:    ep.mal_id || i + 1,
      title:  ep.title || ep.title_romanji || `Episode ${i + 1}`,
      type:   ep.filler ? "FILLER" : ep.recap ? "RECAP" : "MANGA CANON",
      date:   ep.aired ? ep.aired.split("T")[0] : "N/A",
    })),
  };
}
 
/* ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
   FETCH ANIME DETAILS (full endpoint for rich data)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━ */
async function fetchAnimeById(malId) {
  const data = await jikanFetch(`${CFG.JIKAN_BASE}/anime/${malId}/full`);
  if (!data?.data) {
    // fallback to regular endpoint
    const data2 = await jikanFetch(`${CFG.JIKAN_BASE}/anime/${malId}`);
    return data2?.data ? formatAnime(data2.data) : null;
  }
  return formatAnime(data.data);
}
 
/* ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
   RELATIONS + FRANCHISE BFS
 
   Strategy:
   - Follow ALL relation types except "Adaptation" (leads to manga/LN)
   - BFS with depth limit — captures full franchise trees
   - Persistent cache so restarts never re-fetch relation data
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━ */
 
// Types we want to follow (anime-to-anime relationships)
const FOLLOW_RELATIONS = new Set([
  "Sequel",
  "Prequel",
  "Alternative version",
  "Alternative setting",
  "Side story",
  "Parent story",
  "Full story",
  "Summary",
  "Spin-off",
  "Other",
  "Character",
]);
 
async function fetchRelationsForId(malId) {
  if (state.relationsCache[malId] !== undefined) {
    return state.relationsCache[malId];
  }
 
  const data = await jikanFetch(`${CFG.JIKAN_BASE}/anime/${malId}/relations`);
  if (!data?.data) {
    state.relationsCache[malId] = [];
    return [];
  }
 
  const related = [];
  for (const group of data.data) {
    if (!FOLLOW_RELATIONS.has(group.relation)) continue;
    for (const entry of group.entry) {
      if (entry.type === "anime") related.push(entry.mal_id);
    }
  }
 
  state.relationsCache[malId] = related;
  return related;
}
 
async function collectFranchise(rootId) {
  const queue   = [{ id: rootId, depth: 0 }];
  const visited = new Set();
  const members = [];
 
  while (queue.length) {
    const { id, depth } = queue.shift();
    if (visited.has(id)) continue;
    visited.add(id);
    members.push(id);
 
    if (depth >= CFG.FRANCHISE_MAX_DEPTH) continue;
 
    const related = await fetchRelationsForId(id);
    for (const rid of related) {
      if (!visited.has(rid)) queue.push({ id: rid, depth: depth + 1 });
    }
  }
 
  // Persist cache immediately (crash safety)
  flushRelationsCache();
  return members;
}
 
/* ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
   PROCESS A SINGLE ANIME ENTRY
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━ */
async function processAnime(anime) {
  if (state.processedIds.has(anime.mal_id)) return;
  state.processedIds.add(anime.mal_id);
  state.allAnime.set(anime.mal_id, anime);
 
  const label = `[${anime.type || "?"}] ${anime.title} (${anime.episodes || "?"} eps, ★${anime.score || "N/A"})`;
  debug(`  🎬 ${label}`);
 
  // Try AFL filler scrape first — most accurate
  let fillerResult = await fetchFiller(anime);
 
  // Fall back to Jikan episodes endpoint
  if (!fillerResult) {
    fillerResult = await fetchEpisodesFromJikan(anime);
  }
 
  if (fillerResult) {
    state.fillerData[anime.mal_id] = fillerResult;
  }
 
  // Persist AFL slug cache immediately
  flushAFLCache();
  saveProgress();
}
 
/* ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
   PROCESS A FRANCHISE ROOT (expand + process all members)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━ */
async function processFranchise(rootAnime) {
  if (state.rootsDone.has(rootAnime.mal_id)) {
    debug(`⏭  Already expanded franchise: ${rootAnime.title}`);
    return;
  }
 
  info(`\n🔗 Franchise: ${rootAnime.title}`);
 
  // Expand BFS from root
  const members = await collectFranchise(rootAnime.mal_id);
  info(`  ↳ ${members.length} entries in franchise`);
 
  for (const malId of members) {
    if (state.processedIds.has(malId)) {
      debug(`  ✓ Already done: ${malId}`);
      continue;
    }
 
    // Fetch full details if not already cached
    let anime = malId === rootAnime.mal_id
      ? rootAnime
      : state.allAnime.get(malId);
 
    if (!anime) {
      anime = await fetchAnimeById(malId);
      if (!anime) {
        warn(`  ⚠️  Could not fetch details for MAL ID ${malId}`);
        state.processedIds.add(malId);  // Mark so we don't retry forever
        continue;
      }
    }
 
    await processAnime(anime);
  }
 
  state.rootsDone.add(rootAnime.mal_id);
}
 
/* ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
   PARALLEL WORKER POOL
   Processes N franchise roots concurrently without exceeding
   the Jikan rate limit (which is per-IP, not per-connection).
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━ */
async function runPool(items, workerFn, concurrency = CFG.FRANCHISE_CONCURRENCY) {
  const queue   = [...items];
  const workers = [];
 
  async function worker() {
    while (queue.length) {
      const item = queue.shift();
      if (!item) break;
      try {
        await workerFn(item);
      } catch (err) {
        error(`Worker error: ${err.message}`);
      }
    }
  }
 
  for (let i = 0; i < Math.min(concurrency, items.length); i++) {
    workers.push(worker());
  }
 
  await Promise.all(workers);
}
 
/* ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
   PAGINATION HELPER — fetch all pages of a Jikan listing
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━ */
async function fetchAllPages(baseUrl, maxItems) {
  const results  = [];
  let page       = 1;
 
  while (results.length < maxItems) {
    const sep  = baseUrl.includes("?") ? "&" : "?";
    const data = await jikanFetch(`${baseUrl}${sep}page=${page}&limit=25`);
 
    if (!data?.data?.length) break;
 
    results.push(...data.data);
 
    if (!data.pagination?.has_next_page) break;
    if (results.length >= maxItems) break;
 
    page++;
    // Brief breath between pages
    await sleep(jitter(300));
  }
 
  return results.slice(0, maxItems);
}
 
/* ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
   SAVE / LOAD HELPERS
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━ */
 
// Atomic write: write to .tmp then rename (safe against crashes)
function atomicWrite(file, data) {
  const tmp = file + ".tmp";
  fs.writeFileSync(tmp, JSON.stringify(data, null, 2), "utf8");
  fs.renameSync(tmp, file);
}
 
function saveProgress() {
  atomicWrite(CFG.INDEX_FILE,  Array.from(state.allAnime.values()));
  atomicWrite(CFG.FILLER_FILE, state.fillerData);
  atomicWrite(CFG.PROGRESS_FILE, {
    processedCount: state.processedIds.size,
    rootsDoneCount: state.rootsDone.size,
    totalAnime:     state.allAnime.size,
    fillerEntries:  Object.keys(state.fillerData).length,
    lastSaved:      new Date().toISOString(),
  });
}
 
function flushRelationsCache() {
  atomicWrite(CFG.REL_CACHE_FILE, state.relationsCache);
}
 
function flushAFLCache() {
  atomicWrite(CFG.AFL_CACHE_FILE, state.aflSlugs);
}
 
function loadState() {
  // index.json
  if (fs.existsSync(CFG.INDEX_FILE)) {
    try {
      const arr = JSON.parse(fs.readFileSync(CFG.INDEX_FILE, "utf8"));
      arr.forEach((a) => {
        state.allAnime.set(a.mal_id, a);
        state.processedIds.add(a.mal_id);
      });
      info(`📂 Resumed index: ${state.allAnime.size} anime`);
    } catch { warn("⚠️  Could not parse index.json — fresh start"); }
  }
 
  // filler.json
  if (fs.existsSync(CFG.FILLER_FILE)) {
    try {
      state.fillerData = JSON.parse(fs.readFileSync(CFG.FILLER_FILE, "utf8"));
      info(`📂 Resumed filler: ${Object.keys(state.fillerData).length} entries`);
    } catch { warn("⚠️  Could not parse filler.json"); }
  }
 
  // relations cache
  if (fs.existsSync(CFG.REL_CACHE_FILE)) {
    try {
      state.relationsCache = JSON.parse(fs.readFileSync(CFG.REL_CACHE_FILE, "utf8"));
      info(`🗄️  Relations cache: ${Object.keys(state.relationsCache).length} entries`);
    } catch {}
  }
 
  // AFL slug cache
  if (fs.existsSync(CFG.AFL_CACHE_FILE)) {
    try {
      state.aflSlugs = JSON.parse(fs.readFileSync(CFG.AFL_CACHE_FILE, "utf8"));
      info(`🗄️  AFL slug cache: ${Object.keys(state.aflSlugs).length} entries`);
    } catch {}
  }
 
  // progress.json — load rootsDone if available
  if (fs.existsSync(CFG.PROGRESS_FILE)) {
    try {
      // rootsDone isn't directly serialised — we infer from processed
      // (any entry in processedIds is considered "done" for BFS purposes)
      state.processedIds.forEach((id) => state.rootsDone.add(id));
    } catch {}
  }
}
 
/* ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
   STATS PRINTER
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━ */
function printStats() {
  const mem     = process.memoryUsage();
  const fillerN = Object.keys(state.fillerData).length;
  const hasEps  = Object.values(state.fillerData).filter((f) => f.episodes?.length > 0).length;
  const withFiller = Object.values(state.fillerData).filter((f) =>
    f.episodes?.some((e) => e.type === "FILLER")
  ).length;
 
  info(`
┌─────────────────────────────────────────┐
│  📊 AnimeIQ Scraper Stats               │
├─────────────────────────────────────────┤
│  Total anime stored   : ${String(state.allAnime.size).padEnd(14)} │
│  Filler entries       : ${String(fillerN).padEnd(14)} │
│  With episode data    : ${String(hasEps).padEnd(14)} │
│  With actual filler   : ${String(withFiller).padEnd(14)} │
│  Relations cached     : ${String(Object.keys(state.relationsCache).length).padEnd(14)} │
│  RAM heap used        : ${(mb(mem.heapUsed) + " MB").padEnd(14)} │
└─────────────────────────────────────────┘`);
}
 
/* ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
   COLLECTION PHASES
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━ */
 
// Returns a deduplicated list of formatted anime from a listing URL
async function collectFromSource(label, url, maxItems) {
  info(`\n📡 ${label} (target: ${maxItems})…`);
  const raw    = await fetchAllPages(url, maxItems);
  const result = raw.map(formatAnime);
  info(`  → ${result.length} collected`);
  return result;
}
 
/* ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
   MAIN
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━ */
async function main() {
  info("╔══════════════════════════════════════╗");
  info("║   AnimeIQ Scraper v3 — GOD MODE      ║");
  info("╚══════════════════════════════════════╝\n");
 
  // ── 1. Load saved state (resume support) ────────────────────
  loadState();
 
  // ── 2. Load AFL show index (one-time) ───────────────────────
  await loadAFLIndex();
 
  // ── 3. Collect root anime from all sources ───────────────────
  //    We gather a large diverse pool, then BFS-expand each one.
 
  const sources = [
    // Popularity (most members) — best overall coverage
    {
      label:    "Top by Popularity",
      url:      `${CFG.JIKAN_BASE}/top/anime?filter=bypopularity`,
      maxItems: CFG.TARGET_TOP_POPULARITY,
    },
    // Score — catches highly-rated niche series missed by popularity
    {
      label:    "Top by Score",
      url:      `${CFG.JIKAN_BASE}/top/anime?filter=byrating`,
      maxItems: CFG.TARGET_TOP_SCORE,
    },
    // Currently airing — fresh, ongoing series
    {
      label:    "Currently Airing",
      url:      `${CFG.JIKAN_BASE}/top/anime?filter=airing`,
      maxItems: CFG.TARGET_AIRING,
    },
    // This season — complete seasonal additions
    {
      label:    "This Season",
      url:      `${CFG.JIKAN_BASE}/seasons/now`,
      maxItems: CFG.TARGET_SEASONAL,
    },
  ];
 
  // Collect and deduplicate all root anime
  const rootMap = new Map();  // mal_id → formatted anime
 
  for (const src of sources) {
    const batch = await collectFromSource(src.label, src.url, src.maxItems);
    for (const a of batch) {
      if (!rootMap.has(a.mal_id)) rootMap.set(a.mal_id, a);
    }
    await sleep(jitter(1000));
  }
 
  const roots = Array.from(rootMap.values());
  info(`\n🎯 Total unique roots to process: ${roots.length}`);
 
  // ── 4. Expand + process each franchise ──────────────────────
  let done = 0;
 
  await runPool(
    roots,
    async (rootAnime) => {
      try {
        await processFranchise(rootAnime);
      } catch (err) {
        error(`Franchise failed for ${rootAnime.title}: ${err.message}`);
      }
      done++;
 
      if (done % 10 === 0) {
        info(`\n⚡ Progress: ${done}/${roots.length} franchise roots processed`);
        printStats();
      }
    },
    CFG.FRANCHISE_CONCURRENCY
  );
 
  // ── 5. Final save & report ───────────────────────────────────
  saveProgress();
  flushRelationsCache();
  flushAFLCache();
 
  printStats();
  info(`\n✅ ALL DONE!`);
  info(`   ${state.allAnime.size} anime entries written to ${CFG.INDEX_FILE}`);
  info(`   ${Object.keys(state.fillerData).length} filler/episode entries written to ${CFG.FILLER_FILE}`);
  logStream.end();
}
 
/* ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
   GRACEFUL SHUTDOWN — saves progress on Ctrl+C
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━ */
let _shuttingDown = false;
process.on("SIGINT", async () => {
  if (_shuttingDown) return;
  _shuttingDown = true;
  info("\n\n🛑 Interrupted! Saving progress…");
  try {
    saveProgress();
    flushRelationsCache();
    flushAFLCache();
    info("💾 Progress saved. Safe to restart with same files — will resume from where we left off.");
  } catch {}
  process.exit(0);
});
 
process.on("uncaughtException", (err) => {
  error(`\n💥 Uncaught exception: ${err.message}\n${err.stack}`);
  saveProgress();
  process.exit(1);
});
 
process.on("unhandledRejection", (reason) => {
  error(`\n💥 Unhandled rejection: ${reason}`);
});
 
main().catch((err) => {
  error(`\n💥 Fatal: ${err.message}\n${err.stack}`);
  saveProgress();
  process.exit(1);
});
 