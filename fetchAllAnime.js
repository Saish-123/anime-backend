const fetch = require("node-fetch");
const fs = require("fs");

const BASE_URL = "https://api.jikan.moe/v4/anime";
const OUTPUT = "index.json";

let allAnime = [];

/* 🔥 FETCH WITH RETRY + RATE LIMIT */
async function fetchWithRetry(url, retries = 3) {
  try {
    const res = await fetch(url);

    if (res.status === 429) {
      console.log("⏳ Rate limited... waiting");
      await new Promise(r => setTimeout(r, 2000));
      return fetchWithRetry(url, retries);
    }

    return await res.json();
  } catch (err) {
    if (retries > 0) {
      console.log("Retrying...");
      return fetchWithRetry(url, retries - 1);
    }
    return null;
  }
}

/* 🔥 CLEAN DATA (IMPORTANT) */
function formatAnime(a) {
  return {
    mal_id: a.mal_id,
    title: a.title,
    title_japanese: a.title_japanese,
    image: a.images?.jpg?.image_url || "",
    score: a.score || 0,
    episodes: a.episodes || 0,
    status: a.status,
    aired: a.aired?.string || "",
    duration: a.duration || "",
    genres: a.genres?.map(g => g.name) || [],
    studios: a.studios?.map(s => s.name) || [],
    synopsis: a.synopsis || "",
    year: a.year || null
  };
}

/* 🔥 MAIN */
async function fetchAllAnime() {
  let page = 1;
  let hasNext = true;

  while (hasNext && page <= 400) {
    console.log("📄 Fetching page:", page);

    const data = await fetchWithRetry(`${BASE_URL}?page=${page}&limit=25`);

    if (!data || !data.data) break;

    const formatted = data.data.map(formatAnime);

    allAnime.push(...formatted);

    // 💾 SAVE PROGRESS (VERY IMPORTANT)
    fs.writeFileSync(OUTPUT, JSON.stringify(allAnime, null, 2));

    hasNext = data.pagination?.has_next_page;
    page++;

    // 🔥 SAFE DELAY
    await new Promise(r => setTimeout(r, 1200));
  }

  /* 🔥 REMOVE DUPLICATES */
  const unique = Object.values(
    allAnime.reduce((acc, anime) => {
      acc[anime.mal_id] = anime;
      return acc;
    }, {})
  );

  /* 🔥 SORT */
  unique.sort((a, b) => a.title.localeCompare(b.title));

  fs.writeFileSync(OUTPUT, JSON.stringify(unique, null, 2));

  console.log("✅ DONE! Total anime:", unique.length);
}

fetchAllAnime();