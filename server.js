// server.js
// Paper Analyzer (Tavily search + Ollama LLM) - robust for very large papers
// Adds: WebSocket progress & venue broadcasts, long timeouts, sanitized text output
// Usage: npm i express multer pdf-parse node-fetch@2 cheerio natural dotenv cors ws uuid
// Start: node server.js

require('dotenv').config();
const fs = require('fs');
const path = require('path');
const http = require('http');
const express = require('express');
const multer = require('multer');
const pdf = require('pdf-parse');
const fetch = require('node-fetch'); // v2
const cheerio = require('cheerio');
const { TfIdf } = require('natural');
const { spawnSync } = require('child_process');
const cors = require('cors');
const { v4: uuidv4 } = require('uuid');
const WebSocket = require('ws');

const app = express();

// ---------------- Config (tweak via .env) ----------------
const PORT = Number(process.env.PORT || 5005);
const REQUEST_TIMEOUT_MS = Number(process.env.REQUEST_TIMEOUT_MS || 5 * 60 * 1000); // 5 minutes default
const BODY_LIMIT = process.env.BODY_LIMIT || '80mb';
const UPLOAD_MAX_BYTES = Number(process.env.UPLOAD_MAX_BYTES || (300 * 1024 * 1024)); // 300MB default
const CORE_SCRAPE_DELAY_MS = Number(process.env.CORE_SCRAPE_DELAY_MS || 1200);
const CORE_DEFAULT_PAGES = Number(process.env.CORE_DEFAULT_PAGES || 6);
const LOCATION_PREFETCH_COUNT = Number(process.env.LOCATION_PREFETCH_COUNT || 8); // how many venues to prefetch locations for at startup

app.use(cors());
app.use(express.json({ limit: BODY_LIMIT }));
app.use(express.urlencoded({ extended: true, limit: BODY_LIMIT }));

const upload = multer({
  storage: multer.memoryStorage(),
  limits: { fileSize: UPLOAD_MAX_BYTES }
});

const TAVILY_API_KEY = process.env.TAVILY_API_KEY || "";
const OLLAMA_HTTP_URL = process.env.OLLAMA_HTTP_URL || "http://localhost:11434";
const OLLAMA_MODEL = process.env.OLLAMA_MODEL || "llama2";

const TAVILY_MAX_QUERY = Number(process.env.TAVILY_MAX_QUERY || 400);
const MAX_SNIPPET_CHARS = Number(process.env.MAX_SNIPPET_CHARS || 1500);
const MAX_PAPER_CHARS_FOR_LLM = Number(process.env.MAX_PAPER_CHARS_FOR_LLM || 3200);
const TFIDF_KEYWORDS = Number(process.env.TFIDF_KEYWORDS || 18);

const CORE_BASE = 'https://portal.core.edu.au/conf-ranks';
const CORE_SOURCE = 'CORE2023';
const VENUES_FILE = path.join(__dirname, 'conferences.json');

let VENUES = [];

// ---------------- WebSocket server (for realtime progress & venue updates) ----------------
const server = http.createServer(app);
const wss = new WebSocket.Server({ server, path: '/' });

// helper: broadcast to all connected ws clients
function wsBroadcast(obj) {
  const msg = JSON.stringify(obj);
  wss.clients.forEach(client => {
    if (client.readyState === WebSocket.OPEN) {
      try { client.send(msg); } catch (e) { /* ignore per-client send errors */ }
    }
  });
}

// simple targeted broadcast keyed by job id (still to all clients; clients filter by job_id)
function wsProgress(jobId, step, payload = {}) {
  const message = { type: 'progress', job_id: jobId, step, ts: Date.now(), ...payload };
  try { wsBroadcast(message); } catch (e) { /* ignore */ }
}

// on new websocket connection, send current venues snapshot
wss.on('connection', (ws) => {
  try {
    ws.send(JSON.stringify({ type: 'welcome', ts: Date.now(), venues_count: VENUES.length }));
    // also send small list preview to new client
    const preview = VENUES.slice(0, 20).map(v => ({ id: v.id, name: v.name, url: v.url, location: v.location || null }));
    ws.send(JSON.stringify({ type: 'venues_snapshot', ts: Date.now(), preview }));
  } catch (e) {
    // ignore
  }
});

// ---------------- helpers: load/save venues ----------------
function loadVenuesFromFile() {
  try {
    if (!fs.existsSync(VENUES_FILE)) return [];
    const raw = fs.readFileSync(VENUES_FILE, 'utf8');
    const arr = JSON.parse(raw);
    return Array.isArray(arr) ? arr : [];
  } catch (e) {
    console.warn('Failed to load venues file:', e);
    return [];
  }
}
function saveVenuesToFile(list) {
  try {
    fs.writeFileSync(VENUES_FILE, JSON.stringify(list, null, 2), 'utf8');
    return true;
  } catch (e) {
    console.error('Failed to save venues file:', e);
    return false;
  }
}

// ---------------- sanitize extracted text to avoid garble ----------------
function sanitizeText(s) {
  if (!s || typeof s !== 'string') return '';
  // remove non-printable control characters that caused the boxes in UI
  return s.replace(/[^\x09\x0A\x0D\x20-\x7E]/g, ' ').replace(/\s+/g, ' ').trim();
}

// ---------------- text extraction ----------------
async function extractTextFromPdfBuffer(buffer, jobId = null) {
  wsProgress(jobId, 'pdf_extract_start', { note: 'starting PDF text extraction' });
  try {
    const data = await pdf(buffer);
    let text = (data && data.text) ? data.text : '';
    text = sanitizeText(text);
    wsProgress(jobId, 'pdf_extract_done', { chars: text.length });
    return text;
  } catch (err) {
    wsProgress(jobId, 'pdf_extract_error', { error: String(err).slice(0,200) });
    console.error("PDF parse error:", err);
    return "";
  }
}

async function fetchHtmlSnippet(url, maxChars = MAX_SNIPPET_CHARS, jobId = null) {
  try {
    wsProgress(jobId, 'fetch_html', { url });
    const r = await fetch(url, { timeout: REQUEST_TIMEOUT_MS, headers: { 'User-Agent': 'researchnet-bot/1.0' } });
    if (!r.ok) return { snippet: "", url, error: `HTTP ${r.status}` };
    const html = await r.text();
    const $ = cheerio.load(html);
    let snippet = $('meta[name="description"]').attr('content')
                || $('meta[property="og:description"]').attr('content')
                || $('meta[name="keywords"]').attr('content')
                || $('blockquote.abstract').text()
                || $('section.abstract').text()
                || $('p').slice(0, 6).map((i, el) => $(el).text()).get().join(' ');
    snippet = sanitizeText(String(snippet || '')).slice(0, maxChars);
    return { snippet, url };
  } catch (err) {
    return { snippet: "", url, error: String(err) };
  }
}

// ---------------- tavily search (robust with retries + keyword fallback) ----------------
async function tavilySearch(query, max_results = 8, jobId = null) {
  wsProgress(jobId, 'tavily_start', { query_len: (query ? query.length : 0) });

  if (!TAVILY_API_KEY) {
    wsProgress(jobId, 'tavily_skipped', { reason: 'TAVILY_API_KEY not set' });
    throw new Error("TAVILY_API_KEY not set");
  }

  const endpoint = "https://api.tavily.com/search";
  const payload = { api_key: TAVILY_API_KEY, query, max_results, search_depth: "advanced" };

  // simple retry loop
  const MAX_ATTEMPTS = 3;
  let lastErr = null;
  for (let attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
    try {
      wsProgress(jobId, 'tavily_attempt', { attempt, max_results });
      const res = await fetch(endpoint, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(payload),
        timeout: REQUEST_TIMEOUT_MS
      });

      if (!res.ok) {
        const body = await res.text().catch(()=>"");
        const err = new Error(`Tavily API error ${res.status}: ${body}`);
        err.status = res.status;
        wsProgress(jobId, 'tavily_error', { attempt, status: res.status, body: String(body).slice(0,200) });
        lastErr = err;
        // for 5xx try again, for 4xx abort
        if (res.status >= 500) {
          await new Promise(r => setTimeout(r, 500 * attempt)); // exponential-ish backoff
          continue;
        } else {
          throw err;
        }
      }

      const json = await res.json().catch(()=>null);
      const results = (json && json.results) ? json.results : [];
      wsProgress(jobId, 'tavily_done', { found: results.length, attempt });
      return results;
    } catch (e) {
      lastErr = e;
      wsProgress(jobId, 'tavily_attempt_error', { attempt, error: String(e).slice(0,200) });
      if (attempt < MAX_ATTEMPTS) {
        await new Promise(r => setTimeout(r, 500 * attempt));
        continue;
      }
    }
  }

  // fallback to keyword-only query
  try {
    wsProgress(jobId, 'tavily_keyword_fallback_start', { note: 'retrying with keyword fallback' });
    const keywords = topKeywordsFromText(query || '', 40).slice(0, 20).join(' ');
    if (!keywords || keywords.length < 8) throw new Error('no keywords available for fallback');
    const fallbackPayload = { api_key: TAVILY_API_KEY, query: shortenByWordsOrChars(keywords, TAVILY_MAX_QUERY), max_results, search_depth: "advanced" };
    const res2 = await fetch(endpoint, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(fallbackPayload),
      timeout: REQUEST_TIMEOUT_MS
    });
    if (!res2.ok) {
      const body = await res2.text().catch(()=>"");
      wsProgress(jobId, 'tavily_keyword_fallback_error', { status: res2.status, body: String(body).slice(0,200) });
      throw new Error(`Tavily fallback failed ${res2.status}: ${body}`);
    }
    const json2 = await res2.json().catch(()=>null);
    const results2 = (json2 && json2.results) ? json2.results : [];
    wsProgress(jobId, 'tavily_keyword_fallback_done', { found: results2.length });
    return results2;
  } catch (kfErr) {
    wsProgress(jobId, 'tavily_keyword_fallback_failed', { error: String(kfErr).slice(0,200) });
    throw lastErr || kfErr;
  }
}

// ---------------- TF-IDF helpers ----------------
function topKeywordsFromText(text, topN = TFIDF_KEYWORDS) {
  try {
    if (!text || text.length < 50) return [];
    const parts = text.split(/\n{2,}|\.\s+/).filter(p => p && p.length > 20).slice(0, 40);
    if (parts.length === 0) return [];
    const tfidf = new TfIdf();
    parts.forEach(p => tfidf.addDocument(p));
    const termScores = {};
    for (let i = 0; i < parts.length; i++) {
      const items = tfidf.listTerms(i);
      items.forEach(it => {
        termScores[it.term] = (termScores[it.term] || 0) + it.tfidf;
      });
    }
    const sorted = Object.keys(termScores).sort((a,b) => termScores[b] - termScores[a]);
    return sorted.filter(t => t.length > 2).slice(0, topN);
  } catch (e) {
    return [];
  }
}

function shortenByWordsOrChars(s, maxLen) {
  s = String(s || "").trim();
  if (s.length <= maxLen) return s;
  const cut = s.slice(0, maxLen);
  const lastSpace = cut.lastIndexOf(' ');
  if (lastSpace > Math.floor(maxLen * 0.6)) return cut.slice(0, lastSpace);
  return cut;
}

function buildTavilyQuery({ title, paperText }) {
  if (title && title.trim().length > 0) {
    return shortenByWordsOrChars(title.trim(), TAVILY_MAX_QUERY);
  }
  const cleaned = (paperText || "").replace(/\s+/g, ' ').trim();
  if (cleaned.length > 100) {
    const sentences = cleaned.split(/(?<=[.?!])\s+/);
    if (sentences.length > 0) {
      const candidate = sentences.slice(0, 2).join(' ');
      if (candidate.length <= TAVILY_MAX_QUERY) return candidate;
      return shortenByWordsOrChars(candidate, TAVILY_MAX_QUERY);
    }
  }
  const keywords = topKeywordsFromText(cleaned, 40);
  if (keywords && keywords.length > 0) {
    const kwQuery = keywords.slice(0, 20).join(' ');
    if (kwQuery.length <= TAVILY_MAX_QUERY) return kwQuery;
    return shortenByWordsOrChars(kwQuery, TAVILY_MAX_QUERY);
  }
  if (cleaned.length > 0) {
    return shortenByWordsOrChars(cleaned.slice(0, Math.min(300, cleaned.length)), TAVILY_MAX_QUERY);
  }
  return 'research paper';
}

function computeTfidfVectors(docs) {
  const tfidf = new TfIdf();
  docs.forEach(d => tfidf.addDocument(d || ""));
  const vocab = new Set();
  tfidf.documents.forEach(d => Object.keys(d).forEach(t => vocab.add(t)));
  const terms = Array.from(vocab);
  const vectors = docs.map((_, i) => terms.map(t => tfidf.tfidf(t, i)));
  return { vectors, terms };
}

function cosineSimilarity(a, b) {
  if (!a || !b || a.length !== b.length) return 0;
  let dot = 0, na = 0, nb = 0;
  for (let i = 0; i < a.length; i++) {
    dot += (a[i]||0)*(b[i]||0);
    na += (a[i]||0)*(a[i]||0);
    nb += (b[i]||0)*(b[i]||0);
  }
  if (na === 0 || nb === 0) return 0;
  return dot / (Math.sqrt(na) * Math.sqrt(nb));
}

// ---------------- ollama call (HTTP preferred, CLI fallback with multiple command attempts) ----------------
async function callOllama(prompt, model = OLLAMA_MODEL, max_tokens = 300, jobId = null) {
  wsProgress(jobId, 'ollama_start', { model });
  // HTTP path (preferred)
  try {
    const url = `${OLLAMA_HTTP_URL.replace(/\/$/, '')}/api/generate`;
    const body = { model, prompt, max_tokens };
    const res = await fetch(url, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
      timeout: REQUEST_TIMEOUT_MS
    });
    if (res.ok) {
      const j = await res.json().catch(()=>null);
      if (j) {
        if (j.output) { wsProgress(jobId, 'ollama_done'); return j.output; }
        if (j.text) { wsProgress(jobId, 'ollama_done'); return j.text; }
        if (j.results && Array.isArray(j.results) && j.results[0]) { wsProgress(jobId, 'ollama_done'); return j.results[0].content || j.results[0].text || JSON.stringify(j.results[0]); }
        wsProgress(jobId, 'ollama_done'); return JSON.stringify(j);
      } else {
        const txt = await res.text().catch(()=>null);
        wsProgress(jobId, 'ollama_done'); if (txt) return txt;
      }
    } else {
      wsProgress(jobId, 'ollama_http_error', { status: res.status });
      console.warn(`Ollama HTTP returned ${res.status} - will try CLI fallback`);
    }
  } catch (e) {
    wsProgress(jobId, 'ollama_http_unreachable', { error: String(e).slice(0,200) });
    console.warn("Ollama HTTP not reachable:", String(e).slice(0,200));
  }

  // CLI fallback: try several plausible commands because different versions of the CLI expose different verbs
  const safePrompt = prompt.replace(/(["`\\$])/g, '\\$1').replace(/\n/g, '\\n');
  const cliCommands = [
    (m) => `ollama generate ${m} --prompt "${safePrompt}"`,
    (m) => `ollama run ${m} --prompt "${safePrompt}"`,
    (m) => `ollama predict ${m} --prompt "${safePrompt}"`,
  ];

  let lastCliErr = null;
  for (const makeCmd of cliCommands) {
    const cmd = makeCmd(model);
    try {
      wsProgress(jobId, 'ollama_cli_try', { cmd: cmd.slice(0,200) });
      const cli = spawnSync('bash', ['-lc', cmd], { encoding: 'utf8', maxBuffer: 200 * 1024 * 1024 });
      if (cli.status === 0 && cli.stdout && cli.stdout.trim().length > 0) {
        wsProgress(jobId, 'ollama_cli_done', { cmd: cmd.split(' ')[1] || 'cli' });
        return cli.stdout.toString();
      } else {
        const stderr = String(cli.stderr || cli.stdout || '').slice(0, 1000);
        wsProgress(jobId, 'ollama_cli_failed', { cmd: cmd.split(' ')[1] || 'cli', stderr: stderr.slice(0,200) });
        lastCliErr = stderr || `exit:${cli.status}`;
        continue;
      }
    } catch (cliErr) {
      lastCliErr = String(cliErr).slice(0,300);
      wsProgress(jobId, 'ollama_cli_exception', { error: String(cliErr).slice(0,200) });
      continue;
    }
  }

  const human = `Ollama unavailable via HTTP or CLI. Last CLI output: ${String(lastCliErr).slice(0,300)}`;
  wsProgress(jobId, 'ollama_unavailable', { error: human });
  throw new Error(human);
}

async function checkOllama() {
  try {
    const r = await fetch(OLLAMA_HTTP_URL, { timeout: 3000 });
    if (r.ok) {
      console.log(`Ollama HTTP reachable at ${OLLAMA_HTTP_URL}`);
      return true;
    }
    console.warn(`Ollama HTTP responded with status ${r.status}`);
    return false;
  } catch (e) {
    console.warn(`Ollama HTTP not reachable at ${OLLAMA_HTTP_URL} (will attempt CLI fallback).`);
    return false;
  }
}

// ---------------- venue helpers ----------------
function normalizeArray(arr) {
  if (!Array.isArray(arr) || arr.length === 0) return [];
  const nums = arr.map(n => Number(n) || 0);
  const min = Math.min(...nums);
  const max = Math.max(...nums);
  if (max === min) return nums.map(()=>0.5);
  return nums.map(v => (v - min) / (max - min));
}
function normalizeCoreRankToScore(rankStr) {
  if (!rankStr) return 0;
  const s = String(rankStr).trim().toUpperCase();
  if (s.includes('A*') || s === 'A*') return 1.0;
  if (s === 'A') return 0.9;
  if (s === 'B') return 0.7;
  if (s === 'C') return 0.5;
  if (s.includes('JOURNAL')) return 0.85;
  if (s.includes('UNRANK') || s.includes('TBR')) return 0.1;
  const m = s.match(/\d+/);
  if (m) {
    const n = Number(m[0]);
    return 1.0 / (n || 1);
  }
  return 0.2;
}

function matchVenuesForPaper(paperExcerpt, topN = 5, opts = {}) {
  const weightTopic = (opts.weightTopic !== undefined) ? opts.weightTopic : 0.65;
  const weightRank  = (opts.weightRank  !== undefined) ? opts.weightRank  : 0.35;
  if (!Array.isArray(VENUES) || VENUES.length === 0) return [];
  const venueDocs = VENUES.map(v => (Array.isArray(v.topics) ? v.topics.join(' ') : (v.topics || '')));
  const docs = [paperExcerpt].concat(venueDocs);
  const { vectors } = computeTfidfVectors(docs);
  const paperVector = vectors[0];
  const topicSims = VENUES.map((v, idx) => {
    const vec = vectors[idx+1];
    const sim = cosineSimilarity(paperVector, vec);
    return Math.max(0, Math.min(1, sim || 0));
  });
  const rankVals = VENUES.map(v => {
    if (v.impact_factor && Number(v.impact_factor) > 0) return Number(v.impact_factor);
    if (v.rank && Number(v.rank) > 0) return 1 / Number(v.rank);
    if (v.core_score) return v.core_score;
    return 0;
  });
  const normalizedRanks = normalizeArray(rankVals);
  const results = VENUES.map((v, i) => {
    const topic_sim = topicSims[i] || 0;
    const rank_score = normalizedRanks[i] || 0;
    const combined = (topic_sim * weightTopic) + (rank_score * weightRank);
    const impact_score = Math.round(100 * Math.max(0, Math.min(1, combined)));
    const notes = `topic:${Math.round(topic_sim*1000)/1000},rank:${Math.round(rank_score*1000)/1000}`;
    return {
      id: v.id || v.name,
      name: v.name,
      url: v.url || null,
      acronym: v.acronym || null,
      topic_similarity: Math.round(topic_sim * 1000) / 1000,
      normalized_rank: Math.round(rank_score * 1000) / 1000,
      impact_score,
      notes
    };
  });
  results.sort((a,b) => b.impact_score - a.impact_score);
  return results.slice(0, topN);
}

// ---------------- CORE scraping & enrichment ----------------
async function scrapeCoreListings(pages = CORE_DEFAULT_PAGES, jobId = null) {
  const results = [];
  for (let page = 1; page <= pages; page++) {
    const url = `${CORE_BASE}/?search=&by=all&source=${encodeURIComponent(CORE_SOURCE)}&sort=atitle&page=${page}`;
    wsProgress(jobId, 'core_page_start', { page, url });
    try {
      const resp = await fetch(url, { headers: { 'User-Agent': 'researchnet-bot/1.0' }, timeout: REQUEST_TIMEOUT_MS });
      if (!resp.ok) {
        console.warn('CORE list page request failed', resp.status);
        wsProgress(jobId, 'core_page_error', { page, status: resp.status });
        await new Promise(r => setTimeout(r, CORE_SCRAPE_DELAY_MS));
        continue;
      }
      const html = await resp.text();
      const $ = cheerio.load(html);
      $('table tr').each((i, tr) => {
        const tds = $(tr).find('td');
        if (!tds || tds.length < 3) return;
        const titleAnchor = $(tds[0]).find('a').first();
        const title = titleAnchor.text().trim() || $(tds[0]).text().trim();
        const href = titleAnchor.attr('href') || null;
        const link = href ? (href.startsWith('http') ? href : ('https://portal.core.edu.au' + href)) : null;
        const acronym = $(tds[1]).text().trim();
        const rank = $(tds[3]).text().trim();
        const avgRatingRaw = $(tds[8]).text().trim();
        const avgRating = avgRatingRaw && !isNaN(parseFloat(avgRatingRaw)) ? parseFloat(avgRatingRaw) : null;
        if (!title) return;
        results.push({
          id: acronym || title.replace(/\s+/g, '_').slice(0, 40),
          name: title,
          acronym: acronym || null,
          url: link,
          rank,
          average_rating: avgRating,
          topics: []
        });
      });
    } catch (e) {
      console.warn('CORE list scrape error for page', page, e.message || e);
      wsProgress(jobId, 'core_page_error', { page, error: String(e).slice(0,200) });
    }
    await new Promise(r => setTimeout(r, CORE_SCRAPE_DELAY_MS));
  }
  const dedup = new Map();
  results.forEach(r => {
    const key = (r.acronym || r.name).toLowerCase();
    if (!dedup.has(key)) dedup.set(key, r);
  });
  wsProgress(jobId, 'core_scrape_done', { found: dedup.size });
  return Array.from(dedup.values());
}

async function enrichVenueWithTopics(venue, maxChars = 800, jobId = null) {
  if (!venue.url) return venue;
  try {
    wsProgress(jobId, 'enrich_start', { name: venue.name, url: venue.url });
    const r = await fetch(venue.url, { timeout: REQUEST_TIMEOUT_MS, headers: { 'User-Agent': 'researchnet-bot/1.0' } });
    if (!r.ok) { venue.topics = venue.topics || []; return venue; }
    const html = await r.text();
    const $ = cheerio.load(html);
    let snippet = $('meta[name="description"]').attr('content')
                || $('meta[property="og:description"]').attr('content')
                || $('meta[name="keywords"]').attr('content')
                || $('p').first().text()
                || $('section').first().text();
    snippet = sanitizeText(String(snippet || '')).slice(0, maxChars);
    if (!snippet) return venue;
    const tokens = snippet.toLowerCase().replace(/[^a-z0-9\s]/g,' ').split(/\s+/).filter(t=>t.length>3);
    const unique = Array.from(new Set(tokens)).slice(0, 40);
    venue.topics = unique;
    wsProgress(jobId, 'enrich_done', { name: venue.name, topics: unique.slice(0,6) });
    return venue;
  } catch (e) {
    wsProgress(jobId, 'enrich_error', { name: venue.name, error: String(e).slice(0,200) });
    console.warn('enrich error for', venue.name, e.message || e);
    return venue;
  }
}

// ---------------- Fetch and cache venue "location" (best-effort) ----------------
async function fetchAndCacheVenueLocation(venue, force = false, jobId = null) {
  if (!venue || !venue.url) return null;
  // If already have location and not forced, return
  if (!force && venue.location) return venue.location;
  try {
    wsProgress(jobId, 'fetch_location_start', { id: venue.id, url: venue.url });
    const r = await fetch(venue.url, { timeout: Math.min(REQUEST_TIMEOUT_MS, 20000), headers: { 'User-Agent': 'researchnet-bot/1.0' } });
    if (!r.ok) {
      wsProgress(jobId, 'fetch_location_error', { id: venue.id, status: r.status });
      return null;
    }
    const html = await r.text();
    const $ = cheerio.load(html);

    // attempt structured data first (JSON-LD)
    let locationCandidate = null;
    $('script[type="application/ld+json"]').each((i, el) => {
      try {
        const j = JSON.parse($(el).html() || '{}');
        if (j && j.location) {
          // typical event schema
          if (j.location && (j.location.address || j.location.name)) {
            const addr = j.location.address || {};
            const pieces = [];
            if (addr.streetAddress) pieces.push(addr.streetAddress);
            if (addr.addressLocality) pieces.push(addr.addressLocality);
            if (addr.addressRegion) pieces.push(addr.addressRegion);
            if (addr.postalCode) pieces.push(addr.postalCode);
            if (addr.addressCountry) pieces.push(addr.addressCountry);
            if (pieces.length) locationCandidate = pieces.join(', ');
            else if (j.location.name) locationCandidate = j.location.name;
          }
        }
      } catch (e) { /* ignore json parse errors */ }
      if (locationCandidate) return false; // break
    });

    // fallback: look for <address>, or elements with class/id containing 'address' or 'location'
    if (!locationCandidate) {
      const addr = $('address').first().text().trim();
      if (addr && addr.length > 8) locationCandidate = sanitizeText(addr).slice(0, 200);
    }
    if (!locationCandidate) {
      const locSel = $('[class*="address"], [id*="address"], [class*="location"], [id*="location"]').first();
      if (locSel && locSel.length) {
        const t = $(locSel).text().trim();
        if (t && t.length > 8) locationCandidate = sanitizeText(t).slice(0, 200);
      }
    }

    // final fallback: meta tags + first paragraph text trimmed
    if (!locationCandidate) {
      const meta = $('meta[name="description"]').attr('content') || $('meta[property="og:description"]').attr('content') || $('p').first().text();
      if (meta && meta.length > 10) {
        // pick potential trailing phrase (after 'in' or 'at')
        const m = sanitizeText(meta).slice(0, 300);
        // naive heuristic: find "in CITY" or "at CITY, COUNTRY"
        const re = /\bin\s+([A-Za-z0-9 ,\-]+)\b/;
        const mm = m.match(re);
        if (mm && mm[1]) locationCandidate = mm[1].trim().slice(0, 200);
        else locationCandidate = sanitizeText(m).slice(0, 200);
      }
    }

    if (locationCandidate) {
      // save on global VENUES map
      const idx = VENUES.findIndex(v => (v.id && v.id === venue.id) || (v.name && v.name === venue.name));
      if (idx >= 0) {
        VENUES[idx].location = locationCandidate;
        saveVenuesToFile(VENUES);
        wsProgress(jobId, 'fetch_location_done', { id: venue.id, location: locationCandidate });
        wsBroadcast({ type: 'venue_location_updated', ts: Date.now(), id: venue.id, location: locationCandidate });
        return locationCandidate;
      } else {
        // not found in loaded VENUES but return what we found
        wsProgress(jobId, 'fetch_location_done_not_saved', { id: venue.id, location: locationCandidate });
        return locationCandidate;
      }
    } else {
      wsProgress(jobId, 'fetch_location_not_found', { id: venue.id });
      return null;
    }
  } catch (e) {
    wsProgress(jobId, 'fetch_location_error', { id: venue.id, error: String(e).slice(0,200) });
    return null;
  }
}

// ---------------- CORE refresh (with enrichment and location prefetch) ----------------
async function refreshVenuesFromCore(options = { pages: CORE_DEFAULT_PAGES, enrich: true }, jobId = null) {
  wsProgress(jobId, 'refresh_start', { pages: options.pages });
  try {
    const pages = options.pages || CORE_DEFAULT_PAGES;
    let scraped = await scrapeCoreListings(pages, jobId);
    if (!Array.isArray(scraped) || scraped.length === 0) {
      wsProgress(jobId, 'refresh_done', { count: 0 });
      console.warn('No CORE venues scraped.');
      return { ok: true, count: 0 };
    }
    if (options.enrich) {
      for (let i = 0; i < scraped.length; i++) {
        try {
          scraped[i] = await enrichVenueWithTopics(scraped[i], 800, jobId);
        } catch (e) {
          wsProgress(jobId, 'enrich_error', { name: scraped[i] && scraped[i].name, error: String(e).slice(0,200) });
        }
        if ((i % 20) === 0) {
          wsBroadcast({ type: 'refresh_progress', ts: Date.now(), processed: i, total: scraped.length });
        }
        await new Promise(r => setTimeout(r, CORE_SCRAPE_DELAY_MS));
      }
    }
    scraped = scraped.map(v => {
      const core_score = normalizeCoreRankToScore(v.rank || '');
      const impact_factor = v.average_rating ? v.average_rating : Math.round(core_score * 10 * 10) / 10;
      return {
        id: v.id,
        name: v.name,
        acronym: v.acronym,
        url: v.url,
        topics: Array.isArray(v.topics) ? v.topics : (v.topics ? [v.topics] : []),
        rank: v.rank,
        impact_factor,
        core_score
      };
    });
    saveVenuesToFile(scraped);
    VENUES = scraped;
    wsProgress(jobId, 'refresh_done', { count: VENUES.length });
    wsBroadcast({ type: 'venues_updated', ts: Date.now(), count: VENUES.length, sample: VENUES.slice(0,8).map(v => ({ id: v.id, name: v.name, url: v.url })) });
    return { ok: true, count: VENUES.length };
  } catch (e) {
    wsProgress(jobId, 'refresh_error', { error: String(e).slice(0,200) });
    console.error('CORE refresh failed:', e);
    return { ok: false, error: String(e) };
  }
}

// ---------------- Antidote builder ----------------
function buildAntidoteRecord({ paperMeta = {}, synthesis = null, ranked = null, venueMatches = [] }) {
  return {
    id: paperMeta.id || null,
    title: paperMeta.title || null,
    authors: paperMeta.authors || [],
    abstract: paperMeta.abstract || null,
    keywords: paperMeta.keywords || [],
    generated_at: (new Date()).toISOString(),
    analysis: {
      summary: synthesis || null,
      related_papers_count: (ranked || []).length || 0,
      related_papers: (ranked || []).map(r => ({
        title: r.title || null,
        url: r.url || null,
        snippet: r.snippet || null,
        similarity: typeof r.similarity === 'number' ? Math.round(r.similarity*1000)/1000 : null
      }))
    },
    venues: (venueMatches || []).map(v => ({
      id: v.id,
      name: v.name,
      url: v.url,
      impact_score: v.impact_score,
      topic_similarity: v.topic_similarity,
      normalized_rank: v.normalized_rank,
      notes: v.notes
    })),
    metrics: {
      top_venue_score: (venueMatches && venueMatches[0]) ? venueMatches[0].impact_score : null
    }
  };
}

// ---------------- Main analysis endpoint ----------------
app.post('/api/papers/analyze', upload.single('file'), async (req, res) => {
  const jobId = uuidv4();
  wsProgress(jobId, 'job_created', { note: 'analysis request received' });

  try {
    const { title, text: providedText, max_results } = req.body;
    const mr = Math.max(1, Math.min(20, parseInt(max_results || "6", 10)));
    wsProgress(jobId, 'params', { title_provided: !!title, max_results: mr });

    let paperText = (providedText || "").trim();

    if (req.file) {
      wsProgress(jobId, 'file_received', { filename: req.file.originalname || 'uploaded.pdf', bytes: req.file.size });
      const extracted = await extractTextFromPdfBuffer(req.file.buffer, jobId);
      if (extracted && extracted.length > paperText.length) paperText = extracted;
    } else {
      wsProgress(jobId, 'no_file', { note: 'no PDF uploaded' });
    }

    if (!paperText || paperText.length < 40) {
      wsProgress(jobId, 'error', { error: 'No sufficient paper text provided' });
      return res.status(400).json({ error: "No sufficient paper text provided or extracted from PDF.", job_id: jobId });
    }

    const llmPaperExcerpt = sanitizeText(paperText).slice(0, MAX_PAPER_CHARS_FOR_LLM);
    wsProgress(jobId, 'paper_excerpt_ready', { chars: llmPaperExcerpt.length });

    // Build Tavily query
    let query = buildTavilyQuery({ title, paperText });
    wsProgress(jobId, 'query_built', { query_len: query.length });
    let tavilyResults = [];

    try {
      if (TAVILY_API_KEY) {
        tavilyResults = await tavilySearch(query, mr * 2, jobId);
      } else {
        wsProgress(jobId, 'tavily_skipped', { reason: 'no api key' });
      }
    } catch (e) {
      console.warn("Tavily search failed:", e && e.message ? e.message : e);
      wsProgress(jobId, 'tavily_failed', { error: String(e).slice(0,200) });
      tavilyResults = [];
    }

    // normalize/dedupe + keep mr
    const deduped = [];
    const seen = new Set();
    for (const r of tavilyResults) {
      const url = r.url || r.link || r.href || '';
      if (!url) continue;
      if (seen.has(url)) continue;
      seen.add(url);
      deduped.push({
        title: r.title || r.meta_title || r.display_title || '',
        url,
        snippet: sanitizeText(r.snippet || r.meta_description || '').slice(0, MAX_SNIPPET_CHARS)
      });
      if (deduped.length >= mr) break;
    }
    wsProgress(jobId, 'tavily_normalized', { deduped_count: deduped.length });

    // fetch snippets if missing and sanitize
    const fetchTasks = deduped.map(async (rp) => {
      if (rp.snippet && rp.snippet.length > 30) return rp;
      const fetched = await fetchHtmlSnippet(rp.url, MAX_SNIPPET_CHARS, jobId);
      const sn = sanitizeText(fetched.snippet || rp.snippet || '').slice(0, MAX_SNIPPET_CHARS);
      return { ...rp, snippet: sn || '' };
    });
    let relatedWithSnippets = (await Promise.all(fetchTasks)).filter(r => r.snippet && r.snippet.length > 20).slice(0, mr);
    wsProgress(jobId, 'snippets_fetched', { fetched: relatedWithSnippets.length });

    // Similarity ranking
    const sims = [];
    if (relatedWithSnippets.length > 0) {
      const docs = [llmPaperExcerpt].concat(relatedWithSnippets.map(r => r.snippet || ''));
      const cleanedDocs = docs.map(d => sanitizeText(d || ""));
      const { vectors } = computeTfidfVectors(cleanedDocs);
      const baseVec = vectors[0];
      for (let i = 1; i < vectors.length; i++) {
        const sim = cosineSimilarity(baseVec, vectors[i]);
        sims.push({
          title: relatedWithSnippets[i-1].title,
          url: relatedWithSnippets[i-1].url,
          snippet: relatedWithSnippets[i-1].snippet,
          similarity: Math.round(sim * 1000) / 1000
        });
      }
      const SIM_THRESHOLD = 0.02;
      let filtered = sims.filter(s => s.similarity >= SIM_THRESHOLD);
      if (filtered.length === 0) filtered = sims.slice(0, Math.min(sims.length, 4));
      filtered.sort((a,b) => b.similarity - a.similarity);
      relatedWithSnippets = filtered.slice(0, Math.min(filtered.length, 6));
      wsProgress(jobId, 'similarity_done', { top: relatedWithSnippets.length });
    } else {
      wsProgress(jobId, 'similarity_skipped', { reason: 'no related snippets' });
    }

    // venue matching
    const venueMatches = matchVenuesForPaper(llmPaperExcerpt, 8, { weightTopic: 0.65, weightRank: 0.35 });
    const topVenue = (venueMatches && venueMatches.length) ? venueMatches[0] : null;
    wsProgress(jobId, 'venue_matching_done', { matches: venueMatches.length, top: topVenue && topVenue.name });

    // Attempt to attach matched papers per venue (top 2-3) using TF-IDF between venue topics and related snippets
    try {
      const refDocs = (relatedWithSnippets && relatedWithSnippets.length) ? relatedWithSnippets.map(r => r.snippet || '') : [];
      if (Array.isArray(venueMatches) && venueMatches.length && refDocs.length) {
        for (let vi = 0; vi < venueMatches.length; vi++) {
          const v = venueMatches[vi];
          const orig = VENUES.find(x => (x.id && x.id === v.id) || (x.name && x.name === v.name));
          const venueText = (orig && Array.isArray(orig.topics) ? orig.topics.join(' ') : (orig && orig.topics ? String(orig.topics) : (v.name || ''))) || '';
          const docsForTf = [venueText].concat(refDocs);
          const { vectors: vmVectors } = computeTfidfVectors(docsForTf);
          const vVec = vmVectors[0];
          const paperSims = [];
          for (let j = 1; j < vmVectors.length; j++) {
            const sim = cosineSimilarity(vVec, vmVectors[j]) || 0;
            paperSims.push({
              title: relatedWithSnippets[j-1].title,
              url: relatedWithSnippets[j-1].url,
              similarity: Math.round(sim * 1000) / 1000
            });
          }
          paperSims.sort((a,b) => b.similarity - a.similarity);
          v.matched_papers = paperSims.filter(p => p.similarity > 0.02).slice(0, 3);
          if (!Array.isArray(v.matched_papers)) v.matched_papers = [];
        }
      } else {
        (venueMatches || []).forEach(v => v.matched_papers = []);
      }
    } catch (errAttach) {
      console.warn('Failed to attach matched_papers:', errAttach);
      (venueMatches || []).forEach(v => v.matched_papers = []);
    }

    // For each matched venue that has a URL, attempt to fetch & cache a location (non-blocking, short timeouts)
    (async () => {
      for (const v of venueMatches.slice(0, Math.min(6, venueMatches.length))) {
        if (v && v.url) {
          try {
            await fetchAndCacheVenueLocation(v, false, jobId);
          } catch (e) { /* ignore per-venue failures */ }
        }
      }
    })();

    // synthesis with Ollama
    let synthesis = null;
    try {
      const top = (relatedWithSnippets || []).slice(0, Math.min(4, relatedWithSnippets.length));
      const promptParts = [
        "You are an expert research assistant. Compare the uploaded paper excerpt with the related works below.",
        "Give: (a) 2-3 lines of overlap/common contributions, (b) 2-3 gaps or limitations, (c) 2 quick follow-up research ideas.",
        "Uploaded paper excerpt (first 1200 chars):",
        llmPaperExcerpt.slice(0, 1200),
        "Related titles + snippets:",
        ...top.map((s, idx) => `(${idx+1}) ${s.title} - ${s.snippet.slice(0, 600)}`)
      ];
      const prompt = promptParts.join("\n\n");
      const out = await callOllama(prompt, OLLAMA_MODEL, 400, jobId);
      synthesis = String(out).slice(0, 2000);
      wsProgress(jobId, 'synthesis_done', { chars: synthesis.length });
    } catch (e) {
      wsProgress(jobId, 'synthesis_error', { error: String(e).slice(0,200) });
      synthesis = null;
    }

    const analysis = {
      status: "ok",
      job_id: jobId,
      query,
      related_count: relatedWithSnippets.length,
      ranked: relatedWithSnippets,
      tavily_raw_count: tavilyResults.length,
      synthesis,
      best_venue_matches: venueMatches,
      top_recommended_venue: topVenue,
      warnings: []
    };
    if (!TAVILY_API_KEY) analysis.warnings.push("TAVILY_API_KEY not set — tavily results unavailable.");

    const antidote = buildAntidoteRecord({
      paperMeta: { title: title || null, abstract: paperText.slice(0, 1000) || null, keywords: topKeywordsFromText(paperText, 12) },
      synthesis,
      ranked: relatedWithSnippets,
      venueMatches
    });

    // final broadcast: job complete
    wsProgress(jobId, 'job_done', { analysis_summary: { related: relatedWithSnippets.length, venues: venueMatches.length } });
    res.json({ analysis, antidote, job_id: jobId });
  } catch (err) {
    wsProgress(null, 'job_error', { error: String(err).slice(0,200) });
    console.error("analyze error:", err);
    res.status(500).json({ error: String(err), job_id: jobId });
  }
});

// ---------------- match-only ----------------
app.post('/api/venues/match', express.json({ limit: '10mb' }), (req, res) => {
  try {
    const { text, topN = 6 } = req.body;
    if (!text || String(text).trim().length < 40) return res.status(400).json({ error: 'Provide text (>=40 chars) to match venues.' });
    const matches = matchVenuesForPaper(String(text).slice(0, MAX_PAPER_CHARS_FOR_LLM), topN);
    res.json({ status: 'ok', matches });
  } catch (e) {
    res.status(500).json({ error: String(e) });
  }
});

// ---------------- update/save a venue (used by UI Save button) ----------------
app.post('/api/venues/update', express.json({ limit: '5mb' }), (req, res) => {
  try {
    const body = req.body || {};
    const id = body.id || body.acronym;
    if (!id) return res.status(400).json({ error: 'Missing venue id/acronym' });
    const idx = VENUES.findIndex(v => (v.id && String(v.id) === String(id)) || (v.acronym && String(v.acronym) === String(id)));
    const updatedFields = {};
    if (typeof body.impact_factor !== 'undefined') updatedFields.impact_factor = Number(body.impact_factor) || 0;
    if (typeof body.core_score !== 'undefined') updatedFields.core_score = Number(body.core_score) || 0;
    if (typeof body.url !== 'undefined') updatedFields.url = body.url || null;
    if (typeof body.location !== 'undefined') updatedFields.location = body.location || null;
    if (idx >= 0) {
      VENUES[idx] = { ...VENUES[idx], ...updatedFields };
      saveVenuesToFile(VENUES);
      wsBroadcast({ type: 'venue_saved', ts: Date.now(), venue: VENUES[idx] });
      return res.json({ status: 'ok', updated: VENUES[idx] });
    } else {
      const toAdd = { id, name: body.name || id, url: body.url || null, topics: body.topics || [], ...updatedFields };
      VENUES.push(toAdd);
      saveVenuesToFile(VENUES);
      wsBroadcast({ type: 'venue_added', ts: Date.now(), venue: toAdd });
      return res.json({ status: 'ok', added: toAdd });
    }
  } catch (e) {
    res.status(500).json({ error: String(e) });
  }
});

// ---------------- admin refresh CORE ----------------
app.post('/admin/venues/refresh', express.json({ limit: '10mb' }), async (req, res) => {
  const jobId = uuidv4();
  wsProgress(jobId, 'admin_refresh_requested');
  try {
    const pages = Number(req.body.pages || CORE_DEFAULT_PAGES);
    const enrich = (req.body.enrich !== undefined) ? Boolean(req.body.enrich) : true;
    const result = await refreshVenuesFromCore({ pages, enrich }, jobId);
    if (result.ok) return res.json({ status: 'ok', count: result.count, job_id: jobId });
    return res.status(500).json({ status: 'error', error: result.error, job_id: jobId });
  } catch (e) {
    wsProgress(jobId, 'admin_refresh_error', { error: String(e).slice(0,200) });
    res.status(500).json({ status: 'error', error: String(e) });
  }
});

app.get('/health', (req, res) => res.json({ status: "ok", venues: VENUES.length }));

// ---------------- start server & timeouts (defensive startup) ----------------
server.listen(PORT, async () => {
  console.log(`Paper analyzer listening on port ${PORT}`);
  console.log(`TAVILY: ${!!TAVILY_API_KEY}, OLLAMA_HTTP_URL: ${OLLAMA_HTTP_URL}, OLLAMA_MODEL: ${OLLAMA_MODEL}`);
  VENUES = loadVenuesFromFile();
  console.log('Loaded venues from file:', VENUES.length);

  // call refresh if the function exists (defensive)
  if (typeof refreshVenuesFromCore === 'function') {
    refreshVenuesFromCore({ pages: CORE_DEFAULT_PAGES, enrich: true }, null)
      .then(async () => {
        // Attempt fast location prefetch for first N venues (non-blocking)
        try {
          const toPrefetch = (VENUES || []).slice(0, LOCATION_PREFETCH_COUNT);
          for (const v of toPrefetch) {
            if (v && v.url && !v.location) {
              // don't await long: spawn but give small delay between fetches
              fetchAndCacheVenueLocation(v, false, null).catch(()=>{});
              await new Promise(rp => setTimeout(rp, 300));
            }
          }
        } catch (e) { /* ignore */ }
      })
      .catch(e => console.warn('startup venue refresh failed:', e));
  } else {
    console.warn('refreshVenuesFromCore not available at startup (skipping startup refresh).');
  }

  // schedule weekly refresh
  const ONE_DAY_MS = 24 * 3600 * 1000;
  setInterval(() => {
    console.log('Scheduled CORE refresh triggered');
    if (typeof refreshVenuesFromCore === 'function') {
      refreshVenuesFromCore({ pages: CORE_DEFAULT_PAGES, enrich: false }, null).catch(e => console.warn('scheduled refresh failed', e));
    }
  }, 7 * ONE_DAY_MS);

  await checkOllama();
});

// set server-level timeouts to avoid premature socket close
server.setTimeout(REQUEST_TIMEOUT_MS + 30 * 1000);
server.headersTimeout = Math.max(REQUEST_TIMEOUT_MS + 60 * 1000, 300000);
server.keepAliveTimeout = Math.max(REQUEST_TIMEOUT_MS + 30 * 1000, 120000);
