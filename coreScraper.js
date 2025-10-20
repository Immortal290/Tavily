// coreScraper.js (CommonJS)
// Usage: node coreScraper.js [pages]
// Example: node coreScraper.js 4
'use strict';

const fs = require('fs');
const path = require('path');
const fetch = require('node-fetch'); // v2
const cheerio = require('cheerio');

const OUT_FILE = path.join(__dirname, 'conference.json');
const CORE_BASE = 'https://portal.core.edu.au/conf-ranks/?search=&by=all&source=CORE2023&sort=atitle&page=';

/**
 * Normalize CORE rank label to a numeric score (0..1)
 */
function rankToScore(rank) {
  if (!rank) return 0.2;
  const r = String(rank).toUpperCase().trim();
  if (r.includes('A*')) return 1.0;
  if (r === 'A') return 0.9;
  if (r === 'B') return 0.7;
  if (r === 'C') return 0.5;
  if (r.includes('UNRANK')) return 0.1;
  return 0.3;
}

/**
 * Scrape a CORE listing page number (1-based).
 * Returns an array of { id, name, acronym, url, rank, impact_factor, core_score }
 */
async function scrapeCorePage(page = 1) {
  const url = `${CORE_BASE}${page}`;
  console.log(`Fetching CORE page ${page}: ${url}`);
  const r = await fetch(url, { headers: { 'User-Agent': 'researchnet-bot/1.0' }, timeout: 20000 });
  if (!r.ok) {
    throw new Error(`HTTP ${r.status} when fetching ${url}`);
  }
  const html = await r.text();
  const $ = cheerio.load(html);

  const items = [];

  // CORE table rows: try to robustly parse table rows
  $('table tr').each((i, tr) => {
    const tds = $(tr).find('td');
    if (!tds || tds.length === 0) return;

    const nameCell = $(tds[0]);
    const acronym = $(tds[1]).text().trim();
    const source = $(tds[2]).text().trim();
    const rank = $(tds[3]).text().trim();
    const note = $(tds[4]).text().trim();
    const dblp = $(tds[5]).text().trim();
    const avgRating = $(tds[6]).text().trim();

    const name = nameCell.text().trim();
    const link = nameCell.find('a').attr('href') || '';

    if (!name) return;

    const id = acronym || name.replace(/\s+/g, '_').replace(/[^A-Za-z0-9_]/g, '').slice(0, 60);

    items.push({
      id,
      name,
      acronym: acronym || '',
      url: link ? (link.startsWith('http') ? link : `https://portal.core.edu.au${link}`) : null,
      rank: rank || null,
      impact_factor: (avgRating && !isNaN(Number(avgRating))) ? Number(avgRating) : null,
      core_score: rankToScore(rank),
      source,
      note,
      dblp
    });
  });

  return items;
}

/**
 * Scrape multiple pages and write conference.json
 */
async function refresh(pages = 6, delayMs = 900) {
  console.log(`Starting CORE scrape for ${pages} page(s)...`);
  let all = [];
  for (let p = 1; p <= pages; p++) {
    try {
      const pageItems = await scrapeCorePage(p);
      console.log(`  -> page ${p} found ${pageItems.length} items`);
      all = all.concat(pageItems);
    } catch (err) {
      console.warn(`Warning: failed to scrape page ${p}: ${err.message}`);
    }
    // small delay to be polite
    if (p < pages) await new Promise(r => setTimeout(r, delayMs));
  }

  // de-duplicate by id (last wins)
  const map = new Map();
  all.forEach(it => {
    map.set(it.id || (it.name || '').slice(0,60), Object.assign(map.get(it.id) || {}, it));
  });
  const unique = Array.from(map.values());

  // write pretty JSON
  fs.writeFileSync(OUT_FILE, JSON.stringify(unique, null, 2), 'utf8');
  console.log(`Wrote ${unique.length} entries to ${OUT_FILE}`);
  return unique;
}

// Run as CLI
if (require.main === module) {
  const pagesArg = Number(process.argv[2]) || 6;
  refresh(pagesArg).catch(err => {
    console.error('Scrape failed:', err);
    process.exitCode = 1;
  });
}

module.exports = { scrapeCorePage, refresh };
