/**
 * News Logger + Breaking News Alert Service
 * 
 * Feature 1: Logs ALL headlines from News Hub to headlines.log
 * Feature 2: Detects high-impact headlines and posts to Discord #signals
 */

import WebSocket from 'ws';
import { appendFileSync, existsSync, renameSync, unlinkSync, readdirSync, mkdirSync } from 'fs';
import { readFileSync } from 'fs';
import { join, dirname } from 'path';

// ============================================================
// CONFIG
// ============================================================

const NEWS_HUB_URL = process.env.NEWS_HUB_URL || 'ws://localhost:3800';
const LOG_DIR = process.env.LOG_DIR || '/home/openclaw/news-hub/data';
const LOG_FILE = join(LOG_DIR, 'headlines.log');
const MAX_LOG_DAYS = 7;

const DISCORD_API = 'https://discord.com/api/v10';
const SIGNALS_CHANNEL = '1469991642084933733';

const RECONNECT_BASE_MS = 5000;
const RECONNECT_MAX_MS = 60000;
const DEDUP_COOLDOWN_MS = 30 * 60 * 1000; // 30 minutes

// ============================================================
// DISCORD
// ============================================================

function getDiscordToken(): string {
  try {
    const config = JSON.parse(readFileSync('/home/openclaw/.openclaw/openclaw.json', 'utf-8'));
    return config.channels?.discord?.token || process.env.DISCORD_BOT_TOKEN || '';
  } catch {
    return process.env.DISCORD_BOT_TOKEN || '';
  }
}

const DISCORD_TOKEN = getDiscordToken();

async function sendDiscord(channelId: string, content: string): Promise<void> {
  if (!DISCORD_TOKEN) { console.log('[DISCORD] No token'); return; }
  try {
    const res = await fetch(`${DISCORD_API}/channels/${channelId}/messages`, {
      method: 'POST',
      headers: { 'Authorization': `Bot ${DISCORD_TOKEN}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({ content: content.slice(0, 2000) }),
    });
    if (!res.ok) {
      console.log(`[DISCORD] Send failed: ${res.status} ${await res.text().catch(() => '')}`);
    }
  } catch (e: any) {
    console.log(`[DISCORD] Error: ${e.message}`);
  }
}

// ============================================================
// BREAKING NEWS KEYWORDS
// ============================================================

const BREAKING_KEYWORDS = [
  'breaking', 'crash', 'war', 'strike',
  'fed ', 'fed:', 'federal reserve',
  'rate cut', 'rate hike', 'interest rate',
  'earnings beat', 'earnings miss', 'earnings surprise',
  'ceo resign', 'ceo step', 'ceo fired', 'ceo ousted',
  'merger', 'acquisition', 'acquire', 'takeover', 'buyout',
  'halt', 'halted', 'trading halt',
  'sanctions', 'sanction',
  'export control', 'export ban',
  'bankruptcy', 'bankrupt', 'chapter 11', 'chapter 7',
  'default', 'debt crisis',
  'emergency', 'martial law', 'invasion',
  'tariff', 'trade war',
  'fda approv', 'fda reject',
  'recall', 'data breach', 'hack',
  'layoff', 'mass layoff', 'job cuts',
  'downgrade', 'upgrade',
  'short seller', 'short report',
  'sec charges', 'sec investigation', 'fraud',
  'flash crash', 'circuit breaker',
  'nuclear', 'missile', 'attack',
];

// ============================================================
// DEDUPLICATION
// ============================================================

// Map of normalized key -> last alert timestamp
const alertHistory = new Map<string, number>();

function normalizeForDedup(title: string): string {
  // Extract tickers and key nouns, lowercase
  return title.toLowerCase()
    .replace(/[^a-z0-9\s$]/g, '')
    .replace(/\s+/g, ' ')
    .trim()
    .split(' ')
    .filter(w => w.length > 3 || w.startsWith('$'))
    .slice(0, 5)
    .sort()
    .join('|');
}

function isDuplicate(title: string): boolean {
  const key = normalizeForDedup(title);
  if (!key) return false;
  const now = Date.now();
  const lastSeen = alertHistory.get(key);
  if (lastSeen && (now - lastSeen) < DEDUP_COOLDOWN_MS) return true;
  alertHistory.set(key, now);
  // Cleanup old entries
  if (alertHistory.size > 500) {
    for (const [k, t] of alertHistory) {
      if (now - t > DEDUP_COOLDOWN_MS) alertHistory.delete(k);
    }
  }
  return false;
}

// ============================================================
// HEADLINE DETECTION
// ============================================================

function isBreakingNews(title: string): string[] {
  const lower = title.toLowerCase();
  const matched: string[] = [];
  for (const kw of BREAKING_KEYWORDS) {
    if (lower.includes(kw)) matched.push(kw);
  }
  return matched;
}

// ============================================================
// LOG ROTATION
// ============================================================

let currentLogDate = '';

function getDateStr(): string {
  return new Date().toISOString().slice(0, 10); // YYYY-MM-DD
}

function rotateIfNeeded(): void {
  const today = getDateStr();
  if (currentLogDate && currentLogDate !== today) {
    // Rotate: rename current log to dated version
    const rotatedName = join(LOG_DIR, `headlines-${currentLogDate}.log`);
    try {
      if (existsSync(LOG_FILE)) {
        renameSync(LOG_FILE, rotatedName);
        console.log(`[LOG] Rotated to ${rotatedName}`);
      }
    } catch (e: any) {
      console.error(`[LOG] Rotation error: ${e.message}`);
    }
    // Cleanup old rotated files
    cleanupOldLogs();
  }
  currentLogDate = today;
}

function cleanupOldLogs(): void {
  try {
    const files = readdirSync(LOG_DIR).filter(f => f.match(/^headlines-\d{4}-\d{2}-\d{2}\.log$/));
    files.sort();
    while (files.length > MAX_LOG_DAYS) {
      const oldest = files.shift()!;
      unlinkSync(join(LOG_DIR, oldest));
      console.log(`[LOG] Deleted old log: ${oldest}`);
    }
  } catch (e: any) {
    console.error(`[LOG] Cleanup error: ${e.message}`);
  }
}

// ============================================================
// MESSAGE PARSING (same as trading-suite)
// ============================================================

interface ParsedNews {
  title: string;
  source: string;
  timestamp: number;
}

function parseHubMessage(raw: string): ParsedNews | null {
  try {
    const envelope = JSON.parse(raw);
    if (envelope.type === 'status') return null;

    const source = envelope.source || 'unknown';
    let title = '';

    try {
      const data = JSON.parse(envelope.data);
      title = data.title || data.body || data.text || '';
    } catch {
      title = envelope.data || '';
    }

    if (!title || typeof title !== 'string') return null;

    return {
      title: title.trim(),
      source,
      timestamp: envelope.timestamp || Date.now(),
    };
  } catch {
    return null;
  }
}

// ============================================================
// MAIN
// ============================================================

let ws: WebSocket | null = null;
let reconnectAttempts = 0;
let messageCount = 0;
let alertCount = 0;

function logHeadline(news: ParsedNews): void {
  rotateIfNeeded();
  const ts = new Date(news.timestamp).toISOString();
  const line = `[${ts}] [${news.source}] ${news.title}\n`;
  try {
    appendFileSync(LOG_FILE, line);
    messageCount++;
  } catch (e: any) {
    console.error(`[LOG] Write error: ${e.message}`);
  }
}

async function checkBreakingNews(news: ParsedNews): Promise<void> {
  const keywords = isBreakingNews(news.title);
  if (keywords.length === 0) return;
  if (isDuplicate(news.title)) {
    console.log(`[ALERT] Dedup skip: ${news.title.slice(0, 60)}...`);
    return;
  }

  alertCount++;
  const emoji = keywords.some(k => ['crash', 'war', 'invasion', 'attack', 'nuclear', 'missile'].includes(k)) ? '🚨' : '⚡';
  const msg = [
    `${emoji} **BREAKING NEWS**`,
    `> ${news.title}`,
    `📡 Source: ${news.source} | Keywords: \`${keywords.join(', ')}\``,
    `⏱️ <t:${Math.floor(news.timestamp / 1000)}:R>`,
  ].join('\n');

  console.log(`[ALERT] 🔔 ${news.title.slice(0, 80)}`);
  await sendDiscord(SIGNALS_CHANNEL, msg);
}

function connect(): void {
  console.log(`[WS] Connecting to ${NEWS_HUB_URL}...`);
  ws = new WebSocket(NEWS_HUB_URL);

  ws.on('open', () => {
    console.log('[WS] ✅ Connected to News Hub');
    reconnectAttempts = 0;
    ws!.send(JSON.stringify({ subscribe: 'all' }));
  });

  ws.on('message', (raw: Buffer) => {
    const news = parseHubMessage(raw.toString());
    if (!news) return;

    // Feature 1: Log everything
    logHeadline(news);

    // Feature 2: Check for breaking news
    checkBreakingNews(news).catch(e => console.error(`[ALERT] Error: ${e.message}`));

    // Periodic stats
    if (messageCount % 100 === 0) {
      console.log(`[STATS] 📊 Messages: ${messageCount} | Alerts: ${alertCount}`);
    }
  });

  ws.on('close', () => {
    console.log('[WS] Disconnected');
    scheduleReconnect();
  });

  ws.on('error', (err) => {
    console.error(`[WS] Error: ${err.message}`);
  });
}

function scheduleReconnect(): void {
  const delay = Math.min(RECONNECT_BASE_MS * Math.pow(2, reconnectAttempts++), RECONNECT_MAX_MS);
  console.log(`[WS] Reconnecting in ${delay / 1000}s...`);
  setTimeout(connect, delay);
}

// ============================================================
// STARTUP
// ============================================================

console.log('═══════════════════════════════════════');
console.log('  📰 NEWS LOGGER v1.0');
console.log('═══════════════════════════════════════');
console.log(`  News Hub: ${NEWS_HUB_URL}`);
console.log(`  Log file: ${LOG_FILE}`);
console.log(`  Discord:  ${DISCORD_TOKEN ? '✅ Token loaded' : '❌ No token'}`);
console.log(`  Alerts:   #signals (${SIGNALS_CHANNEL})`);
console.log('═══════════════════════════════════════');

// Ensure log dir exists
mkdirSync(LOG_DIR, { recursive: true });

// Init date tracking
currentLogDate = getDateStr();

// Connect
connect();

// Stats every 5 min
setInterval(() => {
  console.log(`[STATS] 📊 Messages: ${messageCount} | Alerts: ${alertCount} | Dedup cache: ${alertHistory.size}`);
}, 5 * 60 * 1000);

// Graceful shutdown
process.on('SIGTERM', () => { console.log('[EXIT] SIGTERM'); ws?.close(); process.exit(0); });
process.on('SIGINT', () => { console.log('[EXIT] SIGINT'); ws?.close(); process.exit(0); });
