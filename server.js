require('dotenv').config();
const express = require('express');
const axios = require('axios');
const fs = require('fs');
const path = require('path');

const TOKEN = process.env.HUBSPOT_PRIVATE_APP_TOKEN;
if (!TOKEN) { console.error('HUBSPOT_PRIVATE_APP_TOKEN is required'); process.exit(1); }

const api = axios.create({
  baseURL: 'https://api.hubapi.com',
  headers: { Authorization: `Bearer ${TOKEN}`, 'Content-Type': 'application/json' },
});
const sleep = (ms) => new Promise(r => setTimeout(r, ms));
const app = express();
// 5mb limit: Instantly reply webhooks include full thread history and were
// 413-rejected at the default 100kb, silently dropping interested-lead events.
app.use(express.json({ limit: '5mb' }));
const PORT = process.env.PORT || 3000;

// ══════════════════════════════════════════
// TASK STORAGE (file-based, JSON)
// ══════════════════════════════════════════
const TASKS_DIR = path.join(__dirname, 'data');
const TASKS_FILE = path.join(TASKS_DIR, 'tasks.json');

function ensureTasksFile() {
  if (!fs.existsSync(TASKS_DIR)) fs.mkdirSync(TASKS_DIR, { recursive: true });
  if (!fs.existsSync(TASKS_FILE)) fs.writeFileSync(TASKS_FILE, '{}');
}
function readTasks() { ensureTasksFile(); try { return JSON.parse(fs.readFileSync(TASKS_FILE, 'utf8')); } catch { return {}; } }
function writeTasks(all) { ensureTasksFile(); fs.writeFileSync(TASKS_FILE, JSON.stringify(all, null, 2)); }
function getTodayMelbourne() { return new Date().toLocaleDateString('en-CA', { timeZone: 'Australia/Melbourne' }); }

const RANGES = ['today', '7d', '14d', '30d', '90d', 'mtd', 'qtd', 'ytd'];
const RANGE_LABELS = { 'today': 'Today', '7d': 'Last 7 days', '14d': 'Last 14 days', '30d': 'Last 30 days', '90d': 'Last 90 days', 'mtd': 'Month to date', 'qtd': 'Quarter to date', 'ytd': 'Year to date' };
const RANGE_SHORT = { 'today': 'Today', '7d': '7d', '14d': '14d', '30d': '30d', '90d': '90d', 'mtd': 'MTD', 'qtd': 'QTD', 'ytd': 'YTD' };

function getRangeWindow(dateStr, range) {
  const end = new Date(dateStr + 'T00:00:00');
  let start;
  if (range === 'today') { start = new Date(end); }
  else if (range === '7d') { start = new Date(end); start.setDate(end.getDate() - 6); }
  else if (range === '14d') { start = new Date(end); start.setDate(end.getDate() - 13); }
  else if (range === '30d') { start = new Date(end); start.setDate(end.getDate() - 29); }
  else if (range === '90d') { start = new Date(end); start.setDate(end.getDate() - 89); }
  else if (range === 'mtd') { start = new Date(end.getFullYear(), end.getMonth(), 1); }
  else if (range === 'qtd') { start = new Date(end.getFullYear(), Math.floor(end.getMonth() / 3) * 3, 1); }
  else if (range === 'ytd') { start = new Date(end.getFullYear(), 0, 1); }
  else { start = new Date(end); }
  const startStr = start.toISOString().split('T')[0];
  const endStr = end.toISOString().split('T')[0];
  const days = Math.round((end - start) / 86400000) + 1;
  return { startStr, endStr, days, label: RANGE_LABELS[range] || RANGE_LABELS['7d'] };
}
function getTasksForDate(dateStr) { return readTasks()[dateStr] || []; }
function saveTasksForDate(dateStr, tasks) {
  const all = readTasks(); all[dateStr] = tasks;
  const cutoff = new Date(Date.now() - 30 * 86400000).toISOString().split('T')[0];
  for (const key of Object.keys(all)) { if (key < cutoff) delete all[key]; }
  writeTasks(all);
}
function generateTaskId() { return Date.now().toString(36) + Math.random().toString(36).slice(2, 7); }

// ══════════════════════════════════════════
// CONFIGURATION
// ══════════════════════════════════════════
const HUBSPOT_PORTAL = '244038625';
const CACHE_TTL = 5 * 60 * 1000;

const PLAN_PRICING = { founder_59: 59, monthly_99: 99, annual_950: 79, free: 0, default: 59 };

const STAGES = [
  { id: 'appointmentscheduled', label: 'Attempting Contact', weight: 0.05 },
  { id: 'presentationscheduled', label: 'Discovery', weight: 0.15 },
  { id: '2843565802', label: 'Demo Booked', weight: 0.35 },
  { id: '2851995329', label: 'Demo Complete', weight: 0.60 },
  { id: '2054317800', label: 'Pause', weight: 0.10 },
  { id: '2845034230', label: 'Nurture', weight: 0.10 },
  { id: 'closedlost', label: 'Closed Lost', weight: 0.00 },
  { id: 'decisionmakerboughtin', label: 'Closed Won', weight: 1.00 },
];

const MONTHLY_COSTS = { 'Cold Email': 1000, 'Sales Team': 4000, 'HubSpot': 50, 'Aircall': 100, 'Paid Ads': 1500, 'LinkedIn Automation': 100 };

const ACTIVE_REPS = ['Lucas Gibson', 'Krishna Pryor'];
const REP_TARGETS = {
  'Lucas Gibson': { uniqueCalls: 100, callHours: 5 },
  'Krishna Pryor': { uniqueCalls: 100, callHours: 5 },
};
const COMMISSION_PER_CLOSE = 100;

// ── Instantly Config ──
const INSTANTLY_KEY = process.env.INSTANTLY_API_KEY || '';
const instantlyApi = axios.create({
  baseURL: 'https://api.instantly.ai/api/v2',
  headers: { Authorization: `Bearer ${INSTANTLY_KEY}`, 'Content-Type': 'application/json' },
});

// ══════════════════════════════════════════
// CACHE
// ══════════════════════════════════════════
let cache = { data: null, time: 0, loading: false, lastError: null, lastSuccess: 0 };

// ══════════════════════════════════════════
// HUBSPOT API HELPERS
// ══════════════════════════════════════════
async function withRetry(fn, retries = 3) {
  for (let i = 0; i < retries; i++) {
    try { return await fn(); }
    catch (err) {
      if (err.response?.status === 429 && i < retries - 1) { await sleep((i + 1) * 1500); continue; }
      throw err;
    }
  }
}

async function countContacts(filterGroups) {
  return withRetry(async () => {
    const { data } = await api.post('/crm/v3/objects/contacts/search', { filterGroups, limit: 1 });
    return data.total;
  });
}

async function countByStatus(status) {
  return countContacts([{ filters: [{ propertyName: 'user_status', operator: 'EQ', value: status }] }]);
}

async function countNoStatus() {
  return countContacts([{ filters: [{ propertyName: 'user_status', operator: 'NOT_HAS_PROPERTY' }] }]);
}

async function fetchOwners() {
  try {
    const { data } = await api.get('/crm/v3/owners', { params: { limit: 100 } });
    const map = {};
    for (const o of data.results) map[o.id] = `${o.firstName || ''} ${o.lastName || ''}`.trim() || o.email;
    return map;
  } catch { return {}; }
}

async function fetchAllDeals() {
  const deals = [];
  let after;
  while (true) {
    const params = {
      limit: 100,
      properties: 'dealname,dealstage,pipeline,amount,expected_mrr,deal_source,hubspot_owner_id,closedate,createdate,hs_lastmodifieddate,hs_v2_date_entered_decisionmakerboughtin,hs_v2_date_entered_appointmentscheduled,hs_v2_date_entered_presentationscheduled,hs_v2_date_entered_2843565802,hs_v2_date_entered_2851995329,hs_v2_date_entered_closedlost',
      associations: 'contacts',
    };
    if (after) params.after = after;
    const { data } = await api.get('/crm/v3/objects/deals', { params });
    deals.push(...data.results);
    if (!data.paging?.next?.after) break;
    after = data.paging.next.after;
    await sleep(200);
  }
  return deals;
}

async function fetchContactEmails(contactIds) {
  const emailMap = {};
  const analyticsSourceMap = {};
  const channelMap = {};
  for (let i = 0; i < contactIds.length; i += 100) {
    const batch = contactIds.slice(i, i + 100);
    try {
      const { data } = await withRetry(() => api.post('/crm/v3/objects/contacts/batch/read', {
        inputs: batch.map(id => ({ id })),
        properties: ['email', 'hs_analytics_source', 'hs_analytics_source_data_1', 'original_source_channel', 'latest_source_channel', 'sammy_utm_source', 'sammy_utm_medium', 'sammy_utm_campaign'],
      }));
      for (const c of data.results) {
        if (c.properties.email) emailMap[c.id] = c.properties.email.toLowerCase();
        if (c.properties.hs_analytics_source) analyticsSourceMap[c.id] = {
          source: c.properties.hs_analytics_source,
          sourceData: c.properties.hs_analytics_source_data_1 || '',
        };
        if (c.properties.original_source_channel || c.properties.latest_source_channel || c.properties.sammy_utm_medium) {
          channelMap[c.id] = {
            original: c.properties.original_source_channel || null,
            latest: c.properties.latest_source_channel || null,
            utm: c.properties.sammy_utm_medium ? {
              source: c.properties.sammy_utm_source,
              medium: c.properties.sammy_utm_medium,
              campaign: c.properties.sammy_utm_campaign,
            } : null,
          };
        }
      }
    } catch (err) {
      console.error('[fetch] Contact batch read failed:', err.response?.data?.message || err.message);
    }
    if (i + 100 < contactIds.length) await sleep(300);
  }
  return { emailMap, analyticsSourceMap, channelMap };
}

async function fetchPaidCustomers() {
  const results = []; let after;
  while (true) {
    const body = {
      filterGroups: [{ filters: [{ propertyName: 'user_status', operator: 'EQ', value: 'paid_customer' }] }],
      properties: ['sammy_pricing_plan', 'sammy_subscription_tier', 'createdate', 'firstname', 'lastname', 'email'],
      limit: 100,
    };
    if (after) body.after = after;
    const { data } = await withRetry(() => api.post('/crm/v3/objects/contacts/search', body));
    results.push(...data.results);
    if (!data.paging?.next?.after) break;
    after = data.paging.next.after;
    await sleep(300);
  }
  return results;
}

async function fetchActiveTrials() {
  const results = []; let after;
  while (true) {
    const body = {
      filterGroups: [{ filters: [{ propertyName: 'user_status', operator: 'EQ', value: 'active_trial' }] }],
      properties: ['firstname', 'lastname', 'email', 'sammy_trial_end_date', 'sammy_trial_start_date', 'createdate'],
      limit: 100,
    };
    if (after) body.after = after;
    const { data } = await withRetry(() => api.post('/crm/v3/objects/contacts/search', body));
    results.push(...data.results);
    if (!data.paging?.next?.after) break;
    after = data.paging.next.after;
    await sleep(300);
  }
  return results;
}

async function fetchChurnedCustomers() {
  const results = []; let after;
  while (true) {
    const body = {
      filterGroups: [{ filters: [{ propertyName: 'user_status', operator: 'EQ', value: 'churned' }] }],
      properties: ['sammy_pricing_plan', 'sammy_subscription_tier', 'createdate', 'firstname', 'lastname', 'hs_lastmodifieddate'],
      limit: 100,
    };
    if (after) body.after = after;
    const { data } = await withRetry(() => api.post('/crm/v3/objects/contacts/search', body));
    results.push(...data.results);
    if (!data.paging?.next?.after) break;
    after = data.paging.next.after;
    await sleep(300);
  }
  return results;
}

async function fetchEngagements(objectType, daysBack = 30, extraProperties = []) {
  const since = new Date(Date.now() - daysBack * 86400000).toISOString().split('T')[0];
  const results = [];
  let after;
  try {
    while (true) {
      const body = {
        filterGroups: [{ filters: [{ propertyName: 'hs_createdate', operator: 'GTE', value: since }] }],
        properties: ['hs_createdate', 'hubspot_owner_id', ...extraProperties],
        limit: 100,
      };
      if (after) body.after = after;
      const { data } = await withRetry(() => api.post(`/crm/v3/objects/${objectType}/search`, body));
      results.push(...data.results);
      if (!data.paging?.next?.after) break;
      after = data.paging.next.after;
      await sleep(200);
    }
  } catch (err) {
    if (err.response?.status === 403 || err.response?.status === 400) return null;
    throw err;
  }
  return results;
}

// ══════════════════════════════════════════
// INSTANTLY API HELPERS
// ══════════════════════════════════════════
async function fetchInstantlyCampaigns() {
  try {
    const { data } = await instantlyApi.get('/campaigns', { params: { limit: 100 } });
    return data.items || [];
  } catch (err) {
    console.error('[instantly] Campaign fetch failed:', err.response?.status, err.message);
    return [];
  }
}

async function fetchInstantlyAccounts() {
  try {
    const { data } = await instantlyApi.get('/accounts', { params: { limit: 100 } });
    return data.items || [];
  } catch (err) {
    console.error('[instantly] Accounts fetch failed:', err.message);
    return [];
  }
}

// ══════════════════════════════════════════
// DATA FETCHING ORCHESTRATOR
// ══════════════════════════════════════════
async function fetchAllData() {
  console.log('[fetch] Starting data fetch...');
  const t0 = Date.now();

  const instantlyPromise = Promise.all([fetchInstantlyCampaigns(), fetchInstantlyAccounts()]);

  const owners = await fetchOwners();
  const deals = await fetchAllDeals();

  const contactIds = new Set();
  for (const d of deals) {
    const assoc = d.associations?.contacts?.results;
    if (assoc) for (const c of assoc) contactIds.add(c.id);
  }
  const { emailMap: contactEmails, analyticsSourceMap: contactAnalyticsSources, channelMap: contactChannels } = await fetchContactEmails([...contactIds]);

  const dealEmailMap = {}, dealContactIdMap = {};
  for (const d of deals) {
    const assoc = d.associations?.contacts?.results;
    if (assoc) for (const c of assoc) {
      if (contactEmails[c.id]) { dealEmailMap[d.id] = contactEmails[c.id]; dealContactIdMap[d.id] = c.id; break; }
    }
  }

  await sleep(500);
  const [noStatus, incomplete, activeTrial] = await Promise.all([countNoStatus(), countByStatus('incomplete_onboarding'), countByStatus('active_trial')]);
  await sleep(500);
  const [paid, expired, churned] = await Promise.all([countByStatus('paid_customer'), countByStatus('trial_expired'), countByStatus('churned')]);
  await sleep(500);

  const paidCustomers = await fetchPaidCustomers();
  const churnedCustomers = await fetchChurnedCustomers();
  const activeTrials = await fetchActiveTrials();
  await sleep(500);

  const [calls, meetings, notes] = await Promise.all([
    fetchEngagements('calls', 30, ['hs_call_duration', 'hs_call_to_number']),
    fetchEngagements('meetings'), fetchEngagements('notes'),
  ]);

  const [instantlyCampaigns, instantlyAccounts] = await instantlyPromise;

  console.log(`[fetch] Done in ${((Date.now() - t0) / 1000).toFixed(1)}s — ${deals.length} deals, ${paid} paid, ${instantlyCampaigns.length} campaigns`);

  return {
    owners, deals, dealEmailMap, dealContactIdMap, contactAnalyticsSources, contactChannels,
    funnel: { noStatus, incomplete, activeTrial, paid, expired, churned },
    paidCustomers, churnedCustomers, activeTrials,
    activity: { calls: calls || [], meetings: meetings || [], notes: notes || [] },
    instantly: { campaigns: instantlyCampaigns, accounts: instantlyAccounts },
  };
}

// ══════════════════════════════════════════
// METRICS COMPUTATION
// ══════════════════════════════════════════

function computeMRR(paidCustomers) {
  let total = 0;
  const breakdown = { founder_59: 0, monthly_99: 0, annual_950: 0, free: 0, unknown: 0 };
  for (const c of paidCustomers) {
    const plan = c.properties.sammy_pricing_plan || 'unknown';
    const rate = PLAN_PRICING[plan] || PLAN_PRICING.default;
    total += rate;
    if (breakdown[plan] !== undefined) breakdown[plan]++;
    else breakdown.unknown++;
  }
  return { total, breakdown, count: paidCustomers.length };
}

function computeChurn(churnedCustomers) {
  const thirtyDaysAgo = new Date(Date.now() - 30 * 86400000);
  let churnMRR = 0, churnCount = 0;
  for (const c of churnedCustomers) {
    const modDate = new Date(c.properties.hs_lastmodifieddate);
    if (isNaN(modDate) || modDate < thirtyDaysAgo) continue;
    const plan = c.properties.sammy_pricing_plan || 'unknown';
    churnMRR += PLAN_PRICING[plan] || PLAN_PRICING.default;
    churnCount++;
  }
  return { churnMRR, churnCount, totalChurned: churnedCustomers.length };
}

function computePipeline(deals, owners) {
  const pipeline = {};
  for (const s of STAGES) {
    pipeline[s.id] = { label: s.label, weight: s.weight, count: 0, value: 0, deals: [] };
  }
  for (const d of deals) {
    const stage = d.properties.dealstage;
    if (!pipeline[stage]) continue;
    const val = parseFloat(d.properties.amount) || parseFloat(d.properties.expected_mrr) || 0;
    const ownerName = owners[d.properties.hubspot_owner_id] || 'Unassigned';
    const daysSinceMod = Math.round((Date.now() - new Date(d.properties.hs_lastmodifieddate)) / 86400000);
    pipeline[stage].count++;
    pipeline[stage].value += val;
    pipeline[stage].deals.push({
      id: d.id,
      name: d.properties.dealname,
      value: val,
      owner: ownerName,
      daysSinceMod,
      stage: d.properties.dealstage,
      stageLabel: pipeline[stage].label,
      createdate: d.properties.createdate,
      closedate: d.properties.closedate,
    });
  }
  return pipeline;
}

function computeWeightedForecast(pipeline) {
  let weighted = 0;
  for (const stageId of Object.keys(pipeline)) {
    const s = pipeline[stageId];
    weighted += s.value * s.weight;
  }
  return weighted;
}

function computeRepStats(deals, owners, activity) {
  const reps = {};
  for (const name of ACTIVE_REPS) {
    reps[name] = {
      totalDeals: 0, wonDeals: 0, lostDeals: 0, openDeals: 0,
      wonValue: 0, pipelineValue: 0, deals: [],
    };
  }

  // Build reverse owner map: name -> id(s)
  const ownerNameToIds = {};
  for (const [id, name] of Object.entries(owners)) {
    if (!ownerNameToIds[name]) ownerNameToIds[name] = [];
    ownerNameToIds[name].push(id);
  }

  for (const d of deals) {
    const ownerId = d.properties.hubspot_owner_id;
    const ownerName = owners[ownerId];
    if (!ownerName || !reps[ownerName]) continue;

    const rep = reps[ownerName];
    const stage = d.properties.dealstage;
    const val = parseFloat(d.properties.amount) || parseFloat(d.properties.expected_mrr) || 0;

    rep.totalDeals++;
    if (stage === 'decisionmakerboughtin') {
      rep.wonDeals++;
      rep.wonValue += val;
    } else if (stage === 'closedlost') {
      rep.lostDeals++;
    } else {
      rep.openDeals++;
      rep.pipelineValue += val;
    }
    rep.deals.push({
      id: d.id, name: d.properties.dealname, stage, value: val,
      lastModified: d.properties.hs_lastmodifieddate,
    });
  }

  // Add call stats from activity
  if (activity.calls) {
    for (const name of ACTIVE_REPS) {
      const ids = ownerNameToIds[name] || [];
      const repCalls = activity.calls.filter(c => ids.includes(c.properties.hubspot_owner_id));
      const uniqueNumbers = new Set();
      let totalDurationMs = 0;
      for (const c of repCalls) {
        if (c.properties.hs_call_to_number) uniqueNumbers.add(c.properties.hs_call_to_number);
        totalDurationMs += parseInt(c.properties.hs_call_duration) || 0;
      }
      reps[name].totalCalls30d = repCalls.length;
      reps[name].uniqueNumbers30d = uniqueNumbers.size;
      reps[name].talkTime30d = Math.round(totalDurationMs / 1000);
    }
  }

  return reps;
}

function computeDayMetrics(dateStr, range, activity, deals, owners) {
  const result = {};
  const ownerNameToIds = {};
  for (const [id, name] of Object.entries(owners)) {
    if (!ownerNameToIds[name]) ownerNameToIds[name] = [];
    ownerNameToIds[name].push(id);
  }

  const win = getRangeWindow(dateStr, range);
  const yearStr = dateStr.slice(0, 4);

  for (const repName of ACTIVE_REPS) {
    const ids = ownerNameToIds[repName] || [];
    const rangeCalls = (activity.calls || []).filter(c => {
      if (!ids.includes(c.properties.hubspot_owner_id)) return false;
      const cd = c.properties.hs_createdate;
      if (!cd) return false;
      const melbDate = new Date(cd).toLocaleDateString('en-CA', { timeZone: 'Australia/Melbourne' });
      return melbDate >= win.startStr && melbDate <= win.endStr;
    });

    const uniqueNumbers = new Set();
    let talkMs = 0;
    for (const c of rangeCalls) {
      if (c.properties.hs_call_to_number) uniqueNumbers.add(c.properties.hs_call_to_number);
      talkMs += parseInt(c.properties.hs_call_duration) || 0;
    }
    const talkSec = Math.round(talkMs / 1000);

    const rangeDemos = deals.filter(deal => {
      if (!ids.includes(deal.properties.hubspot_owner_id)) return false;
      const entered = deal.properties.hs_v2_date_entered_2843565802;
      if (!entered) return false;
      const enteredDate = entered.split('T')[0];
      return enteredDate >= win.startStr && enteredDate <= win.endStr;
    }).length;

    const rangeClosesArr = deals.filter(deal => {
      if (!ids.includes(deal.properties.hubspot_owner_id)) return false;
      if (deal.properties.dealstage !== 'decisionmakerboughtin') return false;
      const wonDate = deal.properties.hs_v2_date_entered_decisionmakerboughtin;
      if (!wonDate) return false;
      const wd = wonDate.split('T')[0];
      return wd >= win.startStr && wd <= win.endStr;
    });
    const rangeCloses = rangeClosesArr.length;
    const rangeCloseValue = rangeClosesArr.reduce((s, deal) =>
      s + (parseFloat(deal.properties.amount) || parseFloat(deal.properties.expected_mrr) || 0), 0);

    const ytdCloses = deals.filter(deal => {
      if (!ids.includes(deal.properties.hubspot_owner_id)) return false;
      if (deal.properties.dealstage !== 'decisionmakerboughtin') return false;
      const wonDate = deal.properties.hs_v2_date_entered_decisionmakerboughtin;
      return wonDate && wonDate.startsWith(yearStr);
    });

    const target = REP_TARGETS[repName] || {};
    const dailyDialTarget = target.uniqueCalls || 100;
    const dailyTalkTarget = target.callHours || 5;
    const scaledDialTarget = dailyDialTarget * win.days;
    const scaledTalkTarget = dailyTalkTarget * win.days;

    result[repName] = {
      dials: rangeCalls.length,
      uniqueDials: uniqueNumbers.size,
      talkTimeSec: talkSec,
      talkTimeMin: Math.round(talkSec / 60),
      talkTimeHrs: (talkSec / 3600).toFixed(1),
      dialTarget: scaledDialTarget,
      talkTarget: scaledTalkTarget,
      dialPct: Math.min(100, Math.round((uniqueNumbers.size / scaledDialTarget) * 100)),
      talkPct: Math.min(100, Math.round(((talkSec / 3600) / scaledTalkTarget) * 100)),
      demos: rangeDemos,
      closes: rangeCloses,
      closeValue: rangeCloseValue,
      commission: rangeCloses * COMMISSION_PER_CLOSE,
      commissionYTD: ytdCloses.length * COMMISSION_PER_CLOSE,
      rangeLabel: win.label,
      rangeShort: RANGE_SHORT[range] || range,
      rangeDays: win.days,
    };
  }
  return result;
}

// 7-channel attribution model. Priority: contact original_source_channel > deal_source > hs_analytics_source.
function computeChannelROI(deals, dealContactIdMap, contactAnalyticsSources, contactChannels, owners) {
  const channels = {
    cold_call:           { label: 'Cold Call',           deals: 0, won: 0, revenue: 0, cost: (MONTHLY_COSTS['Sales Team'] || 0) + (MONTHLY_COSTS['Aircall'] || 0) },
    cold_email:          { label: 'Cold Email',          deals: 0, won: 0, revenue: 0, cost: MONTHLY_COSTS['Cold Email'] || 0 },
    linkedin_automation: { label: 'LinkedIn Automation', deals: 0, won: 0, revenue: 0, cost: MONTHLY_COSTS['LinkedIn Automation'] || 0 },
    paid_ads:            { label: 'Paid Ads',            deals: 0, won: 0, revenue: 0, cost: MONTHLY_COSTS['Paid Ads'] || 0 },
    organic_inbound:     { label: 'Organic Inbound',     deals: 0, won: 0, revenue: 0, cost: 0 },
    user_generated:      { label: 'User Generated',      deals: 0, won: 0, revenue: 0, cost: 0 },
    referral:            { label: 'Referral',            deals: 0, won: 0, revenue: 0, cost: 0 },
    unknown:             { label: 'Unknown',             deals: 0, won: 0, revenue: 0, cost: 0 },
  };

  // Map legacy deal_source values into the 7-channel taxonomy
  const mapDealSource = (v) => {
    if (!v) return null;
    if (v === 'inbound_signup') return 'organic_inbound';
    return v;
  };
  const mapAnalyticsSource = (src) => {
    if (!src) return null;
    if (src === 'PAID_SOCIAL' || src === 'PAID_SEARCH') return 'paid_ads';
    if (src === 'REFERRALS') return 'referral';
    if (src === 'EMAIL_MARKETING') return 'cold_email';
    if (src === 'ORGANIC_SEARCH' || src === 'DIRECT_TRAFFIC' || src === 'SOCIAL_MEDIA') return 'organic_inbound';
    if (src === 'OFFLINE_SOURCES' || src === 'OFFLINE') return null; // too noisy to trust
    return null;
  };

  // Local UTM-to-channel helper (mirrors deriveChannelFromUTM in the webhook section)
  const channelFromUtm = (utm) => {
    if (!utm || !utm.medium) return null;
    const m = String(utm.medium).toLowerCase();
    const s = String(utm.source || '').toLowerCase();
    if (m === 'email') return 'cold_email';
    if (['cpc', 'cpm', 'ppc', 'paid'].includes(m)) return 'paid_ads';
    if (m === 'social' && ['facebook', 'meta', 'instagram', 'google', 'linkedin_ads', 'tiktok'].includes(s)) return 'paid_ads';
    if (s === 'linkedin' && m !== 'social') return 'linkedin_automation';
    if (m === 'organic') return 'organic_inbound';
    if (m === 'referral') return 'referral';
    return null;
  };

  for (const d of deals) {
    const contactId = dealContactIdMap[d.id];
    let channel = null;

    // 1. Contact's original_source_channel — set by backfill + webhooks. Highest trust.
    if (contactId && contactChannels && contactChannels[contactId]?.original) {
      channel = contactChannels[contactId].original;
    }
    // 2. Sammy UTM data pushed by Accounts Sync (when present)
    if (!channel && contactId && contactChannels?.[contactId]?.utm) {
      channel = channelFromUtm(contactChannels[contactId].utm);
    }
    // 3. Deal's deal_source — for deals manually classified by reps
    if (!channel) channel = mapDealSource(d.properties.deal_source);
    // 4. Contact's analytics source — final fallback
    if (!channel && contactId && contactAnalyticsSources[contactId]) {
      channel = mapAnalyticsSource(contactAnalyticsSources[contactId].source);
    }

    if (!channel || !channels[channel]) channel = 'unknown';
    channels[channel].deals++;
    const val = parseFloat(d.properties.amount) || parseFloat(d.properties.expected_mrr) || 0;
    if (d.properties.dealstage === 'decisionmakerboughtin') {
      channels[channel].won++;
      channels[channel].revenue += val;
    }
  }

  for (const ch of Object.values(channels)) {
    ch.roi = ch.cost > 0 ? ((ch.revenue - ch.cost) / ch.cost * 100).toFixed(0) : 'N/A';
    ch.winRate = ch.deals > 0 ? ((ch.won / ch.deals) * 100).toFixed(0) : '0';
  }

  return channels;
}

function computePnL(mrr, churnData) {
  const totalCosts = Object.values(MONTHLY_COSTS).reduce((s, v) => s + v, 0);
  const netMRR = mrr.total - churnData.churnMRR;
  return {
    revenue: mrr.total,
    costs: totalCosts,
    costBreakdown: MONTHLY_COSTS,
    profit: mrr.total - totalCosts,
    margin: mrr.total > 0 ? ((mrr.total - totalCosts) / mrr.total * 100).toFixed(0) : '0',
    netMRR,
    churnMRR: churnData.churnMRR,
  };
}

function computeInstantlyMetrics(instantly) {
  const campaigns = instantly.campaigns || [];
  const accounts = instantly.accounts || [];
  const activeCampaigns = campaigns.filter(c => c.status === 'active' || c.status === 1).length;
  return {
    totalCampaigns: campaigns.length,
    activeCampaigns,
    pausedCampaigns: campaigns.length - activeCampaigns,
    sendingAccounts: accounts.length,
    campaigns: campaigns.map(c => ({
      id: c.id,
      name: c.name,
      status: c.status,
    })),
  };
}

function computeMetrics(raw) {
  const { owners, deals, dealEmailMap, dealContactIdMap, contactAnalyticsSources, contactChannels,
    funnel, paidCustomers, churnedCustomers, activeTrials, activity, instantly } = raw;

  const mrr = computeMRR(paidCustomers);
  const churn = computeChurn(churnedCustomers);
  const pipeline = computePipeline(deals, owners);
  const forecast = computeWeightedForecast(pipeline);
  const repStats = computeRepStats(deals, owners, activity);
  const today = getTodayMelbourne();
  const dayMetricsByRange = {};
  for (const r of RANGES) {
    dayMetricsByRange[r] = computeDayMetrics(today, r, activity, deals, owners);
  }
  const dayMetrics = dayMetricsByRange['today'];
  const channels = computeChannelROI(deals, dealContactIdMap, contactAnalyticsSources, contactChannels, owners);
  const pnl = computePnL(mrr, churn);
  const instantlyMetrics = computeInstantlyMetrics(instantly);

  // Win rate
  const wonCount = deals.filter(d => d.properties.dealstage === 'decisionmakerboughtin').length;
  const lostCount = deals.filter(d => d.properties.dealstage === 'closedlost').length;
  const closedTotal = wonCount + lostCount;
  const winRate = closedTotal > 0 ? ((wonCount / closedTotal) * 100).toFixed(0) : '0';

  // LTV:CAC
  const avgMRRPerCustomer = mrr.count > 0 ? mrr.total / mrr.count : 0;
  const avgLifetimeMonths = 12; // assumed
  const ltv = avgMRRPerCustomer * avgLifetimeMonths;
  const totalCosts = Object.values(MONTHLY_COSTS).reduce((s, v) => s + v, 0);
  const dealsCreatedLast30 = deals.filter(d => {
    const cd = new Date(d.properties.createdate);
    return (Date.now() - cd) / 86400000 <= 30;
  }).length;
  const cac = dealsCreatedLast30 > 0 ? totalCosts / dealsCreatedLast30 : totalCosts;
  const ltvCac = cac > 0 ? (ltv / cac).toFixed(1) : 'N/A';

  // Strategic insights
  const insights = [];
  if (mrr.total > 0) {
    insights.push(`MRR is $${mrr.total.toLocaleString()} across ${mrr.count} customers.`);
  }
  if (churn.churnCount > 0) {
    insights.push(`${churn.churnCount} customer(s) churned in the last 30 days ($${churn.churnMRR} MRR lost).`);
  }
  if (parseInt(winRate) > 30) {
    insights.push(`Win rate at ${winRate}% is healthy.`);
  } else if (parseInt(winRate) > 0) {
    insights.push(`Win rate at ${winRate}% — review loss reasons to improve.`);
  }
  const staleDeals = deals.filter(d => {
    if (['closedlost', 'decisionmakerboughtin'].includes(d.properties.dealstage)) return false;
    return (Date.now() - new Date(d.properties.hs_lastmodifieddate)) / 86400000 > 14;
  });
  if (staleDeals.length > 0) {
    insights.push(`${staleDeals.length} deal(s) stale for 14+ days — need attention.`);
  }
  if (pnl.profit > 0) {
    insights.push(`Monthly P&L is positive: $${pnl.profit.toLocaleString()} profit (${pnl.margin}% margin).`);
  } else {
    insights.push(`Monthly P&L is negative: -$${Math.abs(pnl.profit).toLocaleString()}. Revenue needs to exceed $${totalCosts.toLocaleString()}/mo.`);
  }

  return {
    mrr, churn, pipeline, forecast, repStats, dayMetrics, dayMetricsByRange, channels, pnl,
    instantly: instantlyMetrics,
    funnel, winRate, ltvCac, ltv: Math.round(ltv), cac: Math.round(cac),
    insights, owners,
    activeTrials: activeTrials || [],
    deals,
    today,
    lastRefreshed: new Date().toISOString(),
  };
}

// ══════════════════════════════════════════
// SEED DAILY TASKS (SOP Priority Queue)
// ══════════════════════════════════════════
function seedDailyTasks(dateStr, data, repName) {
  const existing = getTasksForDate(dateStr);
  if (existing.length > 0) return existing;

  const tasks = [];
  if (!data) return tasks;

  // 1. Expiring trials
  if (data.activeTrials) {
    const now = new Date();
    const trials = data.activeTrials
      .filter(c => {
        const end = c.properties.sammy_trial_end_date;
        if (!end) return false;
        const endDate = new Date(end);
        const daysLeft = Math.ceil((endDate - now) / 86400000);
        return daysLeft <= 3 && daysLeft >= -2;
      })
      .sort((a, b) => new Date(a.properties.sammy_trial_end_date) - new Date(b.properties.sammy_trial_end_date));

    for (const c of trials.slice(0, 10)) {
      const name = [c.properties.firstname, c.properties.lastname].filter(Boolean).join(' ') || c.properties.email || 'Unknown';
      const end = new Date(c.properties.sammy_trial_end_date);
      const daysLeft = Math.ceil((end - now) / 86400000);
      const urgency = daysLeft <= 0 ? 'EXPIRED' : daysLeft === 1 ? 'Tomorrow' : `${daysLeft}d left`;
      tasks.push({
        id: generateTaskId(), text: `Call ${name} — trial ${urgency}`,
        done: false, source: 'auto', category: 'expiring_trial',
        severity: daysLeft <= 0 ? 'critical' : 'warning',
        createdAt: new Date().toISOString(),
      });
    }
  }

  // 2. Warm leads (Demo Booked + Demo Complete deals)
  if (data.deals) {
    const warmStages = ['2843565802', '2851995329'];
    const warm = data.deals
      .filter(d => warmStages.includes(d.properties.dealstage))
      .sort((a, b) => new Date(a.properties.hs_lastmodifieddate) - new Date(b.properties.hs_lastmodifieddate));
    for (const d of warm.slice(0, 5)) {
      const stage = STAGES.find(s => s.id === d.properties.dealstage);
      tasks.push({
        id: generateTaskId(), text: `${d.properties.dealname} — ${stage?.label || 'Pipeline'}`,
        done: false, source: 'auto', category: 'warm_lead', severity: 'warning',
        createdAt: new Date().toISOString(),
      });
    }
  }

  // 3. Stale pipeline (7+ days)
  if (data.deals) {
    const stale = data.deals
      .filter(d => {
        if (['closedlost', 'decisionmakerboughtin'].includes(d.properties.dealstage)) return false;
        const mod = new Date(d.properties.hs_lastmodifieddate);
        return (Date.now() - mod) / 86400000 > 7;
      })
      .sort((a, b) => new Date(a.properties.hs_lastmodifieddate) - new Date(b.properties.hs_lastmodifieddate))
      .slice(0, 5);
    for (const d of stale) {
      const days = Math.round((Date.now() - new Date(d.properties.hs_lastmodifieddate)) / 86400000);
      tasks.push({
        id: generateTaskId(), text: `Follow up: ${d.properties.dealname} — ${days}d stale`,
        done: false, source: 'auto', category: 'stale_deal', severity: days > 14 ? 'critical' : 'info',
        createdAt: new Date().toISOString(),
      });
    }
  }

  // 4. Daily targets
  for (const rn of ACTIVE_REPS) {
    const t = REP_TARGETS[rn];
    if (!t) continue;
    tasks.push({
      id: generateTaskId(), text: `${rn.split(' ')[0]}: Hit ${t.uniqueCalls} unique dials`,
      done: false, source: 'auto', category: 'daily_target', severity: 'info',
      createdAt: new Date().toISOString(),
    });
  }

  if (tasks.length > 0) saveTasksForDate(dateStr, tasks);
  return tasks;
}

// ══════════════════════════════════════════
// HTML GENERATION
// ══════════════════════════════════════════
function generateHTML(data, { view = 'rep', rep = '', date = '', range = 'today' } = {}) {
  const today = date || data.today || getTodayMelbourne();
  const selectedRep = rep || ACTIVE_REPS[0];
  const selectedRange = RANGES.includes(range) ? range : 'today';
  const dmByRange = data.dayMetricsByRange || {};
  const dm = dmByRange[selectedRange] || data.dayMetrics || {};
  const repDay = dm[selectedRep] || {};
  const repStat = (data.repStats || {})[selectedRep] || {};
  const tasks = seedDailyTasks(today, data, selectedRep);
  const tasksDone = tasks.filter(t => t.done).length;
  const tasksPct = tasks.length > 0 ? Math.round((tasksDone / tasks.length) * 100) : 0;

  // Build pipeline deals for selected rep
  const repPipelineDeals = {};
  for (const s of STAGES) {
    const stageData = (data.pipeline || {})[s.id];
    if (!stageData) continue;
    const filtered = stageData.deals.filter(d => !rep || d.owner === selectedRep || rep === '');
    repPipelineDeals[s.id] = { ...stageData, deals: filtered, count: filtered.length };
  }

  const safeData = {
    mrr: data.mrr, churn: data.churn, pipeline: data.pipeline, forecast: data.forecast,
    repStats: data.repStats, dayMetrics: data.dayMetrics, channels: data.channels,
    pnl: data.pnl, instantly: data.instantly, funnel: data.funnel,
    winRate: data.winRate, ltvCac: data.ltvCac, ltv: data.ltv, cac: data.cac,
    insights: data.insights, today: data.today, lastRefreshed: data.lastRefreshed,
    activeReps: ACTIVE_REPS, stages: STAGES, commissionPerClose: COMMISSION_PER_CLOSE,
  };

  return `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Sammy Dashboard</title>
<script src="https://cdn.tailwindcss.com"></script>
<style>
  body { font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; }
  .view-panel { display: none; }
  .view-panel.active { display: block; }
  .task-done { text-decoration: line-through; opacity: 0.5; }
  .card { background: white; border-radius: 12px; box-shadow: 0 1px 3px rgba(0,0,0,0.08), 0 1px 2px rgba(0,0,0,0.06); border: 1px solid #e5e7eb; }
  .kpi-card { background: white; border-radius: 12px; padding: 20px; box-shadow: 0 1px 3px rgba(0,0,0,0.08); border: 1px solid #e5e7eb; }
  .badge { display: inline-flex; align-items: center; padding: 2px 8px; border-radius: 9999px; font-size: 11px; font-weight: 600; }
  .badge-critical { background: #fef2f2; color: #dc2626; }
  .badge-warning { background: #fffbeb; color: #d97706; }
  .badge-info { background: #eff6ff; color: #3b82f6; }
  .badge-success { background: #f0fdf4; color: #16a34a; }
  .progress-bar { height: 8px; border-radius: 4px; background: #f3f4f6; overflow: hidden; }
  .progress-fill { height: 100%; border-radius: 4px; transition: width 0.5s ease; }
  .stage-bar { height: 32px; border-radius: 6px; display: flex; align-items: center; padding: 0 12px; font-size: 13px; font-weight: 500; min-width: 40px; transition: width 0.5s ease; }
  .health-dot { width: 8px; height: 8px; border-radius: 50%; display: inline-block; }
  @media (max-width: 768px) {
    .kpi-grid { grid-template-columns: repeat(2, 1fr) !important; }
    .desktop-only { display: none; }
  }
</style>
</head>
<body class="bg-gray-50 min-h-screen">

<!-- Header -->
<header class="bg-white border-b border-gray-200 sticky top-0 z-50">
  <div class="max-w-7xl mx-auto px-4 py-3 flex items-center justify-between flex-wrap gap-3">
    <div class="flex items-center gap-4">
      <h1 class="text-xl font-bold text-gray-900">Sammy</h1>
      <div class="flex bg-gray-100 rounded-lg p-0.5">
        <button onclick="switchView('rep')" id="btn-rep" class="px-4 py-1.5 text-sm font-medium rounded-md transition-all ${view === 'rep' ? 'bg-white shadow text-gray-900' : 'text-gray-500 hover:text-gray-700'}">Rep</button>
        <button onclick="switchView('revenue')" id="btn-revenue" class="px-4 py-1.5 text-sm font-medium rounded-md transition-all ${view === 'revenue' ? 'bg-white shadow text-gray-900' : 'text-gray-500 hover:text-gray-700'}">Revenue</button>
      </div>
    </div>
    <div class="flex items-center gap-3 flex-wrap">
      <select id="rep-select" onchange="changeRep(this.value)" class="text-sm border border-gray-200 rounded-lg px-3 py-1.5 bg-white">
        ${ACTIVE_REPS.map(r => `<option value="${r}" ${r === selectedRep ? 'selected' : ''}>${r}</option>`).join('')}
      </select>
      <select id="range-select" onchange="changeRange(this.value)" class="text-sm border border-gray-200 rounded-lg px-3 py-1.5 bg-white">
        ${RANGES.map(r => `<option value="${r}" ${r === selectedRange ? 'selected' : ''}>${RANGE_LABELS[r]}</option>`).join('')}
      </select>
      <input type="date" id="date-picker" value="${today}" onchange="changeDate(this.value)" class="text-sm border border-gray-200 rounded-lg px-3 py-1.5 bg-white" />
      <a href="/refresh" class="text-sm text-blue-600 hover:text-blue-800 font-medium">Refresh</a>
      <span class="text-xs text-gray-400">${new Date(data.lastRefreshed).toLocaleTimeString('en-AU', { timeZone: 'Australia/Melbourne', hour: '2-digit', minute: '2-digit' })} AEST</span>
    </div>
  </div>
</header>

<main class="max-w-7xl mx-auto px-4 py-6">

<!-- ═══════════════════════════════ REP VIEW ═══════════════════════════════ -->
<div id="view-rep" class="view-panel ${view === 'rep' ? 'active' : ''}">

  <!-- Today's Queue -->
  <div class="card p-6 mb-6">
    <div class="flex items-center justify-between mb-4">
      <div>
        <h2 class="text-lg font-semibold text-gray-900">Today's Queue</h2>
        <p class="text-sm text-gray-500">${tasksDone}/${tasks.length} complete</p>
      </div>
      <div class="text-right">
        <div class="text-2xl font-bold ${tasksPct === 100 ? 'text-green-600' : tasksPct > 50 ? 'text-blue-600' : 'text-gray-900'}">${tasksPct}%</div>
      </div>
    </div>
    <div class="progress-bar mb-4">
      <div class="progress-fill ${tasksPct === 100 ? 'bg-green-500' : tasksPct > 50 ? 'bg-blue-500' : 'bg-gray-400'}" style="width:${tasksPct}%"></div>
    </div>
    <div id="task-list" class="space-y-2 mb-4">
      ${tasks.map(t => {
        const catBadge = t.category === 'expiring_trial' ? '<span class="badge badge-critical">Trial</span>'
          : t.category === 'warm_lead' ? '<span class="badge badge-warning">Pipeline</span>'
          : t.category === 'stale_deal' ? '<span class="badge badge-info">Follow-up</span>'
          : t.category === 'daily_target' ? '<span class="badge badge-success">Target</span>'
          : '<span class="badge badge-info">Task</span>';
        return `<div class="flex items-center gap-3 py-2 px-3 rounded-lg hover:bg-gray-50 group ${t.done ? 'task-done' : ''}">
          <input type="checkbox" ${t.done ? 'checked' : ''} onchange="toggleTask('${t.id}')" class="w-4 h-4 rounded border-gray-300 text-blue-600 focus:ring-blue-500" />
          <span class="flex-1 text-sm text-gray-700">${escapeHtml(t.text)}</span>
          ${catBadge}
          <button onclick="deleteTask('${t.id}')" class="opacity-0 group-hover:opacity-100 text-gray-400 hover:text-red-500 text-sm transition-opacity">&times;</button>
        </div>`;
      }).join('')}
    </div>
    <div class="flex gap-2">
      <input type="text" id="new-task-input" placeholder="Add a task..." class="flex-1 text-sm border border-gray-200 rounded-lg px-3 py-2 focus:outline-none focus:ring-2 focus:ring-blue-500 focus:border-transparent" onkeydown="if(event.key==='Enter')addTask()" />
      <button onclick="addTask()" class="px-4 py-2 bg-blue-600 text-white text-sm font-medium rounded-lg hover:bg-blue-700 transition-colors">Add</button>
    </div>
  </div>

  <!-- My Numbers -->
  <div class="flex items-baseline justify-between mb-3">
    <h2 class="text-lg font-semibold text-gray-900">My Numbers</h2>
    <span class="text-xs text-gray-500">${repDay.rangeLabel || 'Last 7 days'}</span>
  </div>
  <div class="grid grid-cols-2 md:grid-cols-5 gap-4 mb-6 kpi-grid" style="grid-template-columns: repeat(5, 1fr);">
    <!-- Dials -->
    <div class="kpi-card">
      <div class="text-xs font-medium text-gray-500 uppercase tracking-wider mb-1">Unique Dials (${repDay.rangeShort || '7d'})</div>
      <div class="text-2xl font-bold text-gray-900">${repDay.uniqueDials || 0}</div>
      <div class="text-xs text-gray-500 mb-2">of ${(repDay.dialTarget || 100).toLocaleString()} target</div>
      <div class="progress-bar">
        <div class="progress-fill ${(repDay.dialPct || 0) >= 100 ? 'bg-green-500' : (repDay.dialPct || 0) >= 50 ? 'bg-blue-500' : 'bg-amber-500'}" style="width:${repDay.dialPct || 0}%"></div>
      </div>
    </div>
    <!-- Talk Time -->
    <div class="kpi-card">
      <div class="text-xs font-medium text-gray-500 uppercase tracking-wider mb-1">Talk Time (${repDay.rangeShort || '7d'})</div>
      <div class="text-2xl font-bold text-gray-900">${repDay.talkTimeHrs || '0.0'}h</div>
      <div class="text-xs text-gray-500 mb-2">of ${repDay.talkTarget || 5}h target</div>
      <div class="progress-bar">
        <div class="progress-fill ${(repDay.talkPct || 0) >= 100 ? 'bg-green-500' : (repDay.talkPct || 0) >= 50 ? 'bg-blue-500' : 'bg-amber-500'}" style="width:${repDay.talkPct || 0}%"></div>
      </div>
    </div>
    <!-- Demos -->
    <div class="kpi-card">
      <div class="text-xs font-medium text-gray-500 uppercase tracking-wider mb-1">Demos (${repDay.rangeShort || '7d'})</div>
      <div class="text-2xl font-bold text-gray-900">${repDay.demos || 0}</div>
      <div class="text-xs text-gray-500">booked</div>
    </div>
    <!-- Closes -->
    <div class="kpi-card">
      <div class="text-xs font-medium text-gray-500 uppercase tracking-wider mb-1">Closes (${repDay.rangeShort || '7d'})</div>
      <div class="text-2xl font-bold text-green-600">${repDay.closes || 0}</div>
      <div class="text-xs text-gray-500">$${(repDay.closeValue || 0).toLocaleString()} value</div>
    </div>
    <!-- Commission -->
    <div class="kpi-card">
      <div class="text-xs font-medium text-gray-500 uppercase tracking-wider mb-1">Commission (${repDay.rangeShort || '7d'})</div>
      <div class="text-2xl font-bold text-purple-600">$${(repDay.commission || 0).toLocaleString()}</div>
      <div class="text-xs text-gray-500">$${(repDay.commissionYTD || 0).toLocaleString()} YTD</div>
    </div>
  </div>

  <!-- Activity -->
  <div class="flex items-baseline justify-between mb-3">
    <h2 class="text-lg font-semibold text-gray-900">Activity</h2>
    <span class="text-xs text-gray-500">${repDay.rangeLabel || 'Last 7 days'}</span>
  </div>
  <div class="grid grid-cols-3 gap-4 mb-6">
    <div class="card p-4 text-center">
      <div class="text-3xl font-bold text-blue-600" id="act-calls">${repDay.dials || 0}</div>
      <div class="text-xs text-gray-500 mt-1">Calls</div>
    </div>
    <div class="card p-4 text-center">
      <div class="text-3xl font-bold text-green-600" id="act-meetings">${repDay.demos || 0}</div>
      <div class="text-xs text-gray-500 mt-1">Demos</div>
    </div>
    <div class="card p-4 text-center">
      <div class="text-3xl font-bold text-purple-600" id="act-talktime">${repDay.talkTimeHrs || '0.0'}h</div>
      <div class="text-xs text-gray-500 mt-1">Talk Time</div>
    </div>
  </div>

  <!-- My Pipeline (collapsible) -->
  <div class="mb-6">
    <button onclick="document.getElementById('pipeline-detail').classList.toggle('hidden');this.querySelector('.chevron').classList.toggle('rotate-90')" class="flex items-center justify-between w-full text-left mb-3 group">
      <h2 class="text-lg font-semibold text-gray-900">My Pipeline</h2>
      <div class="flex items-center gap-2">
        <span class="text-sm text-gray-500">${Object.values(repPipelineDeals).reduce((s, d) => s + (d.count || 0), 0) - (repPipelineDeals['closedlost']?.count || 0) - (repPipelineDeals['decisionmakerboughtin']?.count || 0)} open deals</span>
        <svg class="chevron w-5 h-5 text-gray-400 transition-transform rotate-90" fill="none" viewBox="0 0 24 24" stroke="currentColor"><path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M9 5l7 7-7 7"/></svg>
      </div>
    </button>
    <!-- Pipeline summary bar (always visible) -->
    <div class="flex gap-1 h-8 rounded-lg overflow-hidden mb-3">
      ${STAGES.filter(s => !['closedlost', 'decisionmakerboughtin'].includes(s.id)).map((s, i) => {
        const stageData = repPipelineDeals[s.id] || { count: 0 };
        const colors = ['bg-blue-200', 'bg-blue-300', 'bg-blue-400', 'bg-blue-500', 'bg-gray-300', 'bg-gray-200'];
        return stageData.count > 0 ? `<div class="${colors[i] || 'bg-gray-300'} flex items-center justify-center text-xs font-medium text-gray-700" style="flex:${stageData.count}" title="${s.label}: ${stageData.count}">${stageData.count}</div>` : '';
      }).join('')}
    </div>
    <div id="pipeline-detail" class="hidden">
      <div class="card p-6">
        ${STAGES.filter(s => !['closedlost', 'decisionmakerboughtin'].includes(s.id)).map(s => {
          const stageData = repPipelineDeals[s.id] || { deals: [], count: 0 };
          if (stageData.count === 0) return '';
          return `<div class="mb-4 last:mb-0">
            <div class="flex items-center justify-between mb-2">
              <span class="text-sm font-medium text-gray-700">${s.label}</span>
              <span class="text-sm text-gray-500">${stageData.count} deal${stageData.count !== 1 ? 's' : ''}</span>
            </div>
            <div class="space-y-1.5">
              ${stageData.deals.map(d => {
                const health = d.daysSinceMod <= 3 ? 'bg-green-500' : d.daysSinceMod <= 7 ? 'bg-amber-500' : 'bg-red-500';
                return `<div class="flex items-center gap-3 py-1.5 px-3 bg-gray-50 rounded-lg text-sm">
                  <span class="health-dot ${health}"></span>
                  <span class="flex-1 text-gray-700">${escapeHtml(d.name)}</span>
                  <span class="text-gray-400 text-xs">${d.daysSinceMod}d ago</span>
                  ${d.value > 0 ? `<span class="text-gray-600 font-medium">$${d.value}</span>` : ''}
                </div>`;
              }).join('')}
            </div>
          </div>`;
        }).filter(Boolean).join('<hr class="my-3 border-gray-100">')}
      </div>
    </div>
  </div>

  <!-- Rep 30-Day Summary -->
  <h2 class="text-lg font-semibold text-gray-900 mb-3">30-Day Summary</h2>
  <div class="grid grid-cols-2 md:grid-cols-4 gap-4 mb-6">
    <div class="kpi-card">
      <div class="text-xs font-medium text-gray-500 uppercase tracking-wider mb-1">Total Deals</div>
      <div class="text-2xl font-bold text-gray-900">${repStat.totalDeals || 0}</div>
    </div>
    <div class="kpi-card">
      <div class="text-xs font-medium text-gray-500 uppercase tracking-wider mb-1">Won</div>
      <div class="text-2xl font-bold text-green-600">${repStat.wonDeals || 0}</div>
      <div class="text-xs text-gray-500">$${(repStat.wonValue || 0).toLocaleString()}</div>
    </div>
    <div class="kpi-card">
      <div class="text-xs font-medium text-gray-500 uppercase tracking-wider mb-1">Open Pipeline</div>
      <div class="text-2xl font-bold text-blue-600">${repStat.openDeals || 0}</div>
      <div class="text-xs text-gray-500">$${(repStat.pipelineValue || 0).toLocaleString()}</div>
    </div>
    <div class="kpi-card">
      <div class="text-xs font-medium text-gray-500 uppercase tracking-wider mb-1">Calls (30d)</div>
      <div class="text-2xl font-bold text-gray-900">${repStat.totalCalls30d || 0}</div>
      <div class="text-xs text-gray-500">${repStat.uniqueNumbers30d || 0} unique</div>
    </div>
  </div>
</div>

<!-- ═══════════════════════════════ REVENUE VIEW ═══════════════════════════════ -->
<div id="view-revenue" class="view-panel ${view === 'revenue' ? 'active' : ''}">

  <!-- Scoreboard -->
  <h2 class="text-lg font-semibold text-gray-900 mb-3">Scoreboard</h2>
  <div class="grid grid-cols-2 md:grid-cols-4 gap-4 mb-6 kpi-grid" style="grid-template-columns: repeat(4, 1fr);">
    <!-- MRR -->
    <div class="kpi-card">
      <div class="text-xs font-medium text-gray-500 uppercase tracking-wider mb-1">MRR</div>
      <div class="text-3xl font-bold text-gray-900">$${(data.mrr?.total || 0).toLocaleString()}</div>
      <div class="text-xs text-gray-500 mt-1">
        ${data.mrr?.breakdown ? Object.entries(data.mrr.breakdown).filter(([, v]) => v > 0).map(([k, v]) => {
          const price = PLAN_PRICING[k] || PLAN_PRICING.default;
          return `${v} @ $${price}`;
        }).join(' / ') : ''}
      </div>
    </div>
    <!-- Net MRR -->
    <div class="kpi-card">
      <div class="text-xs font-medium text-gray-500 uppercase tracking-wider mb-1">Net MRR (30d)</div>
      <div class="text-3xl font-bold ${(data.pnl?.netMRR || 0) >= 0 ? 'text-green-600' : 'text-red-600'}">$${(data.pnl?.netMRR || 0).toLocaleString()}</div>
      <div class="text-xs text-gray-500 mt-1">-$${(data.churn?.churnMRR || 0).toLocaleString()} churn</div>
    </div>
    <!-- Customers -->
    <div class="kpi-card">
      <div class="text-xs font-medium text-gray-500 uppercase tracking-wider mb-1">Customers</div>
      <div class="text-3xl font-bold text-gray-900">${data.funnel?.paid || 0}</div>
      <div class="text-xs text-gray-500 mt-1">${data.funnel?.activeTrial || 0} trials / ${data.churn?.churnCount || 0} churned (30d)</div>
    </div>
    <!-- P&L -->
    <div class="kpi-card">
      <div class="text-xs font-medium text-gray-500 uppercase tracking-wider mb-1">Monthly P&L</div>
      <div class="text-3xl font-bold ${(data.pnl?.profit || 0) >= 0 ? 'text-green-600' : 'text-red-600'}">
        ${(data.pnl?.profit || 0) >= 0 ? '' : '-'}$${Math.abs(data.pnl?.profit || 0).toLocaleString()}
      </div>
      <div class="text-xs text-gray-500 mt-1">${data.pnl?.margin || 0}% margin</div>
    </div>
  </div>

  <!-- Second row: Win Rate, LTV:CAC, Funnel, Forecast -->
  <div class="grid grid-cols-2 md:grid-cols-4 gap-4 mb-6 kpi-grid" style="grid-template-columns: repeat(4, 1fr);">
    <div class="kpi-card">
      <div class="text-xs font-medium text-gray-500 uppercase tracking-wider mb-1">Win Rate</div>
      <div class="text-3xl font-bold text-gray-900">${data.winRate || 0}%</div>
    </div>
    <div class="kpi-card">
      <div class="text-xs font-medium text-gray-500 uppercase tracking-wider mb-1">LTV:CAC</div>
      <div class="text-3xl font-bold ${parseFloat(data.ltvCac) >= 3 ? 'text-green-600' : 'text-amber-600'}">${data.ltvCac || 'N/A'}x</div>
      <div class="text-xs text-gray-500 mt-1">LTV $${(data.ltv || 0).toLocaleString()} / CAC $${(data.cac || 0).toLocaleString()}</div>
    </div>
    <div class="kpi-card">
      <div class="text-xs font-medium text-gray-500 uppercase tracking-wider mb-1">Funnel</div>
      <div class="text-sm text-gray-700 mt-1 space-y-0.5">
        <div class="flex justify-between"><span>No Status</span><span class="font-medium">${data.funnel?.noStatus || 0}</span></div>
        <div class="flex justify-between"><span>Incomplete</span><span class="font-medium">${data.funnel?.incomplete || 0}</span></div>
        <div class="flex justify-between"><span>Active Trial</span><span class="font-medium">${data.funnel?.activeTrial || 0}</span></div>
        <div class="flex justify-between"><span>Paid</span><span class="font-medium text-green-600">${data.funnel?.paid || 0}</span></div>
        <div class="flex justify-between"><span>Expired</span><span class="font-medium">${data.funnel?.expired || 0}</span></div>
        <div class="flex justify-between"><span>Churned</span><span class="font-medium text-red-600">${data.funnel?.churned || 0}</span></div>
      </div>
    </div>
    <div class="kpi-card">
      <div class="text-xs font-medium text-gray-500 uppercase tracking-wider mb-1">Weighted Forecast</div>
      <div class="text-3xl font-bold text-blue-600">$${Math.round(data.forecast || 0).toLocaleString()}</div>
      <div class="text-xs text-gray-500 mt-1">pipeline-weighted</div>
    </div>
  </div>

  <!-- Channel Performance (7-channel attribution) -->
  <h2 class="text-lg font-semibold text-gray-900 mb-3">Channel Performance</h2>
  <div class="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-4 gap-4 mb-6">
    ${['cold_call', 'cold_email', 'linkedin_automation', 'paid_ads', 'organic_inbound', 'user_generated', 'referral', 'unknown'].map(ch => {
      const c = (data.channels || {})[ch] || {};
      const hasCost = (c.cost || 0) > 0;
      const dealsOrZero = c.deals || 0;
      return `<div class="card p-5">
        <h3 class="font-semibold text-gray-900 mb-3">${c.label || ch}</h3>
        <div class="space-y-2 text-sm">
          <div class="flex justify-between"><span class="text-gray-500">Deals</span><span class="font-medium">${dealsOrZero}</span></div>
          <div class="flex justify-between"><span class="text-gray-500">Won</span><span class="font-medium text-green-600">${c.won || 0}</span></div>
          <div class="flex justify-between"><span class="text-gray-500">Revenue</span><span class="font-medium">$${(c.revenue || 0).toLocaleString()}</span></div>
          <div class="flex justify-between"><span class="text-gray-500">Win Rate</span><span class="font-medium">${c.winRate || 0}%</span></div>
          ${hasCost ? `<div class="flex justify-between"><span class="text-gray-500">Cost/mo</span><span class="font-medium">$${(c.cost || 0).toLocaleString()}</span></div>` : ''}
          ${hasCost ? `<div class="flex justify-between"><span class="text-gray-500">ROI</span><span class="font-medium ${parseInt(c.roi) > 0 ? 'text-green-600' : 'text-red-600'}">${c.roi || 'N/A'}%</span></div>` : ''}
        </div>
      </div>`;
    }).join('')}
  </div>

  <!-- Instantly / Cold Email -->
  <h2 class="text-lg font-semibold text-gray-900 mb-3">Cold Email (Instantly)</h2>
  <div class="card p-5 mb-6">
    <div class="grid grid-cols-2 md:grid-cols-4 gap-4">
      <div>
        <div class="text-xs font-medium text-gray-500 uppercase tracking-wider mb-1">Campaigns</div>
        <div class="text-2xl font-bold text-gray-900">${data.instantly?.totalCampaigns || 0}</div>
        <div class="text-xs text-gray-500">${data.instantly?.activeCampaigns || 0} active</div>
      </div>
      <div>
        <div class="text-xs font-medium text-gray-500 uppercase tracking-wider mb-1">Sending Accounts</div>
        <div class="text-2xl font-bold text-gray-900">${data.instantly?.sendingAccounts || 0}</div>
      </div>
      <div>
        <div class="text-xs font-medium text-gray-500 uppercase tracking-wider mb-1">Paused</div>
        <div class="text-2xl font-bold text-gray-900">${data.instantly?.pausedCampaigns || 0}</div>
      </div>
      <div>
        <div class="text-xs font-medium text-gray-500 uppercase tracking-wider mb-1">Monthly Cost</div>
        <div class="text-2xl font-bold text-gray-900">$${MONTHLY_COSTS['Cold Email'].toLocaleString()}</div>
      </div>
    </div>
    ${(data.instantly?.campaigns || []).length > 0 ? `
    <div class="mt-4 border-t border-gray-100 pt-4">
      <div class="text-xs font-medium text-gray-500 uppercase tracking-wider mb-2">Campaign List</div>
      <div class="space-y-1">
        ${(data.instantly.campaigns || []).slice(0, 10).map(c => `
          <div class="flex items-center gap-2 text-sm">
            <span class="health-dot ${c.status === 'active' || c.status === 1 ? 'bg-green-500' : 'bg-gray-400'}"></span>
            <span class="text-gray-700">${escapeHtml(c.name || 'Unnamed')}</span>
            <span class="text-gray-400 text-xs ml-auto">${c.status || 'unknown'}</span>
          </div>
        `).join('')}
      </div>
    </div>` : ''}
  </div>

  <!-- Team Performance -->
  <h2 class="text-lg font-semibold text-gray-900 mb-3">Team Performance</h2>
  <div class="card overflow-hidden mb-6">
    <table class="w-full text-sm">
      <thead class="bg-gray-50 border-b border-gray-200">
        <tr>
          <th class="text-left py-3 px-4 font-medium text-gray-500">Rep</th>
          <th class="text-right py-3 px-4 font-medium text-gray-500">Deals</th>
          <th class="text-right py-3 px-4 font-medium text-gray-500">Won</th>
          <th class="text-right py-3 px-4 font-medium text-gray-500">Won Value</th>
          <th class="text-right py-3 px-4 font-medium text-gray-500">Open</th>
          <th class="text-right py-3 px-4 font-medium text-gray-500">Pipeline $</th>
          <th class="text-right py-3 px-4 font-medium text-gray-500 desktop-only">Calls (30d)</th>
          <th class="text-right py-3 px-4 font-medium text-gray-500 desktop-only">Talk Time</th>
        </tr>
      </thead>
      <tbody>
        ${ACTIVE_REPS.map(name => {
          const rs = (data.repStats || {})[name] || {};
          return `<tr class="border-b border-gray-100 hover:bg-gray-50">
            <td class="py-3 px-4 font-medium text-gray-900">${name}</td>
            <td class="py-3 px-4 text-right text-gray-700">${rs.totalDeals || 0}</td>
            <td class="py-3 px-4 text-right text-green-600 font-medium">${rs.wonDeals || 0}</td>
            <td class="py-3 px-4 text-right text-gray-700">$${(rs.wonValue || 0).toLocaleString()}</td>
            <td class="py-3 px-4 text-right text-gray-700">${rs.openDeals || 0}</td>
            <td class="py-3 px-4 text-right text-gray-700">$${(rs.pipelineValue || 0).toLocaleString()}</td>
            <td class="py-3 px-4 text-right text-gray-700 desktop-only">${rs.totalCalls30d || 0}</td>
            <td class="py-3 px-4 text-right text-gray-700 desktop-only">${rs.talkTime30d ? (rs.talkTime30d / 3600).toFixed(1) + 'h' : '0h'}</td>
          </tr>`;
        }).join('')}
      </tbody>
    </table>
  </div>

  <!-- Pipeline Health -->
  <h2 class="text-lg font-semibold text-gray-900 mb-3">Pipeline Health</h2>
  <div class="card p-6 mb-6">
    <!-- Funnel bars -->
    <div class="space-y-2 mb-6">
      ${(() => {
        const maxCount = Math.max(1, ...STAGES.map(s => (data.pipeline?.[s.id]?.count || 0)));
        const colors = {
          appointmentscheduled: '#93c5fd', presentationscheduled: '#60a5fa',
          '2843565802': '#3b82f6', '2851995329': '#2563eb',
          '2054317800': '#f59e0b', '2845034230': '#d97706',
          closedlost: '#ef4444', decisionmakerboughtin: '#22c55e',
        };
        return STAGES.map(s => {
          const pd = data.pipeline?.[s.id] || { count: 0, value: 0 };
          const pct = Math.max(5, (pd.count / maxCount) * 100);
          return `<div class="flex items-center gap-3">
            <div class="w-36 text-sm text-gray-600 text-right flex-shrink-0">${s.label}</div>
            <div class="stage-bar text-white" style="width:${pct}%; background:${colors[s.id] || '#6b7280'}">${pd.count}</div>
            <div class="text-sm text-gray-500 flex-shrink-0">$${(pd.value || 0).toLocaleString()}</div>
          </div>`;
        }).join('');
      })()}
    </div>

    <!-- Stale deals list -->
    ${(() => {
      const staleDeals = [];
      for (const s of STAGES) {
        if (['closedlost', 'decisionmakerboughtin'].includes(s.id)) continue;
        const sd = data.pipeline?.[s.id];
        if (!sd) continue;
        for (const d of sd.deals) {
          if (d.daysSinceMod > 7) staleDeals.push({ ...d, stageLabel: s.label });
        }
      }
      staleDeals.sort((a, b) => b.daysSinceMod - a.daysSinceMod);
      if (staleDeals.length === 0) return '';
      return `<div class="border-t border-gray-100 pt-4">
        <h3 class="text-sm font-medium text-gray-700 mb-2">Stale Deals (7+ days)</h3>
        <div class="space-y-1.5">
          ${staleDeals.slice(0, 10).map(d => `
            <div class="flex items-center gap-3 text-sm py-1.5 px-3 bg-red-50 rounded-lg">
              <span class="health-dot bg-red-500"></span>
              <span class="flex-1 text-gray-700">${escapeHtml(d.name)}</span>
              <span class="text-gray-500">${d.stageLabel}</span>
              <span class="text-gray-400">${d.owner}</span>
              <span class="font-medium text-red-600">${d.daysSinceMod}d</span>
            </div>
          `).join('')}
        </div>
      </div>`;
    })()}
  </div>

  <!-- Cost Breakdown -->
  <h2 class="text-lg font-semibold text-gray-900 mb-3">Cost Breakdown</h2>
  <div class="card p-5 mb-6">
    <div class="space-y-2">
      ${Object.entries(MONTHLY_COSTS).map(([name, cost]) => {
        const totalCosts = Object.values(MONTHLY_COSTS).reduce((s, v) => s + v, 0);
        const pct = Math.round((cost / totalCosts) * 100);
        return `<div class="flex items-center gap-3">
          <span class="w-28 text-sm text-gray-600">${name}</span>
          <div class="flex-1 progress-bar">
            <div class="progress-fill bg-blue-500" style="width:${pct}%"></div>
          </div>
          <span class="text-sm font-medium text-gray-900 w-16 text-right">$${cost.toLocaleString()}</span>
        </div>`;
      }).join('')}
      <div class="flex items-center gap-3 border-t border-gray-100 pt-2 mt-2">
        <span class="w-28 text-sm font-semibold text-gray-900">Total</span>
        <div class="flex-1"></div>
        <span class="text-sm font-bold text-gray-900 w-16 text-right">$${Object.values(MONTHLY_COSTS).reduce((s, v) => s + v, 0).toLocaleString()}</span>
      </div>
    </div>
  </div>

  <!-- Strategic Insights -->
  <h2 class="text-lg font-semibold text-gray-900 mb-3">Strategic Insights</h2>
  <div class="card p-5 mb-6">
    <div class="space-y-3">
      ${(data.insights || []).map(insight => `
        <div class="flex gap-3 text-sm">
          <span class="text-blue-500 mt-0.5 flex-shrink-0">&#9679;</span>
          <span class="text-gray-700">${escapeHtml(insight)}</span>
        </div>
      `).join('')}
    </div>
  </div>
</div>

</main>

<footer class="max-w-7xl mx-auto px-4 py-6 text-center text-xs text-gray-400">
  Sammy Dashboard &middot; Data refreshes every 5 minutes &middot; <a href="https://app.hubspot.com/contacts/${HUBSPOT_PORTAL}" target="_blank" class="text-blue-500 hover:underline">HubSpot</a>
</footer>

<script>
const D = ${JSON.stringify(safeData)};
const TODAY = '${today}';
const SELECTED_REP = '${selectedRep}';

function switchView(v) {
  document.querySelectorAll('.view-panel').forEach(el => el.classList.remove('active'));
  document.getElementById('view-' + v).classList.add('active');
  document.getElementById('btn-rep').className = 'px-4 py-1.5 text-sm font-medium rounded-md transition-all ' +
    (v === 'rep' ? 'bg-white shadow text-gray-900' : 'text-gray-500 hover:text-gray-700');
  document.getElementById('btn-revenue').className = 'px-4 py-1.5 text-sm font-medium rounded-md transition-all ' +
    (v === 'revenue' ? 'bg-white shadow text-gray-900' : 'text-gray-500 hover:text-gray-700');
  const url = new URL(window.location);
  url.searchParams.set('view', v);
  window.history.replaceState({}, '', url);
}

function changeRep(name) {
  const url = new URL(window.location);
  url.searchParams.set('rep', name);
  window.location = url;
}

function changeDate(d) {
  const url = new URL(window.location);
  url.searchParams.set('date', d);
  window.location = url;
}

function changeRange(r) {
  const url = new URL(window.location);
  url.searchParams.set('range', r);
  window.location = url;
}

async function toggleTask(id) {
  try {
    const res = await fetch('/api/tasks/' + id + '/toggle', { method: 'PATCH' });
    if (res.ok) window.location.reload();
  } catch (e) { console.error('Toggle failed:', e); }
}

async function addTask() {
  const input = document.getElementById('new-task-input');
  const text = input.value.trim();
  if (!text) return;
  try {
    const res = await fetch('/api/tasks', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ text, date: TODAY }),
    });
    if (res.ok) window.location.reload();
  } catch (e) { console.error('Add failed:', e); }
}

async function deleteTask(id) {
  if (!confirm('Delete this task?')) return;
  try {
    const res = await fetch('/api/tasks/' + id + '?date=' + TODAY, { method: 'DELETE' });
    if (res.ok) window.location.reload();
  } catch (e) { console.error('Delete failed:', e); }
}
</script>
</body>
</html>`;
}

function escapeHtml(str) {
  if (!str) return '';
  return String(str).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
}

function loadingHTML() {
  return `<!DOCTYPE html>
<html><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Sammy Dashboard</title>
<script src="https://cdn.tailwindcss.com"></script>
</head>
<body class="bg-gray-50 min-h-screen flex items-center justify-center">
<div class="text-center">
  <div class="animate-spin w-12 h-12 border-4 border-blue-500 border-t-transparent rounded-full mx-auto mb-4"></div>
  <h1 class="text-xl font-semibold text-gray-900 mb-2">Loading Dashboard</h1>
  <p class="text-gray-500">Fetching data from HubSpot + Instantly...</p>
  <p class="text-gray-400 text-sm mt-2">This usually takes 15-30 seconds</p>
  <script>setTimeout(() => window.location.reload(), 10000);</script>
</div>
</body></html>`;
}

// ══════════════════════════════════════════
// CACHE REFRESH
// ══════════════════════════════════════════
async function refreshCache() {
  if (cache.loading) return;
  cache.loading = true;
  try {
    const raw = await fetchAllData();
    const metrics = computeMetrics(raw);
    cache.data = metrics;
    cache.time = Date.now();
    cache.lastSuccess = Date.now();
    cache.lastError = null;
    console.log('[cache] Refreshed successfully');
  } catch (err) {
    cache.lastError = err.message;
    console.error('[cache] Refresh failed:', err.message);
  } finally {
    cache.loading = false;
  }
}

// ══════════════════════════════════════════
// ROUTES
// ══════════════════════════════════════════
app.get('/health', (req, res) => res.send('ok'));

app.get('/api/data', (req, res) => {
  if (!cache.data) return res.status(503).json({ status: 'loading' });
  res.json(cache.data);
});

app.get('/api/tasks/:date', (req, res) => {
  const dateStr = req.params.date;
  const tasks = getTasksForDate(dateStr);
  res.json(tasks);
});

app.post('/api/tasks', (req, res) => {
  const { text, date } = req.body;
  if (!text) return res.status(400).json({ error: 'text required' });
  const dateStr = date || getTodayMelbourne();
  const tasks = getTasksForDate(dateStr);
  const task = {
    id: generateTaskId(),
    text,
    done: false,
    source: 'manual',
    category: 'manual',
    severity: 'info',
    createdAt: new Date().toISOString(),
  };
  tasks.push(task);
  saveTasksForDate(dateStr, tasks);
  res.json(task);
});

app.patch('/api/tasks/:id/toggle', (req, res) => {
  const dateStr = req.query.date || getTodayMelbourne();
  const tasks = getTasksForDate(dateStr);
  const task = tasks.find(t => t.id === req.params.id);
  if (!task) return res.status(404).json({ error: 'not found' });
  task.done = !task.done;
  saveTasksForDate(dateStr, tasks);
  res.json(task);
});

app.delete('/api/tasks/:id', (req, res) => {
  const dateStr = req.query.date || getTodayMelbourne();
  const tasks = getTasksForDate(dateStr);
  const idx = tasks.findIndex(t => t.id === req.params.id);
  if (idx < 0) return res.status(404).json({ error: 'not found' });
  tasks.splice(idx, 1);
  saveTasksForDate(dateStr, tasks);
  res.json({ ok: true });
});

// ══════════════════════════════════════════
// SOURCE ATTRIBUTION WEBHOOK
// ══════════════════════════════════════════
//
// Accepts POST /webhook/source from cold-email/LinkedIn/form tools.
// Writes original_source_channel (only when blank), latest_source_channel (always),
// and first_utm (only when blank) on the HubSpot contact identified by email.
//
// Auth: X-Webhook-Secret header must match WEBHOOK_SECRET env var.
//
// Payload (JSON):
//   { email: "x@y.com", channel: "cold_email" }          // explicit channel
//   { email: "x@y.com", utm: { source, medium, campaign } } // derives channel from UTM
//
// Valid channels: cold_call, cold_email, linkedin_automation, paid_ads,
//                 organic_inbound, user_generated, referral

const VALID_CHANNELS = new Set([
  'cold_call', 'cold_email', 'linkedin_automation', 'paid_ads',
  'organic_inbound', 'user_generated', 'referral',
]);

// UTM-to-channel mapping aligned with the Sammy UTM conventions doc.
// Sammy convention: utm_medium=email always means a Sammy email program (newsletter,
// lifecycle, sales, partner, webinar, transactional). All map to cold_email here.
// Paid mediums (cpc/ppc/cpm/social-with-paid-source) → paid_ads.
function deriveChannelFromUTM(utm) {
  if (!utm || typeof utm !== 'object') return null;
  const source = (utm.source || '').toLowerCase();
  const medium = (utm.medium || '').toLowerCase();

  // Email — always cold_email per Sammy convention (medium is always 'email' for email)
  if (medium === 'email') return 'cold_email';

  // Paid mediums
  if (['cpc', 'cpm', 'ppc', 'paid'].includes(medium)) return 'paid_ads';
  if (medium === 'social' && ['facebook', 'meta', 'instagram', 'google', 'linkedin_ads', 'tiktok'].includes(source)) return 'paid_ads';

  // LinkedIn automation — non-paid LinkedIn touch
  if (source === 'linkedin' && medium !== 'social') return 'linkedin_automation';

  // Organic
  if (medium === 'organic' || (source === 'google' && !medium)) return 'organic_inbound';
  if (medium === 'referral') return 'referral';

  // Known cold-email tool sources without medium (fallback)
  if (['instantly', 'mailchimp', 'klaviyo'].includes(source)) return 'cold_email';

  return null;
}

async function findContactByEmail(email) {
  const { data } = await api.post('/crm/v3/objects/contacts/search', {
    filterGroups: [{ filters: [{ propertyName: 'email', operator: 'EQ', value: email }] }],
    properties: ['email', 'original_source_channel', 'latest_source_channel', 'first_utm', 'hs_object_source_label'],
    limit: 1,
  });
  return data.results?.[0] || null;
}

app.post('/webhook/source', async (req, res) => {
  const secret = process.env.WEBHOOK_SECRET;
  if (!secret) return res.status(500).json({ error: 'webhook not configured (WEBHOOK_SECRET missing)' });
  if ((req.headers['x-webhook-secret'] || '') !== secret) return res.status(401).json({ error: 'unauthorized' });

  const { email, channel, utm } = req.body || {};
  if (!email) return res.status(400).json({ error: 'email required' });

  // Resolve channel: explicit value > UTM-derived
  let resolved = channel || deriveChannelFromUTM(utm);
  if (!resolved || !VALID_CHANNELS.has(resolved)) {
    return res.status(400).json({ error: `invalid channel "${resolved}" (must be one of: ${[...VALID_CHANNELS].join(', ')})` });
  }

  const utmStr = utm ? [utm.source, utm.medium, utm.campaign].filter(Boolean).join('|') : null;

  try {
    const existing = await findContactByEmail(email.toLowerCase());
    const props = { latest_source_channel: resolved };
    if (existing) {
      if (!existing.properties.original_source_channel) props.original_source_channel = resolved;
      if (utmStr && !existing.properties.first_utm) props.first_utm = utmStr;
      await api.patch(`/crm/v3/objects/contacts/${existing.id}`, { properties: props });
      return res.json({ ok: true, contactId: existing.id, action: 'updated', wrote: props });
    } else {
      props.original_source_channel = resolved;
      if (utmStr) props.first_utm = utmStr;
      const { data } = await api.post('/crm/v3/objects/contacts', { properties: { email: email.toLowerCase(), ...props } });
      return res.json({ ok: true, contactId: data.id, action: 'created', wrote: props });
    }
  } catch (err) {
    const detail = err.response?.data?.message || err.message;
    console.error('[webhook/source] failed for', email, '—', detail);
    return res.status(500).json({ error: 'hubspot write failed', detail });
  }
});

// ──────────────────────────────────────────
// Provider adapter routes — accept native payloads from common tools.
// Auth via ?secret=XXX query param (since most tools can't set custom headers).
// ──────────────────────────────────────────

function extractEmailFromAny(body) {
  if (!body || typeof body !== 'object') return null;
  // Try common email field locations in order
  const paths = [
    body.email, body.lead_email, body.contact_email,
    body.lead?.email, body.contact?.email, body.data?.email,
    body.payload?.email, body.lead?.lead_email,
  ];
  for (const v of paths) {
    if (v && typeof v === 'string' && v.includes('@')) return v.toLowerCase();
  }
  return null;
}

function extractNameFromAny(body) {
  if (!body || typeof body !== 'object') return {};
  const first = body.firstName || body.first_name || body.lead_first_name || body.lead?.first_name || body.contact?.first_name || null;
  const last = body.lastName || body.last_name || body.lead_last_name || body.lead?.last_name || body.contact?.last_name || null;
  return { first, last };
}

async function writeChannel(email, channel, utm, names) {
  const utmStr = utm ? [utm.source, utm.medium, utm.campaign].filter(Boolean).join('|') : null;
  const existing = await findContactByEmail(email);
  const props = { latest_source_channel: channel };
  // Write individual sammy_utm_* fields (write-once each) if UTMs provided
  if (utm) {
    if (utm.source && (!existing || !existing.properties.sammy_utm_source))     props.sammy_utm_source = String(utm.source).toLowerCase();
    if (utm.medium && (!existing || !existing.properties.sammy_utm_medium))     props.sammy_utm_medium = String(utm.medium).toLowerCase();
    if (utm.campaign && (!existing || !existing.properties.sammy_utm_campaign)) props.sammy_utm_campaign = String(utm.campaign).toLowerCase();
    if (utm.content && (!existing || !existing.properties.sammy_utm_content))   props.sammy_utm_content = String(utm.content).toLowerCase();
    if (utm.term && (!existing || !existing.properties.sammy_utm_term))         props.sammy_utm_term = String(utm.term).toLowerCase();
  }
  if (existing) {
    if (!existing.properties.original_source_channel) props.original_source_channel = channel;
    if (utmStr && !existing.properties.first_utm) props.first_utm = utmStr;
    if (names?.first && !existing.properties.firstname) props.firstname = names.first;
    if (names?.last && !existing.properties.lastname) props.lastname = names.last;
    await api.patch(`/crm/v3/objects/contacts/${existing.id}`, { properties: props });
    return { contactId: existing.id, action: 'updated', wrote: props };
  } else {
    props.original_source_channel = channel;
    if (utmStr) props.first_utm = utmStr;
    if (names?.first) props.firstname = names.first;
    if (names?.last) props.lastname = names.last;
    const { data } = await api.post('/crm/v3/objects/contacts', { properties: { email, ...props } });
    return { contactId: data.id, action: 'created', wrote: props };
  }
}

// Instantly: any reply, email_sent, or lead_interested event → cold_email
app.post('/webhook/instantly', async (req, res) => {
  if ((req.query.secret || '') !== (process.env.WEBHOOK_SECRET || '___unset___')) {
    return res.status(401).json({ error: 'unauthorized' });
  }
  // POSITIVE-INTENT GATE: only interested leads become cold_email contacts.
  // Bounces, OOO, unsubscribes and negative replies must never create records
  // (this is the leak that filled HubSpot with nameless junk, May-Jul 2026).
  const evt = String(req.body?.event_type || req.body?.event || '').toLowerCase();
  if (evt && !evt.includes('interested')) {
    return res.json({ ok: true, action: 'ignored-non-positive-event', event: evt });
  }
  const email = extractEmailFromAny(req.body);
  if (!email) return res.status(400).json({ error: 'could not extract email from payload', payload: req.body });
  // SYSTEM-INBOX GATE: replies from support/no-reply addresses are vendor auto-responses
  // that Instantly's AI sometimes mislabels "interested". They are never cold-email leads.
  const localPart = email.split('@')[0];
  if (['support', 'noreply', 'no-reply', 'donotreply', 'notifications', 'postmaster', 'mailer-daemon', 'help'].includes(localPart)) {
    return res.json({ ok: true, action: 'ignored-system-inbox', email });
  }
  // Campaign-level attribution: stamp the Instantly campaign as the utm campaign
  // (write-once via writeChannel) so cold-email conversions are reportable per campaign.
  const campaignName = req.body?.campaign_name || req.body?.campaignName || req.body?.campaign?.name || null;
  const utm = campaignName ? { source: 'instantly', medium: 'email', campaign: campaignName } : null;
  try {
    const result = await writeChannel(email, 'cold_email', utm, extractNameFromAny(req.body));
    res.json({ ok: true, ...result });
  } catch (err) {
    console.error('[webhook/instantly]', email, err.response?.data?.message || err.message);
    res.status(500).json({ error: 'hubspot write failed' });
  }
});

// Aircall: call.created or call.ended event → cold_call
// PROVENANCE GATE (Chris's rule): cold_call is a valid ORIGINAL source only when the
// contact was CSV-uploaded (a genuine cold list) and then dialed, OR when the dial
// creates a brand-new contact (dialing a fresh cold number). A contact that already
// arrived some other way (app signup, Clay, form) and is now being dialed is a WARM
// call: record it on latest_source_channel only, never on original.
app.post('/webhook/aircall', async (req, res) => {
  if ((req.query.secret || '') !== (process.env.WEBHOOK_SECRET || '___unset___')) {
    return res.status(401).json({ error: 'unauthorized' });
  }
  // Aircall sends nested contact info; try both contact.email and data.contact.email
  const body = req.body || {};
  const email = (body.data?.contact?.email || body.contact?.email || extractEmailFromAny(body) || '').toLowerCase();
  if (!email) return res.status(400).json({ error: 'could not extract email from payload' });
  // DIRECTION GATE: an INBOUND call is the prospect/customer calling US (support,
  // callbacks, spam) - it is never a cold-call acquisition. Only OUTBOUND dials count.
  const direction = String(body.data?.direction || body.direction || '').toLowerCase();
  try {
    if (direction === 'inbound') {
      const existing = await findContactByEmail(email);
      if (existing) return res.json({ ok: true, contactId: existing.id, action: 'inbound-noop' });
      // Unknown inbound caller with an email = inbound interest.
      const { data } = await api.post('/crm/v3/objects/contacts', { properties: { email, original_source_channel: 'organic_inbound', latest_source_channel: 'organic_inbound' } });
      return res.json({ ok: true, contactId: data.id, action: 'created-inbound', wrote: { original_source_channel: 'organic_inbound' } });
    }
    const existing = await findContactByEmail(email);
    const props = { latest_source_channel: 'cold_call' };
    if (existing) {
      const isColdOrigin = existing.properties.hs_object_source_label === 'IMPORT';
      // Only claim cold_call as ORIGINAL for CSV-origin contacts with no channel yet.
      if (isColdOrigin && !existing.properties.original_source_channel) {
        props.original_source_channel = 'cold_call';
      }
      await api.patch(`/crm/v3/objects/contacts/${existing.id}`, { properties: props });
      return res.json({ ok: true, contactId: existing.id, action: 'updated', warmCall: !props.original_source_channel, wrote: props });
    } else {
      // No existing contact = dialing a fresh number = genuine cold call.
      props.original_source_channel = 'cold_call';
      const { data } = await api.post('/crm/v3/objects/contacts', { properties: { email, ...props } });
      return res.json({ ok: true, contactId: data.id, action: 'created', wrote: props });
    }
  } catch (err) {
    console.error('[webhook/aircall]', email, err.response?.data?.message || err.message);
    res.status(500).json({ error: 'hubspot write failed' });
  }
});

// Sammy app signup form: POST with email + UTMs at signup time
// channel auto-derives from UTMs; defaults to organic_inbound if no UTMs.
app.post('/webhook/signup', async (req, res) => {
  if ((req.query.secret || '') !== (process.env.WEBHOOK_SECRET || '___unset___')) {
    return res.status(401).json({ error: 'unauthorized' });
  }
  const email = extractEmailFromAny(req.body);
  if (!email) return res.status(400).json({ error: 'email required' });
  const utm = req.body.utm || (req.body.utm_source ? { source: req.body.utm_source, medium: req.body.utm_medium, campaign: req.body.utm_campaign } : null);
  const channel = deriveChannelFromUTM(utm) || 'organic_inbound';
  try {
    const result = await writeChannel(email, channel, utm);
    res.json({ ok: true, channel, ...result });
  } catch (err) {
    console.error('[webhook/signup]', email, err.response?.data?.message || err.message);
    res.status(500).json({ error: 'hubspot write failed' });
  }
});

app.get('/refresh', async (req, res) => {
  cache.time = 0;
  refreshCache();
  res.redirect('/');
});

app.get('/', async (req, res) => {
  if (Date.now() - cache.time > CACHE_TTL) refreshCache();
  if (cache.data) {
    const view = req.query.view || 'rep';
    const rep = req.query.rep || '';
    const date = req.query.date || '';
    const range = req.query.range || 'today';
    res.type('html').send(generateHTML(cache.data, { view, rep, date, range }));
  } else {
    res.type('html').send(loadingHTML());
  }
});

// NZ leads synced in with +61 instead of +64: re-check every 30 minutes.
const { runNzPhoneFix } = require('./phone-fix');
async function nzPhoneJob() {
  try { await runNzPhoneFix(api); }
  catch (err) { console.error('[nz-phone] failed:', err.response?.data?.message || err.message); }
}

app.listen(PORT, () => {
  console.log(`Dashboard on :${PORT}`);
  refreshCache();
  nzPhoneJob();
  setInterval(nzPhoneJob, 30 * 60 * 1000);
});
