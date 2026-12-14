// NZ phone fix: inbound syncs (Sammy Setup / EmailBison repliers) default local NZ
// numbers to +61. Find HubSpot contacts whose phone is +61 but is really an NZ
// number and rewrite the country code to +64.

const NZ_NATIONAL = /^(2\d{7,9}|[34679]\d{7})$/; // NZ mobile 02x, NZ landline 03/04/06/07/09

function hasNzSignal(p) {
  const email = (p.email || '').toLowerCase();
  const country = (p.country || '').toLowerCase().trim();
  return /\.nz$/.test(email) || country === 'new zealand' || country === 'nz' ||
    (p.hs_country_region_code || '').toUpperCase() === 'NZ';
}

// Returns the corrected number, or null when no change is needed.
function fixNzPhone(phone, props) {
  if (!phone) return null;
  const compact = String(phone).replace(/[\s().-]/g, '');
  const m = compact.match(/^\+61(\d+)$/);
  if (!m) return null;
  let national = m[1];
  if (national.startsWith('0')) national = national.slice(1);
  // Only contacts that are clearly NZ (.nz email or NZ country). A malformed +61
  // number on an AU contact is left alone: it is a bad number, not an NZ one.
  if (!hasNzSignal(props) || !NZ_NATIONAL.test(national)) return null;
  return '+64 ' + national;
}

async function searchPlus61(api, prop, after) {
  const { data } = await api.post('/crm/v3/objects/contacts/search', {
    filterGroups: [{ filters: [{ propertyName: prop, operator: 'CONTAINS_TOKEN', value: '+61*' }] }],
    properties: ['phone', 'mobilephone', 'email', 'country', 'hs_country_region_code'],
    limit: 100,
    after,
  });
  return data;
}

async function runNzPhoneFix(api, { dryRun = false, log = console.log } = {}) {
  const sleep = (ms) => new Promise(r => setTimeout(r, ms));
  const updates = new Map();
  for (const prop of ['phone', 'mobilephone']) {
    let after;
    do {
      const data = await searchPlus61(api, prop, after);
      for (const c of data.results || []) {
        const fixed = fixNzPhone(c.properties[prop], c.properties);
        if (!fixed) continue;
        const u = updates.get(c.id) || { id: c.id, email: c.properties.email, properties: {}, before: {} };
        u.properties[prop] = fixed;
        u.before[prop] = c.properties[prop];
        updates.set(c.id, u);
      }
      after = data.paging?.next?.after;
      await sleep(250);
    } while (after);
  }
  const list = [...updates.values()];
  for (const u of list) log(`[nz-phone] ${dryRun ? 'would fix' : 'fixing'} ${u.id} ${u.email || ''} ${JSON.stringify(u.before)} -> ${JSON.stringify(u.properties)}`);
  if (!dryRun) {
    for (let i = 0; i < list.length; i += 100) {
      await api.post('/crm/v3/objects/contacts/batch/update', {
        inputs: list.slice(i, i + 100).map(u => ({ id: u.id, properties: u.properties })),
      });
    }
  }
  log(`[nz-phone] ${list.length} contact(s) ${dryRun ? 'to fix' : 'fixed'}`);
  return list;
}

module.exports = { fixNzPhone, runNzPhoneFix };
