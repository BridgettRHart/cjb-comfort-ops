// ═══════════════════════════════════════════════════════════════════════════
//  CJB Comfort — Cloudflare Worker
//  Deploy: cjb-comfort-proxy.bridgettrhart.workers.dev
//  Portal: portal.cjbcomfort.com
//
//  Environment secrets (Cloudflare dashboard → Settings → Variables):
//    AIRTABLE_API_KEY, AIRTABLE_BASE_ID, ANTHROPIC_API_KEY,
//    CALENDLY_TOKEN, RESEND_API_KEY, STRIPE_SECRET_KEY,
//    STRIPE_PUBLISHABLE_KEY, STRIPE_WEBHOOK_SECRET,
//    QUO_API_KEY, WAVE_API_KEY
// ═══════════════════════════════════════════════════════════════════════════

const WAVE_BUSINESS_ID       = 'QnVzaW5lc3M6ODQyOTljZjItODAyNy00NzFiLWE1NGUtOWVmYzZlZjRlNDY1';
const WAVE_INCOME_ACCOUNT_ID = 'QWNjb3VudDo2Mzg1NDYxMDc5MTUzNTU5MTg7QnVzaW5lc3M6ODQyOTljZjItODAyNy00NzFiLWE1NGUtOWVmYzZlZjRlNDY1';
let _waveServiceProductId = null; // cached per Worker instance

const R2_PUBLIC_URL    = 'https://pub-53ca3c753a32459a8ecc3f361afc4ab2.r2.dev';
const APPROVE_BASE_URL = 'https://app.cjbcomfort.com/approve.html';

const RESEND_FROM      = 'CJB Comfort <office@mail.cjbcomfort.com>';
const REPLY_TO_EMAIL   = 'service@cjbcomfort.com'; // customer replies land here
const PORTAL_URL       = 'https://portal.cjbcomfort.com';
const EA_REBATE_CUSTOMER_ID = 'recv1gOnHklRXsfoQ'; // "Efficiency Arizona — HEAR Program" — shared internal billing entity for all EA rebate receivables
const MANAGE_BASE_URL  = 'https://app.cjbcomfort.com/manage.html';
const ADMIN_EMAIL      = 'bridgett@cjbcomfort.com'; // admin notification destination
const OFFICE_PHONE     = '(480) 604-8622';
const OFFICE_PHONE_URL = 'tel:+14806048622';
const QUO_FROM         = '+14806048622'; // ported main number (formerly Telnyx +14808639119)
const GOOGLE_REVIEW_URL = 'https://g.page/r/CUypICY_Qj1PEBM/review';

// White-label: swap these for a different company's branding
const BRAND_NAME    = 'CJB Comfort';
const BRAND_TAGLINE = 'HVAC you can trust';
// Upload a PNG logo to R2 and paste the public URL here.
// Email clients don't render SVG — use PNG or JPG only.
// Leave empty to show BRAND_NAME as text instead.
const BRAND_LOGO_URL = 'https://pub-53ca3c753a32459a8ecc3f361afc4ab2.r2.dev/CJBComfort_2026_logo.png';

// These are loaded from Cloudflare Worker secrets on each request (see fetch handler).
// Declared here so helper functions defined outside fetch() can access them.
let AIRTABLE_BASE_ID = '';
let AIRTABLE_API_KEY = '';
let CALENDLY_TOKEN   = '';
let _ctx = null; // Cloudflare execution context — set per request so logCommunication can use ctx.waitUntil()

const ALLOWED_TABLES = [
  'Customers','Contacts','Properties','Equipment','Jobs',
  'Work Orders','Technicians','Product List',
  'Maintenance Contracts','Invoices','Companies','Quotes','Follow-Ups',
  'EA Projects'
];

const EVENT_TYPE_MAP = {
  'inspection':   'Inspection',
  'maintenance':  'Maintenance',
  'repair':       'Repair',
  'installation': 'Installation',
  'estimate':     'Estimate Only',
  'warranty':     'Warranty'
};

export default {
  async scheduled(event, env, ctx) {
    // Load secrets (same as fetch handler)
    AIRTABLE_BASE_ID = env.AIRTABLE_BASE_ID || AIRTABLE_BASE_ID;
    AIRTABLE_API_KEY = env.AIRTABLE_API_KEY || AIRTABLE_API_KEY;
    _ctx = ctx; // needed so logCommunication can register with ctx.waitUntil()
    ctx.waitUntil(Promise.all([
      sendAppointmentReminders(env),
      checkContractRenewals(env),
      checkOverdueInvoices(env),
      checkResendDomain(env),
    ]));
  },

  async fetch(request, env, ctx) {
    // Load secrets from Cloudflare environment on every request
    AIRTABLE_BASE_ID = env.AIRTABLE_BASE_ID || AIRTABLE_BASE_ID;
    AIRTABLE_API_KEY = env.AIRTABLE_API_KEY || AIRTABLE_API_KEY;
    CALENDLY_TOKEN   = env.CALENDLY_TOKEN   || CALENDLY_TOKEN;
    _ctx = ctx; // make ctx available to logCommunication for ctx.waitUntil()

    const url  = new URL(request.url);
    const path = url.pathname;

    const corsHeaders = {
      'Access-Control-Allow-Origin':  '*',
      'Access-Control-Allow-Methods': 'GET,POST,PATCH,OPTIONS',
      'Access-Control-Allow-Headers': 'Content-Type,Authorization'
    };

    if (request.method === 'OPTIONS') {
      return new Response(null, { headers: corsHeaders });
    }

    // ── Calendly webhook ──────────────────────────────────────────────────
    if (path === '/api/calendly-webhook' && request.method === 'POST') {
      try {
        const body    = await request.json();
        const event   = body.event;
        const payload = body.payload;

        if (event === 'invitee.created') {
          const inviteeName  = payload.name  || 'Unknown';
          const inviteeEmail = (payload.email || '').toLowerCase().trim();
          const inviteePhone = payload.text_reminder_number || '';
          const cancelUrl     = payload.cancel_url     || '';
          const rescheduleUrl = payload.reschedule_url || '';
          // First name for emails: use first word of invitee name
          const firstName = inviteeName.trim().split(' ')[0] || '';

          const eventUri  = payload.event || '';
          const eventUuid = eventUri.split('/').pop();

          let scheduledDate = '';
          let scheduledEnd  = '';
          let eventTypeName = '';
          let calendlyFetchError = '';
          let address = ''; // full address string (used for WO notes + property name)
          let addrStreet = '', addrCity = '', addrState = 'AZ', addrZip = '';

          if (eventUuid) {
            try {
              const evRes = await fetch(`https://api.calendly.com/scheduled_events/${eventUuid}`, {
                headers: { Authorization: `Bearer ${CALENDLY_TOKEN}` }
              });
              const evData = await evRes.json();
              if (evRes.ok) {
                scheduledDate = evData.resource?.start_time || '';
                scheduledEnd  = evData.resource?.end_time   || '';
                eventTypeName = (evData.resource?.name || '').toLowerCase();
                // Calendly location field may carry a full address — parse all parts
                const evLocation = evData.resource?.location?.location || '';
                if (evLocation) {
                  address = evLocation;
                  ({ street: addrStreet, city: addrCity, state: addrState, zip: addrZip } = parseAddressString(evLocation));
                }
              } else {
                calendlyFetchError = `Calendly API ${evRes.status}: ${JSON.stringify(evData)}`;
              }
            } catch (fetchErr) {
              calendlyFetchError = `Calendly fetch error: ${fetchErr.message}`;
            }
          }

          let workOrderType = 'Inspection';
          for (const [key, val] of Object.entries(EVENT_TYPE_MAP)) {
            if (eventTypeName.includes(key)) { workOrderType = val; break; }
          }

          let phone = inviteePhone, unitCount = '', problemDesc = '', leadSource = '', referredBy = '';
          for (const qa of (payload.questions_and_answers || [])) {
            const q = (qa.question || '').toLowerCase();
            const a = (qa.answer   || '').trim();
            if (!a) continue;
            // Match most-specific patterns first to avoid cross-contamination.
            // "known issues" question contains "unit" so must be checked before "how many"
            if (q.includes('known issues') || q.includes('issues you are having')) {
              problemDesc = a;
            } else if (q.includes('how many')) {
              unitCount = a;
            } else if (q.includes('phone')) {
              phone = a;
            } else if (q.includes('service address') || q.includes('address')) {
              // Q&A form collects street only — keep city/state/zip from evLocation if available
              address = a;
              addrStreet = a;
            } else if (q.includes('hear about')) {
              leadSource = a;
            } else if (q.includes('referred by') || q.includes('their name')) {
              referredBy = a;
            }
          }

          // Find or create Customer
          let customerId = null;
          if (inviteeEmail) {
            const custSearch = await airtableGet('Customers', `{Email}="${inviteeEmail}"`);
            if (custSearch.records?.length > 0) {
              customerId = custSearch.records[0].id;
            } else {
              const nameParts = inviteeName.trim().split(' ');
              const newCustFields = {
                'Customer Name': inviteeName,
                'First Name':    nameParts[0] || '',
                'Last Name':     nameParts.slice(1).join(' ') || '',
                'Email':         inviteeEmail,
                'Phone':         phone,
                'Type':          'Residential',
                'Customer Tags': ['Residential'],
                'Lead Source':   (() => {
                  const VALID_SOURCES = ['Calendly','ANGI','Referral – Existing Customer','Other',
                    'Google Search','Google Maps / Reviews','Yelp','Facebook','Nextdoor',
                    'Yard Sign / Truck Wrap','Website / Direct','Manual Entry','Efficiency Arizona','LD12'];
                  const candidates = leadSource ? leadSource.split(',').map(s => s.trim()).filter(Boolean) : [];
                  const matched = candidates.filter(s => VALID_SOURCES.includes(s));
                  return matched.length ? matched : ['Calendly'];
                })(),
                'Active':        true
              };
              if (referredBy) newCustFields['Referred By'] = referredBy;
              const newCust = await airtablePost('Customers', newCustFields);
              customerId = newCust.id;
              // Auto-create primary contact record for new customer
              await airtablePost('Contacts', {
                'Contact Name':       inviteeName,
                'First Name':         nameParts[0] || '',
                'Last Name':          nameParts.slice(1).join(' ') || '',
                'Email':              inviteeEmail,
                'Phone':              phone,
                'Customers':          [newCust.id],
                'Is Primary Contact': true,
                'Active':             true
              });
            }
          }

          // Find or create Property
          let propertyId = null;
          {
            let existingProps = [];
            if (inviteeEmail) {
              const propSearch = await airtableGet('Properties', `{Customer Email}="${inviteeEmail}"`);
              existingProps = propSearch.records || [];
            }

            if (existingProps.length > 0 && (addrStreet || address)) {
              // Match by address so a customer with multiple locations gets separate properties
              const normalize = s => (s || '').toLowerCase().replace(/[,.\s]+/g, ' ').trim();
              const incoming  = normalize(addrStreet || address);
              const matched   = existingProps.find(p => {
                const pAddr = normalize(p.fields['Service Address']);
                return pAddr && (pAddr === incoming || pAddr.includes(incoming) || incoming.includes(pAddr));
              });
              if (matched) {
                propertyId = matched.id; // same address → reuse existing property
              }
              // No address match → fall through to create a new property below
            } else if (existingProps.length === 1 && !address) {
              // No address from booking and only one property on file → use it
              propertyId = existingProps[0].id;
            }
            // Multiple properties + no address → leave unlinked, Bridgett assigns manually

            if (!propertyId && (addrStreet || address)) {
              // Create new property (first booking, or address doesn't match any existing)
              const propFields = {
                'Property Name':   inviteeName + ' — ' + (addrStreet || address),
                'Service Address': addrStreet || address,
                'City':            addrCity,
                'State':           addrState || 'AZ',
                'Zip':             addrZip,
                'Active':          true
              };
              if (inviteeEmail) propFields['Customer Email'] = inviteeEmail;
              if (customerId)   propFields['Customer']       = [customerId];
              const newProp = await airtablePost('Properties', propFields);
              propertyId = newProp.id;
            }
          }

          const noteParts = [];
          if (phone)              noteParts.push('Phone: ' + phone);
          if (unitCount)          noteParts.push('Units: ' + unitCount);
          if (calendlyFetchError) noteParts.push('⚠️ ' + calendlyFetchError);

          // ── Reschedule detection ──────────────────────────────────────────
          // When a customer reschedules via Calendly, a new invitee.created fires
          // with payload.old_invitee pointing back to the original booking.
          // Instead of creating a new WO, find the old one and update it.
          const oldInviteeUri = payload.old_invitee || '';
          if (oldInviteeUri) {
            const oldEventMatch = oldInviteeUri.match(/scheduled_events\/([^/]+)/);
            const oldEventUuid  = oldEventMatch ? oldEventMatch[1] : '';
            const oldEventUri   = oldEventUuid
              ? `https://api.calendly.com/scheduled_events/${oldEventUuid}`
              : '';
            if (oldEventUri) {
              const oldWoSearch = await airtableGet('Work Orders', `{Calendly ID}="${oldEventUri}"`);
              if (oldWoSearch.records?.length > 0) {
                const rescheduleFields = { 'Status': 'Scheduled' };
                if (scheduledDate) rescheduleFields['Scheduled Date']          = scheduledDate;
                if (scheduledEnd)  rescheduleFields['Scheduled End']           = scheduledEnd;
                if (eventUri)      rescheduleFields['Calendly ID']             = eventUri;
                if (cancelUrl)     rescheduleFields['Calendly Cancel URL']     = cancelUrl;
                if (rescheduleUrl) rescheduleFields['Calendly Reschedule URL'] = rescheduleUrl;
                await airtablePatch('Work Orders', oldWoSearch.records[0].id, rescheduleFields);

                // Send rescheduled confirmation email
                if (inviteeEmail && scheduledDate) {
                  const { dateStr, timeStr, endTimeStr } = formatAZDateTime(scheduledDate);
                  const oldWo  = oldWoSearch.records[0].fields;
                  const html   = emailBookingConfirmedHtml({
                    firstName, dateStr, timeStr, endTimeStr,
                    address:            address || (Array.isArray(oldWo['Service Address']) ? oldWo['Service Address'][0] : oldWo['Service Address']) || '',
                    woType:             workOrderType,
                    problemDescription: problemDesc,
                    cancelUrl, rescheduleUrl,
                    isReschedule: true,
                  });
                  const reschedSubject = `Your CJB Comfort appointment has been rescheduled — ${dateStr}`;
                  await sendEmail(env.RESEND_API_KEY, {
                    to:      inviteeEmail,
                    subject: reschedSubject,
                    html,
                  });
                  logCommunication(env, {
                    type:    'Email',
                    trigger: 'Booking Rescheduled',
                    sentTo:  inviteeEmail,
                    subject: reschedSubject,
                  }).catch(() => {});

                  // Reschedule confirmation SMS
                  if (inviteePhone && env.QUO_API_KEY) {
                    const { dateStr: rd, timeStr: rt, endTimeStr: ret } = formatAZDateTime(scheduledDate);
                    const rSmsText = `Hi ${firstName || 'there'} — your CJB Comfort appointment has been rescheduled to ${rd}, ${rt}–${ret}. Questions? Call or text ${OFFICE_PHONE}. – CJB Comfort`;
                    sendSms(env.QUO_API_KEY, inviteePhone, rSmsText)
                      .then(() => logCommunication(env, { type: 'SMS', trigger: 'Booking Rescheduled', sentTo: inviteePhone, subject: 'Reschedule confirmation SMS' }))
                      .catch(e => console.error('Reschedule SMS error:', e));
                  }
                }

                return new Response(JSON.stringify({ ok: true, rescheduled: true }), {
                  headers: { ...corsHeaders, 'Content-Type': 'application/json' }
                });
              }
            }
          }

          // ── New booking (not a reschedule) — create Work Order ────────────
          // Look up the Office technician so Calendly WOs appear in their dispatch column
          let officeTechId = null;
          try {
            const officeSearch = await airtableGet('Technicians', '{Dispatch Role}="Office"');
            if (officeSearch.records?.length > 0) officeTechId = officeSearch.records[0].id;
          } catch(e) {}

          const woFields = {
            'Work Order Name': `${inviteeName} — ${workOrderType}`,
            'Status':          'Scheduled',
            'Work Order Type': workOrderType,
            'Service Mode':    'All Units',
            'Notes':           noteParts.join(' | '),
            'Active':          true
          };
          if (scheduledDate)  woFields['Scheduled Date']          = scheduledDate;
          if (scheduledEnd)   woFields['Scheduled End']           = scheduledEnd;
          if (problemDesc)    woFields['Problem Description']     = problemDesc;
          if (customerId)     woFields['Customer']                = [customerId];
          if (propertyId)     woFields['Property']                = [propertyId];
          if (eventUri)       woFields['Calendly ID']             = eventUri;
          if (cancelUrl)      woFields['Calendly Cancel URL']     = cancelUrl;
          if (rescheduleUrl)  woFields['Calendly Reschedule URL'] = rescheduleUrl;
          if (officeTechId)   woFields['Technician']              = [officeTechId];

          await airtablePost('Work Orders', woFields);

          // Send booking confirmation email
          if (inviteeEmail && scheduledDate) {
            const { dateStr, timeStr, endTimeStr } = formatAZDateTime(scheduledDate);
            const html = emailBookingConfirmedHtml({
              firstName, dateStr, timeStr, endTimeStr,
              address:            address || '',
              woType:             workOrderType,
              problemDescription: problemDesc,
              cancelUrl, rescheduleUrl,
            });
            const bookSubject = `Your CJB Comfort appointment is confirmed — ${dateStr}`;
            await sendEmail(env.RESEND_API_KEY, {
              to:      inviteeEmail,
              subject: bookSubject,
              html,
            });
            logCommunication(env, {
              type:    'Email',
              trigger: 'Booking Confirm',
              sentTo:  inviteeEmail,
              subject: bookSubject,
            }).catch(() => {});

            // Booking confirmation SMS
            if (inviteePhone && env.QUO_API_KEY) {
              const smsText = `Hi ${firstName || 'there'} — your CJB Comfort ${workOrderType || 'appointment'} is confirmed for ${dateStr}, ${timeStr}–${endTimeStr}. Questions? Call or text us at ${OFFICE_PHONE}. – CJB Comfort`;
              sendSms(env.QUO_API_KEY, inviteePhone, smsText)
                .then(() => logCommunication(env, { type: 'SMS', trigger: 'Booking Confirm', sentTo: inviteePhone, subject: 'Booking confirmation SMS' }))
                .catch(e => console.error('Booking SMS error:', e));
            }
          }

          return new Response(JSON.stringify({ ok: true }), {
            headers: { ...corsHeaders, 'Content-Type': 'application/json' }
          });
        }

        if (event === 'invitee.canceled') {
          // If this is a reschedule (not a true cancellation), do nothing —
          // the new invitee.created event will find and update the existing WO.
          const isRescheduled = payload.rescheduled === true || !!payload.new_invitee;
          if (!isRescheduled) {
            // True cancellation — use payload.event (the event URI we stored on the WO)
            const calendlyId = payload.event || payload.uri || '';
            if (calendlyId) {
              const search = await airtableGet('Work Orders', `{Calendly ID}="${calendlyId}"`);
              if (search.records?.length > 0) {
                await airtablePatch('Work Orders', search.records[0].id, { 'Status': 'Cancelled' });
              }
            }
          }
          return new Response(JSON.stringify({ ok: true }), {
            headers: { ...corsHeaders, 'Content-Type': 'application/json' }
          });
        }

        return new Response(JSON.stringify({ ok: true, skipped: true }), {
          headers: { ...corsHeaders, 'Content-Type': 'application/json' }
        });

      } catch (err) {
        // Alert office so webhook failures don't silently drop bookings
        sendEmail(env.RESEND_API_KEY, {
          to: 'service@cjbcomfort.com',
          subject: '⚠️ Calendly webhook error — booking may be missing',
          html: `<p>A Calendly booking webhook failed with the following error:</p><pre>${err.message}\n\n${err.stack || ''}</pre><p>Check Calendly and Airtable for the missing booking and create the Work Order manually if needed.</p>`
        }).catch(() => {});
        return new Response(JSON.stringify({ error: err.message }), {
          status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' }
        });
      }
    }

    // ── Booking confirmation email (admin-scheduled appointments) ────────────
    // Called by CJB_Admin.html spBook() after creating a Work Order manually.
    if (path === '/api/email/booking-confirmed' && request.method === 'POST') {
      try {
        const { email, phone, firstName, scheduledDate, address, woType,
                problemDescription, cancelUrl, rescheduleUrl, techName } = await request.json();
        if (!email || !scheduledDate) {
          return new Response(JSON.stringify({ error: 'email and scheduledDate required' }),
            { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
        }
        const { dateStr, timeStr, endTimeStr } = formatAZDateTime(scheduledDate);
        const html = emailBookingConfirmedHtml({
          firstName, dateStr, timeStr, endTimeStr,
          address: address || '', woType: woType || 'Service Visit',
          problemDescription: problemDescription || '',
          cancelUrl: cancelUrl || '', rescheduleUrl: rescheduleUrl || '',
          techName: techName || '',
        });
        const adminBookSubject = `Your CJB Comfort appointment is confirmed — ${dateStr}`;
        await sendEmail(env.RESEND_API_KEY, {
          to: email,
          subject: adminBookSubject,
          html,
        });
        logCommunication(env, {
          type:    'Email',
          trigger: 'Booking Confirm',
          sentTo:  email,
          subject: adminBookSubject,
        }).catch(() => {});

        // Booking confirmation SMS (admin-scheduled)
        if (phone && env.QUO_API_KEY) {
          const smsText = `Hi ${firstName || 'there'} — your CJB Comfort ${woType || 'appointment'} is confirmed for ${dateStr}, ${timeStr}–${endTimeStr}. Questions? Call or text us at ${OFFICE_PHONE}. – CJB Comfort`;
          sendSms(env.QUO_API_KEY, phone, smsText)
            .then(() => logCommunication(env, { type: 'SMS', trigger: 'Booking Confirm', sentTo: phone, subject: 'Booking confirmation SMS' }))
            .catch(e => console.error('Admin booking SMS error:', e));
        }

        return new Response(JSON.stringify({ ok: true }),
          { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      } catch (err) {
        return new Response(JSON.stringify({ error: err.message }),
          { status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      }
    }

    // ── "On My Way" SMS — technician triggers from field app ─────────────
    if (path === '/api/sms/on-my-way' && request.method === 'POST') {
      try {
        const { phone, firstName, address, techName } = await request.json();
        if (!phone) {
          return new Response(JSON.stringify({ error: 'phone required' }),
            { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
        }
        const custGreet = firstName ? `Hi ${firstName}` : 'Hi there';
        const loc       = address ? ` to ${address}` : '';
        const tech      = techName || 'Your technician';
        const text = `${custGreet} — ${tech} is on the way${loc} and will be there soon. Questions? Call or text us at ${OFFICE_PHONE}. – CJB Comfort`;
        await sendSms(env.QUO_API_KEY, phone, text);
        logCommunication(env, {
          type:    'SMS',
          trigger: 'On My Way',
          sentTo:  phone,
          subject: 'On my way SMS',
        });
        return new Response(JSON.stringify({ ok: true }),
          { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      } catch (err) {
        return new Response(JSON.stringify({ error: err.message }),
          { status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      }
    }

    // ── Appointment manage — customer self-service (cancel / reschedule) ──
    if (path === '/api/appointment/manage' && request.method === 'GET') {
      try {
        const woId = url.searchParams.get('wo');
        if (!woId) return new Response(JSON.stringify({ error: 'wo required' }),
          { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

        const wo = await airtableGetById('Work Orders', woId);
        const f  = wo.fields;
        const status        = f['Status'] || '';
        const scheduledDate = f['Scheduled Date'] || '';

        const isCancelled          = status === 'Cancelled';
        const isComplete           = ['Complete','Invoiced','Paid','In Progress'].includes(status);
        const rescheduleRequested  = !!(f['Reschedule Requested']);

        const apptMs     = scheduledDate ? new Date(scheduledDate).getTime() : 0;
        const cutoffMs   = apptMs - 24 * 60 * 60 * 1000;
        const isPastCutoff = apptMs > 0 && Date.now() > cutoffMs;
        const isPast       = apptMs > 0 && Date.now() > apptMs;

        const { dateStr, timeStr, endTimeStr } = scheduledDate
          ? formatAZDateTime(scheduledDate) : { dateStr:'', timeStr:'', endTimeStr:'' };

        return new Response(JSON.stringify({
          ok: true,
          firstName:           (Array.isArray(f['Customer Name']) ? (f['Customer Name'][0] || '') : (f['Customer Name'] || '')).split(' ')[0] || 'there',
          customerName:        (Array.isArray(f['Customer Name']) ? (f['Customer Name'][0] || '') : (f['Customer Name'] || '')),
          dateStr, timeStr, endTimeStr,
          address:             f['Service Address'] || '',
          woType:              f['Work Order Type'] || 'Service Visit',
          status, isCancelled, isComplete, isPastCutoff, isPast, rescheduleRequested,
        }), { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      } catch (err) {
        return new Response(JSON.stringify({ error: err.message }),
          { status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      }
    }

    if (path === '/api/appointment/cancel' && request.method === 'POST') {
      try {
        const { woId } = await request.json();
        if (!woId) return new Response(JSON.stringify({ error: 'woId required' }),
          { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

        const wo = await airtableGetById('Work Orders', woId);
        const f  = wo.fields;
        const scheduledDate = f['Scheduled Date'] || '';
        const apptMs   = scheduledDate ? new Date(scheduledDate).getTime() : 0;
        const cutoffMs = apptMs - 24 * 60 * 60 * 1000;
        if (apptMs && Date.now() > cutoffMs) {
          return new Response(JSON.stringify({ error: 'past_cutoff' }),
            { status: 403, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
        }

        await airtablePatch('Work Orders', woId, { 'Status': 'Cancelled' });

        const { dateStr, timeStr } = scheduledDate
          ? formatAZDateTime(scheduledDate) : { dateStr: '', timeStr: '' };
        const customerName = (Array.isArray(f['Customer Name']) ? (f['Customer Name'][0] || '') : (f['Customer Name'] || '')) || 'A customer';
        await sendEmail(env.RESEND_API_KEY, {
          to:      ADMIN_EMAIL,
          subject: `❌ Cancellation: ${customerName} — ${dateStr || 'upcoming appointment'}`,
          html:    emailAdminAlertHtml({ type: 'cancel', customerName,
                     dateStr, timeStr, address: f['Service Address'] || '',
                     woType: f['Work Order Type'] || 'appointment' }),
        });

        return new Response(JSON.stringify({ ok: true }),
          { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      } catch (err) {
        return new Response(JSON.stringify({ error: err.message }),
          { status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      }
    }

    if (path === '/api/appointment/reschedule-request' && request.method === 'POST') {
      try {
        const { woId } = await request.json();
        if (!woId) return new Response(JSON.stringify({ error: 'woId required' }),
          { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

        const wo = await airtableGetById('Work Orders', woId);
        const f  = wo.fields;
        const scheduledDate = f['Scheduled Date'] || '';
        const apptMs   = scheduledDate ? new Date(scheduledDate).getTime() : 0;
        const cutoffMs = apptMs - 24 * 60 * 60 * 1000;
        if (apptMs && Date.now() > cutoffMs) {
          return new Response(JSON.stringify({ error: 'past_cutoff' }),
            { status: 403, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
        }

        await airtablePatch('Work Orders', woId, { 'Reschedule Requested': true });

        const { dateStr, timeStr } = scheduledDate
          ? formatAZDateTime(scheduledDate) : { dateStr: '', timeStr: '' };
        const customerName = (Array.isArray(f['Customer Name']) ? (f['Customer Name'][0] || '') : (f['Customer Name'] || '')) || 'A customer';
        await sendEmail(env.RESEND_API_KEY, {
          to:      ADMIN_EMAIL,
          subject: `🔄 Reschedule Request: ${customerName} — ${dateStr || 'upcoming appointment'}`,
          html:    emailAdminAlertHtml({ type: 'reschedule', customerName,
                     dateStr, timeStr, address: f['Service Address'] || '',
                     woType: f['Work Order Type'] || 'appointment' }),
        });

        return new Response(JSON.stringify({ ok: true }),
          { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      } catch (err) {
        return new Response(JSON.stringify({ error: err.message }),
          { status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      }
    }

    // ── Calendly webhook diagnostic ───────────────────────────────────────
    if (path === '/api/calendly-debug' && request.method === 'GET') {
      try {
        const meRes  = await fetch('https://api.calendly.com/users/me', {
          headers: { Authorization: `Bearer ${CALENDLY_TOKEN}` }
        });
        const meData = await meRes.json();
        const orgUri  = meData.resource?.current_organization;
        const userUri = meData.resource?.uri;
        if (!meRes.ok) return new Response(JSON.stringify({ error: 'Calendly token invalid', detail: meData }), { headers: corsHeaders });

        const [orgList, userList] = await Promise.all([
          fetch(`https://api.calendly.com/webhook_subscriptions?organization=${encodeURIComponent(orgUri)}&scope=organization`, { headers: { Authorization: `Bearer ${CALENDLY_TOKEN}` } }).then(r => r.json()),
          fetch(`https://api.calendly.com/webhook_subscriptions?organization=${encodeURIComponent(orgUri)}&user=${encodeURIComponent(userUri)}&scope=user`, { headers: { Authorization: `Bearer ${CALENDLY_TOKEN}` } }).then(r => r.json()),
        ]);
        const listData = { org_scope: orgList.collection || [], user_scope: userList.collection || [] };
        return new Response(JSON.stringify({ user: userUri, org: orgUri, webhooks: listData }, null, 2), {
          headers: { ...corsHeaders, 'Content-Type': 'application/json' }
        });
      } catch (err) {
        return new Response(JSON.stringify({ error: err.message }), { status: 500, headers: corsHeaders });
      }
    }

    // ── Calendly webhook registration (one-time) ───────────────────────────
    if (path === '/api/setup-calendly-webhook' && request.method === 'GET') {
      try {
        const meRes  = await fetch('https://api.calendly.com/users/me', {
          headers: { Authorization: `Bearer ${CALENDLY_TOKEN}` }
        });
        const meData = await meRes.json();
        const orgUri  = meData.resource?.current_organization;
        const userUri = meData.resource?.uri;

        const whRes = await fetch('https://api.calendly.com/webhook_subscriptions', {
          method: 'POST',
          headers: { Authorization: `Bearer ${CALENDLY_TOKEN}`, 'Content-Type': 'application/json' },
          body: JSON.stringify({
            url:          'https://cjb-comfort-proxy.bridgettrhart.workers.dev/api/calendly-webhook',
            events:       ['invitee.created', 'invitee.canceled'],
            organization: orgUri,
            user:         userUri,
            scope:        'user'
          })
        });
        const whData = await whRes.json();
        return new Response(
          whRes.ok ? 'SUCCESS — Calendly webhook registered!' : 'Error: ' + JSON.stringify(whData),
          { headers: corsHeaders }
        );
      } catch (err) {
        return new Response('Error: ' + err.message, { status: 500, headers: corsHeaders });
      }
    }

    // ── Airtable schema meta (select field options) ───────────────────────
    if (path === '/api/meta/tables' && request.method === 'GET') {
      const res = await fetch(
        `https://api.airtable.com/v0/meta/bases/${AIRTABLE_BASE_ID}/tables`,
        { headers: { Authorization: `Bearer ${AIRTABLE_API_KEY}` } }
      );
      const body = await res.text();
      return new Response(body, {
        status: res.status,
        headers: { ...corsHeaders, 'Content-Type': 'application/json' }
      });
    }

    // ── Wave setup diagnostic ─────────────────────────────────────────────
    if (path === '/api/wave-setup' && request.method === 'GET') {
      const WAVE_KEY = env.WAVE_API_KEY;
      if (!WAVE_KEY) return new Response(JSON.stringify({ error: 'WAVE_API_KEY not set' }), {
        status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' }
      });
      try {
        const data = await waveQuery(WAVE_KEY, `{
          businesses(page: 1, pageSize: 5) {
            edges { node { id name } }
          }
        }`);
        const bizId = data.businesses.edges[0]?.node.id;
        const bizName = data.businesses.edges[0]?.node.name;

        const detail = await waveQuery(WAVE_KEY, `
          query($bizId: ID!) {
            business(id: $bizId) {
              products(page: 1, pageSize: 50) {
                edges { node { id name isArchived defaultSalesTaxes { id name } } }
              }
              accounts(subtypes: [INCOME]) {
                edges { node { id name subtype { value } } }
              }
            }
          }`, { bizId });

        return new Response(JSON.stringify({
          businessId: bizId,
          businessName: bizName,
          products: detail.business.products.edges.map(e => e.node),
          incomeAccounts: detail.business.accounts.edges.map(e => e.node)
        }, null, 2), { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      } catch (err) {
        return new Response(JSON.stringify({ error: err.message }), {
          status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' }
        });
      }
    }

    // ── Customer estimate approval page — fetch details ──────────────────
    if (path === '/api/approve' && request.method === 'GET') {
      try {
        const reqUrl = new URL(request.url);
        const woId   = reqUrl.searchParams.get('wo');
        const qtParam = reqUrl.searchParams.get('qt') || ''; // replacement quote ID for dual estimates
        if (!woId) return new Response(JSON.stringify({ error: 'Missing wo parameter' }), { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

        const wo       = await airtableGetById('Work Orders', woId);
        const woFields = wo.fields;
        // Use the explicit quote ID if provided (dual estimate replacement option); otherwise fall back to WO's primary quote
        const stripeQuoteId = qtParam || woFields['Stripe Quote ID'] || '';
        const STRIPE_KEY    = env.STRIPE_SECRET_KEY;

        let lineItems   = [];
        let description = '';
        let photoUrls   = [];

        if (stripeQuoteId && STRIPE_KEY) {
          try {
            const quote = await stripeGet(STRIPE_KEY, `/v1/quotes/${stripeQuoteId}`);
            description = quote.description || '';
            const liRes = await stripeGet(STRIPE_KEY, `/v1/quotes/${stripeQuoteId}/line_items?limit=100`);
            lineItems = (liRes.data || []).map(li => ({
              name:      li.description || 'Service',
              qty:       li.quantity    || 1,
              unitPrice: (li.price?.unit_amount || 0) / 100,
              amount:    (li.amount_total || li.amount_subtotal || 0) / 100
            }));
          } catch (stripeErr) {
            // non-fatal — page still loads
          }
        }

        // Pull photo URLs from Airtable Quote record (stored in Notes with ---PHOTOS--- delimiter)
        if (stripeQuoteId) {
          try {
            const qSearch = await airtableGet('Quotes', `{Stripe Quote ID}="${stripeQuoteId}"`);
            const atQ = qSearch.records?.[0];
            if (atQ) {
              const qNotes = atQ.fields['Notes'] || '';
              const photosIdx = qNotes.indexOf('---PHOTOS---');
              if (photosIdx !== -1) {
                photoUrls = qNotes.slice(photosIdx + 12).trim().split('\n').filter(Boolean);
              }
            }
          } catch (e) { /* non-fatal */ }
        }

        const total = lineItems.reduce((s, li) => s + li.amount, 0);
        return new Response(JSON.stringify({
          ok:           true,
          customerName: (Array.isArray(woFields['Customer Name']) ? (woFields['Customer Name'][0] || '') : (woFields['Customer Name'] || '')) || 'Customer',
          woNumber:     woFields['Work Order ID']  || '',
          status:       woFields['Status']         || '',
          description,
          lineItems,
          total,
          photoUrls,
          stripeQuoteId
        }), { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      } catch (err) {
        return new Response(JSON.stringify({ error: err.message }), { status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      }
    }

    // ── Customer estimate approval page — record decision ─────────────────
    if (path === '/api/approve' && request.method === 'POST') {
      try {
        const body0 = await request.json();
        const { woId, decision } = body0;
        const qt = body0.qt || ''; // explicit quote ID for dual-estimate replacement option
        if (!woId || !decision) return new Response(JSON.stringify({ error: 'Missing woId or decision' }), { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

        // Don't overwrite Invoiced/Paid — the service call is already closed;
        // the new Repair/Install WO created by the quote.accepted webhook is the follow-up.
        const wo0 = await airtableGetById('Work Orders', woId);
        const currentStatus = wo0.fields['Status'] || '';
        const newStatus = decision === 'approved' ? 'Estimate Approved' : 'Estimate Declined';
        if (!['Invoiced','Paid'].includes(currentStatus)) {
          await airtablePatch('Work Orders', woId, { 'Status': newStatus });
        }

        // Send confirmation email to customer (non-fatal)
        if (env.RESEND_API_KEY) {
          try {
            const wo = await airtableGetById('Work Orders', woId);
            const custIds = wo.fields['Customer'] || [];
            if (custIds.length) {
              const cust      = await airtableGetById('Customers', custIds[0]);
              const custEmail = (cust.fields['Email'] || '').trim();
              const custName  = cust.fields['Customer Name'] || 'Customer';
              if (custEmail) {
                await sendEmail(env.RESEND_API_KEY, {
                  to:      custEmail,
                  subject: decision === 'approved'
                    ? 'Estimate Approved — CJB Comfort Will Proceed'
                    : 'Your Response Has Been Recorded — CJB Comfort',
                  html: emailApprovalHtml({ customerName: custName, approved: decision === 'approved' })
                });
              }
            }
          } catch (emailErr) {
            console.error('Approval email failed (non-fatal):', emailErr.message);
          }
        }

        // Determine which Stripe quote ID to act on:
        // - If qt is provided, use it (dual estimate: customer chose a specific option)
        // - Otherwise fall back to the WO's primary Stripe Quote ID
        const wo1 = await airtableGetById('Work Orders', woId);
        const primaryQuoteId = wo1.fields['Stripe Quote ID'] || '';
        const activeQuoteId  = qt || primaryQuoteId;

        // Update the matching Airtable Quote record
        try {
          const allQuoteLinks = wo1.fields['Quotes'] || [];
          if (allQuoteLinks.length) {
            const atStatus = decision === 'approved' ? 'Accepted' : 'Declined';
            if (activeQuoteId) {
              // Find the Airtable Quote record whose Stripe Quote ID matches
              const atQ = await airtableGet('Quotes', `{Stripe Quote ID}="${activeQuoteId}"`);
              const matchRec = atQ.records?.[0];
              if (matchRec) {
                await airtablePatch('Quotes', matchRec.id, { 'Status': atStatus });
              } else {
                // Fallback: update first linked quote
                await airtablePatch('Quotes', allQuoteLinks[0], { 'Status': atStatus });
              }
            } else {
              await airtablePatch('Quotes', allQuoteLinks[0], { 'Status': atStatus });
            }
          }
        } catch (e) { /* non-fatal */ }

        // Accept/cancel Stripe quotes (non-fatal)
        if (env.STRIPE_SECRET_KEY) {
          try {
            if (activeQuoteId) {
              const endpoint = decision === 'approved' ? 'accept' : 'cancel';
              await stripePost(env.STRIPE_SECRET_KEY, `/v1/quotes/${activeQuoteId}/${endpoint}`, {});
            }
            // For dual estimates: cancel the OTHER quote when one is approved or declined
            if (qt && primaryQuoteId && qt !== primaryQuoteId && decision === 'approved') {
              // Customer chose replacement (qt) — cancel the repair (primary) quote
              await stripePost(env.STRIPE_SECRET_KEY, `/v1/quotes/${primaryQuoteId}/cancel`, {}).catch(() => {});
            } else if (!qt && primaryQuoteId && decision === 'approved') {
              // Customer chose repair (primary) — cancel any replacement quotes linked to this WO
              const allLinkedQuotes = wo1.fields['Quotes'] || [];
              if (allLinkedQuotes.length > 1) {
                for (const qRecId of allLinkedQuotes) {
                  try {
                    const qRec = await airtableGetById('Quotes', qRecId);
                    const sId = qRec.fields['Stripe Quote ID'] || '';
                    if (sId && sId !== primaryQuoteId) {
                      await stripePost(env.STRIPE_SECRET_KEY, `/v1/quotes/${sId}/cancel`, {}).catch(() => {});
                    }
                  } catch(e) {}
                }
              }
            }
          } catch (e) { /* non-fatal */ }
        }

        return new Response(JSON.stringify({ ok: true, status: newStatus }), { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      } catch (err) {
        return new Response(JSON.stringify({ error: err.message }), { status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      }
    }

    // ── Notify a customer a no-charge visit is complete — no Stripe/Invoice object ──
    // For jobs flagged "No Invoice Needed" (warranty, no-charge, or billed on a
    // different Work Order) — this is the only customer-facing action they need,
    // instead of creating a $0 invoice just to trigger a notification.
    if (path === '/api/wo/send-status-update' && request.method === 'POST') {
      try {
        const { workOrderId } = await request.json();
        if (!workOrderId) return new Response(JSON.stringify({ error: 'Missing workOrderId' }), { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

        const wo = await airtableGetById('Work Orders', workOrderId);
        const wf = wo.fields;
        const custIds = wf['Customer'] || [];
        if (!custIds.length) return new Response(JSON.stringify({ error: 'Work Order has no linked Customer' }), { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

        const cust      = await airtableGetById('Customers', custIds[0]);
        const custEmail = (cust.fields['Email'] || '').trim();
        const custPhone = (cust.fields['Phone'] || '').trim();
        const custName  = cust.fields['Customer Name'] || 'there';
        const custFirst = custName.trim().split(' ')[0] || 'there';

        const addrParts = [wf['Service Address'], wf['City']].filter(Boolean);
        const address   = addrParts.join(', ');
        const woType    = wf['Work Order Type'] || '';

        // Pull Work Performed from the linked Job(s) alongside the WO's own
        // Problem Description — same Reported/Work performed labeling used on
        // invoice notes, so the two stay consistent.
        const jobIds = wf['Jobs'] || [];
        let workPerformed = '';
        if (jobIds.length) {
          const jobs = await Promise.all(jobIds.map(id => airtableGetById('Jobs', id).catch(() => null)));
          workPerformed = jobs.filter(Boolean).map(j => j.fields['Work Performed']).filter(Boolean).join('\n\n');
        }
        const summaryParts = [];
        if (wf['Problem Description']) summaryParts.push(`Reported: ${wf['Problem Description']}`);
        if (workPerformed)             summaryParts.push(`Work performed: ${workPerformed}`);
        const summary = summaryParts.join('\n\n');

        if (!custEmail && !custPhone) {
          return new Response(JSON.stringify({ error: 'Customer has no email or phone on file' }), { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
        }

        if (custEmail && env.RESEND_API_KEY) {
          const subject = 'Your CJB Comfort service call is complete';
          await sendEmail(env.RESEND_API_KEY, {
            to: custEmail, subject,
            html: emailServiceCompleteHtml({ customerName: custFirst, woType, address, summary }),
          });
          logCommunication(env, { type: 'Email', trigger: 'Service Complete (No Invoice)', sentTo: custEmail, subject, customerId: custIds[0], workOrderId }).catch(() => {});
        }

        if (custPhone && env.QUO_API_KEY) {
          const smsText = `Hi ${custFirst} — your CJB Comfort service call${address ? ` at ${address}` : ''} is complete, no charge. Questions? Call or text ${OFFICE_PHONE}. – CJB Comfort`;
          await sendSms(env.QUO_API_KEY, custPhone, smsText);
          logCommunication(env, { type: 'SMS', trigger: 'Service Complete (No Invoice)', sentTo: custPhone, subject: 'Service complete SMS', customerId: custIds[0], workOrderId }).catch(() => {});
        }

        await airtablePatch('Work Orders', workOrderId, { 'Status Update Sent': true });

        return new Response(JSON.stringify({ ok: true }), { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      } catch (err) {
        return new Response(JSON.stringify({ error: err.message }), { status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      }
    }

    // ── Email a Visit Report to the customer ─────────────────────────────────
    if (path === '/api/wo/send-visit-report' && request.method === 'POST') {
      try {
        const { workOrderId } = await request.json();
        if (!workOrderId) return new Response(JSON.stringify({ error: 'Missing workOrderId' }), { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

        const wo = await airtableGetById('Work Orders', workOrderId);
        const wf = wo.fields;

        const custIds = wf['Customer'] || [];
        if (!custIds.length) return new Response(JSON.stringify({ error: 'No customer linked to this Work Order' }), { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

        const cust      = await airtableGetById('Customers', custIds[0]);
        const custEmail = (cust.fields['Email'] || '').trim();
        if (!custEmail) return new Response(JSON.stringify({ error: 'Customer has no email address on file' }), { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

        const custName  = cust.fields['Customer Name'] || 'Valued Customer';
        const custFirst = custName.trim().split(' ')[0] || 'there';
        const address   = [wf['Service Address'], wf['City'], wf['State']].filter(Boolean).join(', ');
        const woDate    = wf['Scheduled Date'] ? new Date(wf['Scheduled Date']).toLocaleDateString('en-US', { weekday:'long', month:'long', day:'numeric', year:'numeric' }) : '';
        const woType    = wf['Work Order Type'] || 'Service Visit';
        const problemDesc = wf['Problem Description'] || '';

        // Fetch linked jobs and equipment names
        const jobIds = wf['Jobs'] || [];
        let jobSections = '';
        if (jobIds.length) {
          const jobs = await Promise.all(jobIds.map(id => airtableGetById('Jobs', id).catch(() => null)));
          const jobBlocks = await Promise.all(jobs.filter(Boolean).map(async j => {
            const jf = j.fields || {};
            const eqId   = (jf['Equipment'] || [])[0] || null;
            let eqName   = '';
            if (eqId) {
              const eq = await airtableGetById('Equipment', eqId).catch(() => null);
              eqName = eq?.fields?.['Equipment Name'] || '';
            }
            const workPerformed   = jf['Work Performed'] || '';
            const diagnosis       = jf['Diagnosis'] || '';
            const recommendations = jf['Recommendations'] || '';
            const parts = [];
            if (eqName)          parts.push(`<h3 style="margin:0 0 8px;font-size:15px;color:#1a1a1a;">${eqName}</h3>`);
            if (diagnosis)       parts.push(`<p style="margin:6px 0 2px;font-size:11px;font-weight:700;text-transform:uppercase;letter-spacing:0.5px;color:#888;">Diagnosis</p><p style="margin:0;line-height:1.6;white-space:pre-wrap;">${diagnosis}</p>`);
            if (workPerformed)   parts.push(`<p style="margin:10px 0 2px;font-size:11px;font-weight:700;text-transform:uppercase;letter-spacing:0.5px;color:#888;">Work Performed</p><p style="margin:0;line-height:1.6;white-space:pre-wrap;">${workPerformed}</p>`);
            if (recommendations) parts.push(`<p style="margin:10px 0 2px;font-size:11px;font-weight:700;text-transform:uppercase;letter-spacing:0.5px;color:#888;">Recommendations</p><p style="margin:0;line-height:1.6;white-space:pre-wrap;">${recommendations}</p>`);
            if (!parts.length) return '';
            return `<div style="padding:16px 0;border-bottom:1px solid #e5e5e5;">${parts.join('')}</div>`;
          }));
          jobSections = jobBlocks.filter(Boolean).join('');
        }

        const html = `<!DOCTYPE html>
<html><head><meta charset="UTF-8"></head><body style="margin:0;padding:0;background:#f3f4f6;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif;">
<div style="max-width:600px;margin:32px auto;background:#fff;border-radius:10px;overflow:hidden;box-shadow:0 2px 8px rgba(0,0,0,.08);">
  <div style="background:#c81f25;padding:24px 32px;text-align:left;">
    <img src="${BRAND_LOGO_URL}" alt="CJB Comfort" style="height:48px;width:auto;display:block;">
  </div>
  <div style="padding:32px;">
    <p style="margin:0 0 20px;font-size:15px;line-height:1.6;color:#1a1a1a;">Hi ${custFirst},</p>
    <p style="margin:0 0 24px;font-size:15px;line-height:1.6;color:#333;">Thank you for trusting us with your HVAC needs. Here's a summary of your ${woType.toLowerCase()} visit${woDate ? ' on ' + woDate : ''}${address ? ' at ' + address : ''}.</p>
    ${problemDesc ? `<div style="background:#f7f7f7;border-radius:8px;padding:16px 20px;margin-bottom:24px;"><p style="margin:0 0 6px;font-size:11px;font-weight:700;text-transform:uppercase;letter-spacing:0.5px;color:#888;">Reason for Visit</p><p style="margin:0;font-size:14px;line-height:1.6;color:#333;">${problemDesc}</p></div>` : ''}
    ${jobSections ? `<p style="margin:0 0 12px;font-size:11px;font-weight:700;text-transform:uppercase;letter-spacing:1px;color:#888;">Work Summary</p>${jobSections}` : ''}
    <p style="margin:28px 0 0;font-size:14px;line-height:1.6;color:#555;">If you have any questions, please don't hesitate to call or text us at (480) 604-8622 or reply to this email.</p>
    <p style="margin:16px 0 0;font-size:14px;color:#555;">Thank you,<br><strong>CJB Comfort</strong></p>
  </div>
  <div style="background:#f7f7f7;padding:16px 32px;text-align:center;font-size:11px;color:#aaa;">
    CJB Comfort · (480) 604-8622 · service@cjbcomfort.com
  </div>
</div>
</body></html>`;

        await sendEmail(env.RESEND_API_KEY, {
          to: custEmail,
          subject: `Your CJB Comfort visit report — ${woDate || woType}`,
          html,
        });

        logCommunication(env, { type: 'Email', trigger: 'Visit Report', sentTo: custEmail, subject: `Visit Report — ${woDate || woType}`, customerId: custIds[0], workOrderId }).catch(() => {});

        return new Response(JSON.stringify({ ok: true }), { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      } catch (err) {
        return new Response(JSON.stringify({ error: err.message }), { status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      }
    }

    // ── Convert an approved estimate into a real Job Work Order ────────────
    // Single source of truth for this business rule — any client (admin app,
    // future mobile/automations) gets the same correct linking every time,
    // instead of each client having to remember to set both links itself.
    if (path === '/api/convert-to-job' && request.method === 'POST') {
      try {
        const { woId, quoteId } = await request.json();
        if (!woId) return new Response(JSON.stringify({ error: 'Missing woId' }), { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

        const estWO = await airtableGetById('Work Orders', woId);
        const f = estWO.fields;
        const custName = Array.isArray(f['Customer Name']) ? f['Customer Name'][0] : (f['Customer Name'] || 'Customer');
        const custId        = (f['Customer'] || [])[0] || null;
        const propId        = (f['Property'] || [])[0] || null;
        const techIds       = (f['Technician'] || []);
        const equipIds      = (f['Specific Equipment'] || []);
        const priority      = f['Priority'] || null;
        const schedDate     = f['Scheduled Date'] || null;
        const stripeQuoteId = (f['Stripe Quote ID'] || '').trim();
        const today         = new Date().toLocaleDateString('en-US', { month: 'short', day: 'numeric', year: 'numeric' });

        const jobFields = {
          'Work Order Name': `${custName} — Job — ${today}`,
          'Work Order Type': 'Repair',
          'Status':          'Scheduled',
          'Active':          true,
          'Internal Notes':  `Converted from estimate: ${f['Work Order Name'] || woId}`,
          'Source Estimate': [woId],
        };
        if (custId)        jobFields['Customer']          = [custId];
        if (propId)        jobFields['Property']          = [propId];
        if (techIds.length) jobFields['Technician']       = techIds;
        if (equipIds.length) jobFields['Specific Equipment'] = equipIds;
        if (priority)      jobFields['Priority']          = priority;
        if (schedDate)     jobFields['Scheduled Date']    = schedDate;
        if (stripeQuoteId) jobFields['Stripe Quote ID']   = stripeQuoteId;

        const newJobWO = await airtablePost('Work Orders', jobFields);

        // Patch the originating Quote's direct Job link, so the Estimates tab can
        // resolve the live job status in one hop instead of inferring it. Resolve
        // the quote record from the request if given, else from the WO's own link.
        const quoteRecordId = quoteId || (f['Quotes'] || [])[0] || null;
        if (quoteRecordId) {
          try { await airtablePatch('Quotes', quoteRecordId, { 'Job': [newJobWO.id] }); }
          catch (e) { /* non-fatal — job is created either way */ }
        }

        return new Response(JSON.stringify({ ok: true, id: newJobWO.id }), { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      } catch (err) {
        return new Response(JSON.stringify({ error: err.message }), { status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      }
    }

    // ── Stripe quote PDF proxy ────────────────────────────────────────────
    if (path === '/api/quote-pdf' && request.method === 'GET') {
      try {
        const reqUrl = new URL(request.url);
        const woId   = reqUrl.searchParams.get('wo');
        if (!woId) return new Response('Missing wo parameter', { status: 400 });

        const wo          = await airtableGetById('Work Orders', woId);
        const quoteId     = wo.fields['Stripe Quote ID'];
        if (!quoteId) return new Response('No quote found for this work order', { status: 404 });

        const STRIPE_KEY  = env.STRIPE_SECRET_KEY;
        const pdfRes      = await fetch(`https://files.stripe.com/v1/quotes/${quoteId}/pdf`, {
          headers: { 'Authorization': `Bearer ${STRIPE_KEY}` }
        });
        if (!pdfRes.ok) return new Response('Could not retrieve PDF from Stripe', { status: 502 });

        return new Response(pdfRes.body, {
          headers: {
            'Content-Type':        'application/pdf',
            'Content-Disposition': `inline; filename="CJB-Comfort-Estimate.pdf"`,
            'Access-Control-Allow-Origin': '*'
          }
        });
      } catch (err) {
        return new Response(err.message, { status: 500 });
      }
    }

    // ── Job photo upload → R2 ─────────────────────────────────────────────
    if (path === '/api/upload-photo' && request.method === 'POST') {
      try {
        if (!env.PHOTOS_BUCKET) throw new Error('PHOTOS_BUCKET not configured');
        const form  = await request.formData();
        const files = form.getAll('image');
        if (!files.length) throw new Error('No images provided');
        const urls = [];
        for (const file of files) {
          const buf       = await file.arrayBuffer();
          const mediaType = file.type || 'image/jpeg';
          const ext       = mediaType.includes('png') ? 'png' : mediaType.includes('webp') ? 'webp' : 'jpg';
          const key       = `jobs/${Date.now()}-${Math.random().toString(36).slice(2)}.${ext}`;
          await env.PHOTOS_BUCKET.put(key, buf, { httpMetadata: { contentType: mediaType } });
          urls.push(`${R2_PUBLIC_URL}/${key}`);
        }
        return new Response(JSON.stringify({ ok: true, urls }), {
          headers: { ...corsHeaders, 'Content-Type': 'application/json' }
        });
      } catch (err) {
        return new Response(JSON.stringify({ error: err.message }), {
          status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' }
        });
      }
    }

    // ── Equipment data-tag extraction (Claude Vision + R2 upload) ────────
    if (path === '/api/extract-tag' && request.method === 'POST') {
      try {
        const ANTHROPIC_KEY = env.ANTHROPIC_API_KEY;
        if (!ANTHROPIC_KEY) throw new Error('ANTHROPIC_API_KEY not configured');
        if (!env.PHOTOS_BUCKET) throw new Error('PHOTOS_BUCKET R2 binding not configured');

        const form        = await request.formData();
        const imageFile   = form.get('image');
        if (!imageFile) throw new Error('No image file provided');

        const arrayBuffer = await imageFile.arrayBuffer();
        const mediaType   = imageFile.type || 'image/jpeg';
        const ext         = mediaType.includes('png') ? 'png' : mediaType.includes('webp') ? 'webp' : 'jpg';
        const photoKey    = `equipment/${Date.now()}-${Math.random().toString(36).slice(2)}.${ext}`;

        // Upload to R2
        await env.PHOTOS_BUCKET.put(photoKey, arrayBuffer, {
          httpMetadata: { contentType: mediaType }
        });
        const photoUrl = `${R2_PUBLIC_URL}/${photoKey}`;

        // Convert to base64 for Claude
        const base64 = arrayBufferToBase64(arrayBuffer);

        // Call Claude Vision
        const claudeRes = await fetch('https://api.anthropic.com/v1/messages', {
          method: 'POST',
          headers: {
            'Content-Type':    'application/json',
            'x-api-key':       ANTHROPIC_KEY,
            'anthropic-version': '2023-06-01',
          },
          body: JSON.stringify({
            model:      'claude-opus-4-5',
            max_tokens: 512,
            messages: [{
              role: 'user',
              content: [
                {
                  type: 'image',
                  source: { type: 'base64', media_type: mediaType, data: base64 }
                },
                {
                  type: 'text',
                  text: `This is a photo of an HVAC equipment data tag or nameplate. Extract all visible information and return ONLY a JSON object with exactly these keys (use null for anything not clearly visible):

{
  "brand": "manufacturer name",
  "model": "model number",
  "serial": "serial number",
  "equipmentType": "one of: WSHP, Split System, Package Unit, Mini Split, RTU, Air Handler, Condenser, Furnace, Heat Pump, Boiler, Chiller, Evaporative Cooler, Other",
  "refrigerantType": "e.g. R-410A, R-22, R-32, R-454B, R-407C — or null",
  "capacityTons": <number or null — from BTU/h ÷ 12000 or direct ton rating, round to nearest 0.5>,
  "voltage": "e.g. 208/230V or null",
  "manufactureYear": <4-digit year or null — check serial number date codes if no explicit year>
}

Return ONLY the raw JSON object. No markdown, no explanation.`
                }
              ]
            }]
          })
        });

        if (!claudeRes.ok) {
          const errText = await claudeRes.text();
          throw new Error('Claude API error: ' + errText.slice(0, 200));
        }

        const claudeData = await claudeRes.json();
        const rawText    = claudeData.content?.[0]?.text || '{}';
        let extracted    = {};
        try {
          const cleaned = rawText.replace(/^```(?:json)?\s*/i, '').replace(/\s*```$/, '').trim();
          extracted = JSON.parse(cleaned);
        } catch {
          extracted = { _parseError: rawText };
        }

        return new Response(JSON.stringify({ photoUrl, extracted }), {
          headers: { ...corsHeaders, 'Content-Type': 'application/json' }
        });
      } catch (err) {
        return new Response(JSON.stringify({ error: err.message }), {
          status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' }
        });
      }
    }

    // ── Stripe Webhook — invoice.paid ────────────────────────────────────
    if (path === '/api/stripe-webhook' && request.method === 'POST') {
      try {
        const rawBody      = await request.text();
        const sigHeader    = request.headers.get('Stripe-Signature') || '';
        const webhookSecret = env.STRIPE_WEBHOOK_SECRET;

        // Verify signature if secret is configured
        if (webhookSecret && sigHeader) {
          const parts = Object.fromEntries(sigHeader.split(',').map(p => { const [k,...v] = p.split('='); return [k, v.join('=')]; }));
          const t = parts.t; const v1 = parts.v1;
          if (!t || !v1) throw new Error('Invalid Stripe-Signature header');
          const key     = await crypto.subtle.importKey('raw', new TextEncoder().encode(webhookSecret), { name: 'HMAC', hash: 'SHA-256' }, false, ['sign']);
          const signed  = await crypto.subtle.sign('HMAC', key, new TextEncoder().encode(`${t}.${rawBody}`));
          const computed = Array.from(new Uint8Array(signed)).map(b => b.toString(16).padStart(2, '0')).join('');
          if (computed !== v1) throw new Error('Stripe signature verification failed');
        }

        const event = JSON.parse(rawBody);

        // ── quote.accepted: update Airtable, flip WO status, create draft invoice ──
        if (event.type === 'quote.accepted') {
          const quote        = event.data.object;
          const stripeQuoteId = quote.id;
          const STRIPE_KEY   = env.STRIPE_SECRET_KEY;
          const today        = new Date().toISOString().split('T')[0];

          // Contract renewal quotes bypass the normal quote flow entirely
          if (quote.metadata?.renewal_type === 'contract_renewal') {
            const contractId    = quote.metadata.contract_id;
            const option        = quote.metadata.option || 'A';
            const acceptedPrice = (quote.amount_total || 0) / 100;
            if (contractId) {
              try {
                const contract = await airtableGetById('Maintenance Contracts', contractId);
                const cf = contract.fields;

                // New contract period: start the day after current end date
                const currentEndStr = cf['End Date'];
                let newStart;
                if (currentEndStr) {
                  const d = new Date(currentEndStr + 'T12:00:00');
                  d.setDate(d.getDate() + 1);
                  newStart = d;
                } else {
                  newStart = new Date();
                }
                const newEnd = new Date(newStart);
                newEnd.setFullYear(newEnd.getFullYear() + 1);
                newEnd.setDate(newEnd.getDate() - 1);
                const newStartStr = newStart.toISOString().split('T')[0];
                const newEndStr   = newEnd.toISOString().split('T')[0];

                // Visit schedule — reads option-specific fields so WOs match what was sold
                const fullMaintVisits = option === 'B'
                  ? (cf['Option B Full Maintenance Visits'] || cf['Visits Per Year'] || 2)
                  : (cf['Visits Per Year'] || 2);
                const filterVisits    = option === 'B'
                  ? (cf['Option B Filter Change Visits'] || 0)
                  : 0;
                const fullDesc   = cf['Included Services'] || '';
                const filterDesc = cf['Option B Details']  || '';

                const contractUpdate = {
                  'Annual Value':          acceptedPrice,
                  'Start Date':            newStartStr,
                  'End Date':              newEndStr,
                  'Renewal Date':          newEndStr,
                  'Visits Per Year':       fullMaintVisits,
                  'Visits Used This Year': 0,
                  'Status':                'Active',
                  'Renewal Invoice Sent':  null,
                  'Renewal Quote A URL':   null,
                  'Renewal Quote B URL':   null,
                };
                await airtablePatch('Maintenance Contracts', contractId, contractUpdate);

                // Create placeholder WOs: full maintenance visits + filter-change visits
                await scheduleAllContractVisits(env, contractId, {
                  fullVisits: fullMaintVisits, fullDesc,
                  filterVisits, filterDesc,
                }).catch(e => console.error('scheduleAllContractVisits error:', e.message));

                // Get contact/customer info for invoice + email + SMS
                const contactIds = cf['Primary Contact'] || [];
                const custId     = (cf['Customer'] || [])[0] || null;
                let contactEmail = '', contactFirst = '', custName = '';
                if (contactIds[0]) {
                  try {
                    const cr = await airtableGetById('Contacts', contactIds[0]);
                    contactEmail = cr.fields?.['Email'] || '';
                    contactFirst = cr.fields?.['First Name'] || cr.fields?.['Contact Name']?.split(' ')[0] || 'there';
                    custName     = cr.fields?.['Contact Name'] || '';
                  } catch(e) {}
                }
                if (!contactEmail && custId) {
                  const custRec = await airtableGetById('Customers', custId).catch(() => null);
                  contactEmail = custRec?.fields?.['Email'] || '';
                  contactFirst = custRec?.fields?.['First Name'] || custRec?.fields?.['Customer Name']?.split(' ')[0] || 'there';
                  custName     = custRec?.fields?.['Customer Name'] || '';
                }

                const planName    = cf['Plan Name'] || 'Maintenance Contract';
                const newStartFmt = new Date(newStartStr + 'T12:00:00').toLocaleDateString('en-US', {month:'long',day:'numeric',year:'numeric'});
                const newEndFmt   = new Date(newEndStr   + 'T12:00:00').toLocaleDateString('en-US', {month:'long',day:'numeric',year:'numeric'});

                // Stripe auto-creates a draft invoice when a quote is accepted (quote.invoice).
                // Update its metadata/collection method, then finalize and send it.
                if (quote.invoice && env.STRIPE_SECRET_KEY) {
                  try {
                    const autoInvoiceId = quote.invoice;
                    await stripePost(env.STRIPE_SECRET_KEY, `/v1/invoices/${autoInvoiceId}`, {
                      description:                      `${planName} — Annual Renewal`,
                      'metadata[invoice_type]':         'maintenance_renewal',
                      'metadata[contract_airtable_id]': contractId,
                      'collection_method':              'send_invoice',
                      'days_until_due':                 '30',
                    });
                    await stripePost(env.STRIPE_SECRET_KEY, `/v1/invoices/${autoInvoiceId}/finalize`, {});
                    const sent = await stripePost(env.STRIPE_SECRET_KEY, `/v1/invoices/${autoInvoiceId}/send`, {});
                    await airtablePatch('Maintenance Contracts', contractId, {
                      'Stripe Invoice ID':  sent.id,
                      'Stripe Invoice URL': sent.hosted_invoice_url || '',
                    });
                  } catch(e) { console.error('Renewal auto-invoice error:', e.message); }
                }

                if (contactEmail && env.RESEND_API_KEY) {
                  const acceptSubj = `You've accepted your renewal — invoice on the way`;
                  sendEmail(env.RESEND_API_KEY, {
                    to:      contactEmail,
                    subject: acceptSubj,
                    html:    emailRenewalProposalAcceptedHtml({
                      customerName: contactFirst,
                      planName,
                      acceptedPrice,
                      option,
                      newStartDate: newStartFmt,
                      newEndDate:   newEndFmt,
                    }),
                  }).catch(e => console.error('Renewal accepted email error:', e));
                  logCommunication(env, {
                    type:    'Email',
                    trigger: 'Renewal Proposal Accepted',
                    sentTo:  contactEmail,
                    subject: acceptSubj,
                    customerId: custId,
                  }).catch(() => {});
                }

                if (env.OWNER_PHONE && env.QUO_API_KEY) {
                  sendSms(env.QUO_API_KEY, env.OWNER_PHONE,
                    `✅ Contract renewal accepted — ${custName || planName} · Option ${option} · $${Number(acceptedPrice).toLocaleString('en-US',{minimumFractionDigits:2})}/yr. Extended through ${newEndStr}.`
                  ).catch(() => {});
                }

              } catch(e) { console.error('Contract renewal acceptance error:', e.message); }
            }
          } else {

          // Normal quote accepted — find Airtable quote record
          const quoteSearch = await airtableGet('Quotes', `{Stripe Quote ID}="${stripeQuoteId}"`);
          const atQuote     = quoteSearch.records?.[0];

          if (atQuote) {
            await airtablePatch('Quotes', atQuote.id, { 'Status': 'Accepted', 'Accepted Date': today });

            const woId   = (atQuote.fields['Work Order'] || [])[0];
            const custId = (atQuote.fields['Customer']   || [])[0];

            // Determine WO type — estimate-type WOs flip status; service WOs get a new Repair WO
            let acceptedWoType = '', acceptedWoPropIds = [], acceptedWoTechIds = [];
            if (woId) {
              try {
                const awo = await airtableGetById('Work Orders', woId);
                acceptedWoType    = awo.fields?.['Work Order Type'] || '';
                acceptedWoPropIds = awo.fields?.['Property']        || [];
                acceptedWoTechIds = awo.fields?.['Technician']      || [];
              } catch(e) {}
            }
            const isAcceptedEstimateWO = ['Install Estimate', 'Estimate Only'].includes(acceptedWoType) || !acceptedWoType;
            const isReplacement = quote.metadata?.quote_type === 'replacement';

            if (isAcceptedEstimateWO) {
              if (woId) await airtablePatch('Work Orders', woId, { 'Status': 'Estimate Approved' });
            } else {
              // Service WO — create a follow-up WO. Type depends on what the customer approved:
              // replacement quotes become Installation WOs; repair quotes become Repair WOs.
              const quoteNotes = atQuote.fields?.['Notes'] || '';
              const custRec  = custId ? await airtableGetById('Customers', custId).catch(() => null) : null;
              const custName = custRec?.fields?.['Customer Name'] || 'Customer';
              const todayLabel = new Date().toLocaleDateString('en-US', { month: 'short', day: 'numeric', year: 'numeric' });
              const newWoType = isReplacement ? 'Installation' : 'Repair';
              const newWoFields = {
                'Work Order Name': `${custName} — ${isReplacement ? 'Install' : 'Job'} — ${todayLabel}`,
                'Work Order Type': newWoType,
                'Status':          'New',
                'Problem Description': quoteNotes.split('---PHOTOS---')[0].trim() || `${isReplacement ? 'Replacement installation' : 'Repair'} from approved estimate`,
                'Internal Notes': `Auto-created from approved ${isReplacement ? 'replacement' : 'repair'} estimate — Quote: ${atQuote.fields?.['Quote Number'] || stripeQuoteId}`,
              };
              if (custId)                     newWoFields['Customer']   = [custId];
              if (acceptedWoPropIds.length)   newWoFields['Property']   = acceptedWoPropIds;
              if (acceptedWoTechIds.length)   newWoFields['Technician'] = acceptedWoTechIds;
              if (woId)                       newWoFields['Source Estimate'] = [woId];
              try {
                const newJobWO = await airtablePost('Work Orders', newWoFields);
                await airtablePatch('Quotes', atQuote.id, { 'Job': [newJobWO.id] }).catch(() => {});
              } catch(e) { console.error('New WO creation failed:', e.message); }

              // SMS Bridgett
              if (env.OWNER_PHONE && env.QUO_API_KEY) {
                sendSms(env.QUO_API_KEY, env.OWNER_PHONE,
                  `✅ ${isReplacement ? 'Replacement' : 'Repair'} estimate approved — ${custName}. New ${newWoType} WO created in Airtable, ready to schedule.`
                ).catch(() => {});
              }
            }

            // NOTE: this used to also auto-create a "head start" draft Stripe invoice +
            // matching Airtable Invoice record on every accepted quote. Removed 2026-06-24 —
            // Bridgett never sends invoices directly from Stripe (only for overdue reminders),
            // always going through the dedicated Send Deposit / Send Final Balance / Create
            // Invoice flows instead, each of which creates its own invoice. The auto-draft was
            // never touched after creation, so it just accumulated as permanent dead weight in
            // the Stripe Drafts list for every quote ever accepted.
          }
          } // end else (normal quote, not contract renewal)
        }

        // ── quote.will_expire: update Airtable statuses ──────────────────
        // Stripe has no quote.expired event — quote.will_expire fires before
        // expiry (X days prior, set in Stripe Automations). We treat this as
        // effectively expired for operational purposes.
        if (event.type === 'quote.will_expire') {
          const quote = event.data.object;
          const quoteSearch = await airtableGet('Quotes', `{Stripe Quote ID}="${quote.id}"`);
          const atQuote     = quoteSearch.records?.[0];
          if (atQuote) {
            await airtablePatch('Quotes', atQuote.id, { 'Status': 'Expired' });
            const woId = (atQuote.fields['Work Order'] || [])[0];
            if (woId) {
              let expWoType = '';
              try { const ewo = await airtableGetById('Work Orders', woId); expWoType = ewo.fields?.['Work Order Type'] || ''; } catch(e) {}
              if (['Install Estimate', 'Estimate Only'].includes(expWoType) || !expWoType) {
                await airtablePatch('Work Orders', woId, { 'Status': 'Estimate Declined' });
              }
            }
          }
        }

        if (event.type === 'invoice.paid') {
          const inv            = event.data.object;
          const stripeInvId    = inv.id;
          const amountPaid     = (inv.amount_paid || 0) / 100;
          const paidDate       = new Date().toISOString().split('T')[0];
          const stripeInvType  = inv.metadata?.invoice_type || 'standard'; // 'deposit' | 'final_balance' | 'standard'
          const custEmail      = inv.customer_email || '';
          const firstName      = (inv.customer_name || '').split(' ')[0] || 'there';

          // Find Work Order — prefer airtable_wo_id from metadata (direct, reliable),
          // fall back to formula search by Stripe Invoice ID
          let wo = null;
          const metaWoId = inv.metadata?.airtable_wo_id || inv.metadata?.work_order_airtable_id || '';
          if (metaWoId) {
            try { wo = await airtableGetById('Work Orders', metaWoId); } catch(e) { wo = null; }
          }
          if (!wo) {
            const woData = await airtableGet('Work Orders', `{Stripe Invoice ID}="${stripeInvId}"`);
            wo = (woData.records || [])[0] || null;
          }

          if (wo) {
            const atCustId = (wo.fields['Customer'] || [])[0] || null;

            if (stripeInvType === 'deposit') {
              // ── Deposit paid ─────────────────────────────────────────────
              // Mark deposit paid on WO; don't flip WO status to Paid yet
              await airtablePatch('Work Orders', wo.id, { 'Deposit Paid': true });

              // Update the Airtable Invoice record for this deposit.
              // Prefer an exact Stripe Invoice ID match — a WO can have more than one
              // Deposit-type Invoice record linked (e.g. a corrected replacement after
              // a voided one), and matching on type alone grabs whichever is linked
              // first, which can resurrect a stale/voided record instead of the real one.
              const linkedInvIds = wo.fields['Invoice'] || [];
              let matchedInvId = null;
              for (const invId of linkedInvIds) {
                try {
                  const atInv = await airtableGetById('Invoices', invId);
                  if (atInv.fields['Stripe Invoice ID'] === stripeInvId) { matchedInvId = invId; break; }
                } catch(e) { /* skip */ }
              }
              if (!matchedInvId) {
                // Fallback for legacy records with no Stripe Invoice ID stored — never
                // fall back onto a Void record.
                for (const invId of linkedInvIds) {
                  try {
                    const atInv = await airtableGetById('Invoices', invId);
                    if ((atInv.fields['Invoice Type'] || '') === 'Deposit' && (atInv.fields['Status'] || '') !== 'Void') {
                      matchedInvId = invId;
                      break;
                    }
                  } catch(e) { /* skip */ }
                }
              }
              if (matchedInvId) {
                await airtablePatch('Invoices', matchedInvId, {
                  'Status':            'Paid in Full',
                  'Paid Date':         paidDate,
                  'Amount Paid':       amountPaid,
                  'Deposit Paid':      true,
                  'Deposit Paid Date': paidDate,
                });
              }

              // Send deposit received confirmation email
              if (custEmail && env.RESEND_API_KEY) {
                const depSubject = 'Deposit received — CJB Comfort';
                await sendEmail(env.RESEND_API_KEY, {
                  to:      custEmail,
                  subject: depSubject,
                  html:    emailDepositReceivedHtml({
                    customerName: firstName,
                    amountPaid,
                    invoiceNumber: inv.number || null,
                  }),
                }).catch(e => console.error('Deposit email error:', e));
                logCommunication(env, {
                  type:        'Email',
                  trigger:     'Deposit Received',
                  sentTo:      custEmail,
                  subject:     depSubject,
                  customerId:  atCustId,
                  workOrderId: wo.id,
                }).catch(() => {});
              }

            } else if (stripeInvType === 'ea_rebate') {
              // ── EA rebate reimbursement received ──────────────────────────
              // This is CJB's own receivable from the EA program, not a customer payment -
              // never touch the WO's Status, never touch linked Jobs, never email the
              // Stripe customer on file (that's the shared internal EA billing contact, not
              // the actual job's customer - emailing them a "thank you for your payment"
              // would be a real, visible mistake).
              const linkedEAInvIds = wo.fields['Invoice'] || [];
              let matchedEAInvId = null;
              for (const invId of linkedEAInvIds) {
                try {
                  const atInv = await airtableGetById('Invoices', invId);
                  if (atInv.fields['Stripe Invoice ID'] === stripeInvId) { matchedEAInvId = invId; break; }
                } catch(e) { /* skip */ }
              }
              if (matchedEAInvId) {
                await airtablePatch('Invoices', matchedEAInvId, {
                  'Status':      'Paid in Full',
                  'Paid Date':   paidDate,
                  'Amount Paid': amountPaid,
                });
              }
            } else {
              // ── Standard or final balance paid ───────────────────────────
              await airtablePatch('Work Orders', wo.id, { 'Status': 'Paid' });
              await patchBillableJobs(wo.fields['Jobs'] || [], 'Paid');

              // Update linked Invoice record — match by exact Stripe Invoice ID rather
              // than just taking Invoice[0], so a stale/voided duplicate linked to the
              // same WO never gets overwritten instead of the real one.
              const linkedStdInvIds = wo.fields['Invoice'] || [];
              let atInvId = null;
              for (const invId of linkedStdInvIds) {
                try {
                  const atInv = await airtableGetById('Invoices', invId);
                  if (atInv.fields['Stripe Invoice ID'] === stripeInvId) { atInvId = invId; break; }
                } catch(e) { /* skip */ }
              }
              if (!atInvId) atInvId = linkedStdInvIds[0] || null; // legacy fallback
              if (atInvId) {
                await airtablePatch('Invoices', atInvId, {
                  'Status':      'Paid in Full',
                  'Paid Date':   paidDate,
                  'Amount Paid': amountPaid
                });
              }

              // Send thank you + Google Review ask (skip if receipt was already sent at invoice creation)
              if (custEmail && env.RESEND_API_KEY && inv.metadata?.skip_payment_email !== 'true') {
                const tySubject = 'Thank you for your payment — CJB Comfort';
                await sendEmail(env.RESEND_API_KEY, {
                  to:      custEmail,
                  subject: tySubject,
                  html:    emailPaymentThankYouHtml({
                    customerName:    firstName,
                    amountPaid,
                    invoiceNumber:   inv.number || null,
                    googleReviewUrl: GOOGLE_REVIEW_URL,
                  }),
                }).catch(e => console.error('Thank-you email error:', e));
                logCommunication(env, {
                  type:        'Email',
                  trigger:     'Invoice Paid',
                  sentTo:      custEmail,
                  subject:     tySubject,
                  customerId:  atCustId,
                  workOrderId: wo.id,
                }).catch(() => {});
              }
            }
          }

          // Maintenance contract proposal payment → activate contract + create Invoice record
          if (inv.metadata?.invoice_type === 'maintenance_contract' && inv.metadata?.contract_airtable_id) {
            const contractId = inv.metadata.contract_airtable_id;
            const startDate  = new Date();
            const endDate    = new Date(startDate);
            endDate.setFullYear(endDate.getFullYear() + 1);
            endDate.setDate(endDate.getDate() - 1);
            const startStr = startDate.toISOString().split('T')[0];
            const endStr   = endDate.toISOString().split('T')[0];
            await airtablePatch('Maintenance Contracts', contractId, {
              'Status':                 'Active',
              'Start Date':             startStr,
              'End Date':               endStr,
              'Visits Used This Year':  0,
            });

            // Create Airtable Invoice record for the initial contract payment
            try {
              const contract   = await airtableGetById('Maintenance Contracts', contractId);
              const cf         = contract.fields;
              const custId     = (cf['Customer'] || [])[0] || null;
              const custRec    = custId ? await airtableGetById('Customers', custId).catch(() => null) : null;
              const custName   = custRec?.fields?.['Customer Name'] || inv.customer_name || '';
              const planName   = cf['Plan Name'] || 'Maintenance Contract';
              const amtPaid    = (inv.amount_paid || 0) / 100;
              const paidDate   = startStr;

              const invFields = {
                'Invoice Name':      `${custName} — ${planName}`,
                'Active':            true,
                'Status':            'Paid in Full',
                'Invoice Type':      'Maintenance Contract',
                'Invoice Date':      paidDate,
                'Paid Date':         paidDate,
                'Amount Paid':       amtPaid,
                'Stripe Invoice ID': inv.id,
                'Internal Notes':    `Stripe Invoice ID: ${inv.id}${inv.hosted_invoice_url ? '\n' + inv.hosted_invoice_url : ''}\nContract: ${contractId}`,
              };
              if (custId) invFields['Customers'] = [custId];
              invFields['Maintenance Contracts'] = [contractId];
              await airtablePost('Invoices', invFields);
            } catch(e) {
              console.error('New contract Invoice record error:', e.message);
            }

            // Schedule first visit WO + follow-up
            scheduleFirstContractVisit(env, contractId).catch(e => console.error('scheduleFirstContractVisit error:', e.message));
          }

          // Maintenance contract renewal payment → create Airtable Invoice record + send receipt
          // NOTE: date rolling, WO scheduling are handled by quote.accepted; this only records payment.
          if (inv.metadata?.invoice_type === 'maintenance_renewal' && inv.metadata?.contract_airtable_id) {
            const contractId = inv.metadata.contract_airtable_id;
            try {
              const contract = await airtableGetById('Maintenance Contracts', contractId);
              const cf = contract.fields;
              const custId   = (cf['Customer'] || [])[0] || null;
              const custRec  = custId ? await airtableGetById('Customers', custId).catch(() => null) : null;
              const custName = custRec?.fields?.['Customer Name'] || inv.customer_name || '';
              const amtPaid  = (inv.amount_paid || 0) / 100;
              const paidDate = new Date().toISOString().split('T')[0];
              const planName = cf['Plan Name'] || 'Maintenance Contract';
              const newEndStr   = cf['End Date']   || '';
              const newStartStr = cf['Start Date'] || '';

              const invFields = {
                'Invoice Name':      `${custName} — Maintenance Contract Renewal`,
                'Active':            true,
                'Status':            'Paid in Full',
                'Invoice Type':      'Maintenance Contract',
                'Invoice Date':      paidDate,
                'Paid Date':         paidDate,
                'Amount Paid':       amtPaid,
                'Stripe Invoice ID': inv.id,
                'Internal Notes':    `Stripe Invoice ID: ${inv.id}${inv.hosted_invoice_url ? '\n' + inv.hosted_invoice_url : ''}\nContract: ${contractId}`,
              };
              if (custId) invFields['Customers'] = [custId];
              invFields['Maintenance Contracts'] = [contractId];

              await airtablePost('Invoices', invFields);

              // Get contact info for confirmation email
              const contactIds = cf['Primary Contact'] || [];
              let contactEmail = '', contactFirst = '';
              if (contactIds[0]) {
                const cr = await airtableGetById('Contacts', contactIds[0]).catch(() => null);
                contactEmail = cr?.fields?.['Email'] || '';
                contactFirst = cr?.fields?.['First Name'] || cr?.fields?.['Contact Name']?.split(' ')[0] || 'there';
              }
              if (!contactEmail) {
                contactEmail = custRec?.fields?.['Email'] || inv.customer_email || '';
                contactFirst = custRec?.fields?.['First Name'] || custName.split(' ')[0] || 'there';
              }

              if (contactEmail && env.RESEND_API_KEY) {
                const confSubj = `Your maintenance agreement has been renewed — ${planName}`;
                await sendEmail(env.RESEND_API_KEY, {
                  to:   contactEmail,
                  subject: confSubj,
                  html: emailRenewalConfirmedHtml({
                    customerName: contactFirst,
                    planName,
                    amountPaid:   amtPaid,
                    newStartDate: newStartStr ? new Date(newStartStr + 'T12:00:00').toLocaleDateString('en-US', { month: 'long', day: 'numeric', year: 'numeric' }) : '',
                    newEndDate:   newEndStr   ? new Date(newEndStr   + 'T12:00:00').toLocaleDateString('en-US', { month: 'long', day: 'numeric', year: 'numeric' }) : '',
                  }),
                }).catch(e => console.error('Renewal payment confirmed email error:', e));
                logCommunication(env, {
                  type:       'Email',
                  trigger:    'Renewal Payment Received',
                  sentTo:     contactEmail,
                  subject:    confSubj,
                  customerId: custId,
                }).catch(() => {});
              }
            } catch(e) {
              console.error('Contract renewal invoice record error:', e.message);
            }
          }
        }

        // ── charge.refunded: sync partial/full refunds back to Airtable ──────
        // Stripe sends amount_refunded as a running total on the charge, so
        // redelivering this event (or several partial refunds in a row) is safe
        // to re-process — we always write the current total, never add to it.
        if (event.type === 'charge.refunded') {
          const charge          = event.data.object;
          const STRIPE_KEY      = env.STRIPE_SECRET_KEY;
          const stripeInvoiceId = charge.invoice || null;
          const refundDate      = new Date().toISOString().split('T')[0];
          const amountRefunded  = (charge.amount_refunded || 0) / 100;
          const chargeAmount    = (charge.amount || 0) / 100;
          const fullyRefunded   = charge.refunded === true || amountRefunded >= chargeAmount - 0.005;
          const latestRefund    = (charge.refunds?.data || [])[0] || null; // most recent first

          if (stripeInvoiceId && amountRefunded > 0) {
            // Find the Work Order the same way invoice.paid does above
            let refWo = null;
            const refMetaWoId = charge.metadata?.airtable_wo_id || charge.metadata?.work_order_airtable_id || '';
            if (refMetaWoId) {
              try { refWo = await airtableGetById('Work Orders', refMetaWoId); } catch(e) { refWo = null; }
            }
            if (!refWo) {
              const refWoData = await airtableGet('Work Orders', `{Stripe Invoice ID}="${stripeInvoiceId}"`);
              refWo = (refWoData.records || [])[0] || null;
            }

            // Find the matching Invoice record — prefer an exact Stripe Invoice ID match
            // among the WO's linked invoices (a WO can have more than one, e.g. deposit + final).
            let refAtInv = null;
            if (refWo) {
              const refLinkedInvIds = refWo.fields['Invoice'] || [];
              for (const invId of refLinkedInvIds) {
                try {
                  const candidate = await airtableGetById('Invoices', invId);
                  if (candidate.fields['Stripe Invoice ID'] === stripeInvoiceId) { refAtInv = candidate; break; }
                } catch(e) { /* skip */ }
              }
            }
            // Fallback: search Invoices directly if the WO link didn't turn one up
            if (!refAtInv) {
              const refInvSearch = await airtableGet('Invoices', `{Stripe Invoice ID}="${stripeInvoiceId}"`);
              refAtInv = refInvSearch.records?.[0] || null;
            }

            // Best-effort: pull the original processing fee for the note. Stripe never
            // returns this fee on refund, and there's no field anywhere to track it
            // structurally today, so it just goes in the note as context.
            let feeNote = '';
            try {
              if (charge.balance_transaction && STRIPE_KEY) {
                const btId = typeof charge.balance_transaction === 'string' ? charge.balance_transaction : charge.balance_transaction.id;
                const bt   = await stripeGet(STRIPE_KEY, `/v1/balance_transactions/${btId}`);
                if (typeof bt.fee === 'number') feeNote = ` · original processing fee $${(bt.fee / 100).toFixed(2)} not returned by Stripe`;
              }
            } catch(e) { /* non-fatal — note still gets written without the fee */ }

            const refundLabel = fullyRefunded ? 'Full refund' : 'Partial refund';
            const noteMarker  = `[Refund ${latestRefund?.id || charge.id + '-' + charge.amount_refunded}]`;
            const noteLine    = `\n${noteMarker} ${refundLabel}: $${amountRefunded.toFixed(2)} of $${chargeAmount.toFixed(2)} on ${refundDate}${feeNote}`;

            if (refAtInv) {
              // New fields — only written if they already exist on the Invoices table.
              // If Bridgett hasn't added them yet, this 422s and we fall back to just the note.
              try {
                await airtablePatch('Invoices', refAtInv.id, {
                  'Amount Refunded': amountRefunded,
                  'Refund Status':   fullyRefunded ? 'Full' : 'Partial',
                  'Refunded Date':   refundDate,
                });
              } catch(e) { /* fields likely don't exist yet — note below still records it */ }

              // Append the note once per refund — guards against Stripe redelivering the event
              const existingInvNotes = refAtInv.fields['Internal Notes'] || '';
              if (!existingInvNotes.includes(noteMarker)) {
                await airtablePatch('Invoices', refAtInv.id, { 'Internal Notes': (existingInvNotes + noteLine).trim() }).catch(() => {});
              }
            }

            if (refWo) {
              // Only flip Deposit Paid back off for deposit invoices, and only once the
              // refund covers the full amount (several partials adding up to the full
              // deposit will also trip fullyRefunded, since amount_refunded is cumulative).
              const isDepositInvoice = refAtInv ? (refAtInv.fields['Invoice Type'] === 'Deposit') : false;
              if (isDepositInvoice && fullyRefunded && refWo.fields['Deposit Paid']) {
                await airtablePatch('Work Orders', refWo.id, { 'Deposit Paid': false }).catch(() => {});
              }

              const existingWoNotes = refWo.fields['Internal Notes'] || '';
              if (!existingWoNotes.includes(noteMarker)) {
                await airtablePatch('Work Orders', refWo.id, { 'Internal Notes': (existingWoNotes + noteLine).trim() }).catch(() => {});
              }
            }
          }
        }

        return new Response('ok', { status: 200 });
      } catch (err) {
        console.error('Stripe webhook error:', err.message);
        return new Response(err.message, { status: 400 });
      }
    }

    // ── Stripe Invoice — fetch existing draft ────────────────────────────
    if (path.startsWith('/api/invoice/') && request.method === 'GET') {
      const stripeInvoiceId = path.split('/api/invoice/')[1];
      const STRIPE_KEY = env.STRIPE_SECRET_KEY;
      if (!STRIPE_KEY) {
        return new Response(JSON.stringify({ error: 'STRIPE_SECRET_KEY not configured' }), {
          status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' }
        });
      }
      try {
        const [inv, lines] = await Promise.all([
          stripeGet(STRIPE_KEY, `/v1/invoices/${stripeInvoiceId}`),
          stripeGet(STRIPE_KEY, `/v1/invoices/${stripeInvoiceId}/lines?limit=100`)
        ]);
        return new Response(JSON.stringify({
          id:            inv.id,
          status:        inv.status,
          number:        inv.number || '',
          customer_name: inv.customer_name || inv.customer_email || '',
          amount_due:    inv.amount_due || 0,
          description:   inv.description || '',
          hostedUrl:     inv.hosted_invoice_url || null,
          paid_at:       inv.status_transitions?.paid_at || null,
          lines: (lines.data || []).map(l => {
            // unit_amount_excluding_tax is Stripe's most reliable per-unit field on invoice lines
            // (always present, always a string in cents). Fall back through price object then amount÷qty.
            let unitCents;
            if (l.unit_amount_excluding_tax != null) {
              unitCents = parseFloat(l.unit_amount_excluding_tax);
            } else if (l.price?.unit_amount_decimal != null) {
              unitCents = parseFloat(l.price.unit_amount_decimal);
            } else if (l.price?.unit_amount != null && l.price.unit_amount !== 0) {
              unitCents = l.price.unit_amount;
            } else {
              unitCents = Math.round((l.amount || 0) / (l.quantity || 1));
            }
            return {
              description: l.description || '',
              quantity:    l.quantity    || 1,
              unitPrice:   unitCents / 100
            };
          })
        }), { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      } catch (err) {
        return new Response(JSON.stringify({ error: err.message }), {
          status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' }
        });
      }
    }

    // ── Stripe publishable key (safe to expose — for client-side Elements) ──
    // ── Maintenance contract visit completion ─────────────────────────────────
    if (path === '/api/contract/visit-complete' && request.method === 'POST') {
      try {
        const { contractId } = await request.json();
        if (!contractId) return new Response(JSON.stringify({ error: 'Missing contractId' }),
          { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

        const contract = await airtableGetById('Maintenance Contracts', contractId);
        const cf = contract.fields;

        const visitsUsed    = (cf['Visits Used This Year'] || 0) + 1;
        const visitsPerYear = cf['Visits Per Year'] || 2;

        // Calculate next service due from today based on visit frequency
        const freqMonths = {
          'Monthly': 1, 'Bi-Monthly': 2, 'Quarterly': 3,
          'Semi-Annual': 6, 'Annual': 12, 'As Needed': 6,
        }[cf['Visit Frequency'] || 'Semi-Annual'] || 6;

        const nextDue = new Date();
        nextDue.setMonth(nextDue.getMonth() + freqMonths);
        const nextDueStr = nextDue.toISOString().split('T')[0];

        const contractUpdate = {
          'Visits Used This Year': visitsUsed,
          'Next Service Due': nextDueStr,
        };

        // If all visits for the year are used, flag for renewal
        const renewalNeeded = visitsUsed >= visitsPerYear;

        await airtablePatch('Maintenance Contracts', contractId, contractUpdate);

        // Auto-create next WO only if visits remain and contract runs through next due date
        let nextWorkOrderId = null;
        if (!renewalNeeded) {
          const endDate = cf['End Date'] ? new Date(cf['End Date']) : null;
          const nextDueDate = new Date(nextDueStr);
          if (!endDate || nextDueDate <= endDate) {
            const woFields = {
              'Work Order Name': (cf['Plan Name'] || 'Maintenance') + ' — ' + nextDueStr,
              'Work Order Type': 'Maintenance',
              'Status': 'Scheduled',
              'Scheduled Date': new Date(nextDueStr + 'T08:00:00').toISOString(),
              'Maintenance Contract': [contractId],
            };
            if (cf['Customer']?.length)        woFields['Customer']        = cf['Customer'];
            if (cf['Property']?.length)         woFields['Property']        = cf['Property'];
            if (cf['Primary Contact']?.length)  woFields['Primary Contact'] = cf['Primary Contact'];
            const nextWo = await airtablePost('Work Orders', woFields);
            nextWorkOrderId = nextWo.id;
          }
        }

        return new Response(JSON.stringify({
          ok: true, visitsUsed, nextServiceDue: nextDueStr,
          renewalNeeded, nextWorkOrderId,
        }), { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      } catch(err) {
        return new Response(JSON.stringify({ error: err.message }),
          { status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      }
    }

    // ── Contract proposal page (customer-facing) ──────────────────────────────
    if (path === '/api/contract/proposal' && request.method === 'GET') {
      const contractId = url.searchParams.get('id') || '';
      if (!contractId) return new Response('Missing contract id', { status: 400 });
      try {
        const contract = await airtableGetById('Maintenance Contracts', contractId);
        const cf = contract.fields;

        // Fetch customer and property names directly (more portable than lookup fields)
        const custId  = (cf['Customer'] || [])[0] || null;
        const propId  = (cf['Property'] || [])[0] || null;
        const [custRec, propRec] = await Promise.all([
          custId ? airtableGetById('Customers',  custId) : Promise.resolve(null),
          propId ? airtableGetById('Properties', propId) : Promise.resolve(null),
        ]);
        const custName = custRec?.fields?.['Customer Name'] || '';
        const propName = propRec?.fields?.['Property Name'] || '';
        const propAddr = propRec?.fields?.['Service Address'] || '';
        const planName   = cf['Plan Name']  || 'Annual Maintenance Agreement';
        const annual     = cf['Annual Value'] != null ? '$' + Number(cf['Annual Value']).toLocaleString('en-US', {minimumFractionDigits:2}) : '';
        const startDate  = cf['Start Date']  ? new Date(cf['Start Date']  + 'T12:00:00').toLocaleDateString('en-US', {month:'long', day:'numeric', year:'numeric'}) : '';
        const endDate    = cf['End Date']    ? new Date(cf['End Date']    + 'T12:00:00').toLocaleDateString('en-US', {month:'long', day:'numeric', year:'numeric'}) : '';
        const services   = cf['Included Services'] || '';
        const discount   = cf['Repair Discount %'] ? cf['Repair Discount %'] + '% discount on repairs' : '';
        const payUrl     = cf['Stripe Invoice URL'] || '';
        const visitFreq  = cf['Visit Frequency'] || '';
        const visitsPerYear = cf['Visits Per Year'] || '';

        const servicesHtml = services
          ? services.split('\n').filter(Boolean).map(s => `<li>${s}</li>`).join('')
          : '';

        const html = `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Maintenance Agreement Proposal — CJB Comfort</title>
<style>
  * { box-sizing: border-box; margin: 0; padding: 0; }
  body { font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif; background: #f9fafb; color: #111827; min-height: 100vh; }
  .wrap { max-width: 600px; margin: 0 auto; padding: 24px 16px 48px; }
  .header { background: #111827; color: white; border-radius: 12px; padding: 24px; margin-bottom: 24px; text-align: center; }
  .header-logo { font-size: 13px; font-weight: 700; letter-spacing: 1px; text-transform: uppercase; color: #f0b429; margin-bottom: 8px; }
  .header-title { font-size: 22px; font-weight: 800; }
  .card { background: white; border-radius: 12px; padding: 20px; margin-bottom: 16px; box-shadow: 0 1px 4px rgba(0,0,0,0.06); }
  .card-label { font-size: 11px; font-weight: 700; text-transform: uppercase; letter-spacing: 0.5px; color: #9ca3af; margin-bottom: 12px; }
  .row { display: flex; justify-content: space-between; align-items: center; padding: 8px 0; border-bottom: 1px solid #f3f4f6; font-size: 14px; }
  .row:last-child { border-bottom: none; }
  .row-label { color: #6b7280; }
  .row-value { font-weight: 600; text-align: right; }
  .amount { font-size: 36px; font-weight: 800; color: #111827; text-align: center; margin: 8px 0 4px; }
  .amount-label { font-size: 13px; color: #6b7280; text-align: center; }
  ul { padding-left: 18px; }
  ul li { font-size: 14px; line-height: 2; color: #374151; }
  .discount { background: #f0fdf4; border: 1.5px solid #86efac; border-radius: 8px; padding: 10px 14px; font-size: 13px; color: #166534; font-weight: 600; }
  .accept-btn { display: block; width: 100%; background: #059669; color: white; border: none; border-radius: 12px; padding: 18px; font-size: 18px; font-weight: 800; cursor: pointer; text-align: center; text-decoration: none; margin-top: 8px; letter-spacing: 0.3px; }
  .accept-btn:hover { background: #047857; }
  .footer { text-align: center; font-size: 12px; color: #9ca3af; margin-top: 24px; line-height: 1.6; }
  .check { color: #059669; margin-right: 6px; }
</style>
</head>
<body>
<div class="wrap">
  <div class="header">
    <div class="header-logo">CJB Comfort</div>
    <div class="header-title">Maintenance Agreement Proposal</div>
  </div>

  <div class="card">
    <div class="card-label">Prepared For</div>
    <div class="row"><span class="row-label">Customer</span><span class="row-value">${custName}</span></div>
    ${propName ? `<div class="row"><span class="row-label">Property</span><span class="row-value">${propName}</span></div>` : ''}
    ${propAddr ? `<div class="row"><span class="row-label">Service Address</span><span class="row-value">${propAddr}</span></div>` : ''}
  </div>

  <div class="card">
    <div class="card-label">Plan Details — ${planName}</div>
    ${annual ? `<div class="amount">${annual}</div><div class="amount-label">per year</div><br>` : ''}
    ${visitFreq ? `<div class="row"><span class="row-label">Visit Frequency</span><span class="row-value">${visitFreq}</span></div>` : ''}
    ${visitsPerYear ? `<div class="row"><span class="row-label">Visits Per Year</span><span class="row-value">${visitsPerYear}</span></div>` : ''}
    ${startDate ? `<div class="row"><span class="row-label">Start Date</span><span class="row-value">${startDate}</span></div>` : ''}
    ${endDate   ? `<div class="row"><span class="row-label">End Date</span><span class="row-value">${endDate}</span></div>` : ''}
  </div>

  ${servicesHtml ? `<div class="card">
    <div class="card-label">What's Included</div>
    <ul>${servicesHtml}</ul>
  </div>` : ''}

  ${discount ? `<div class="discount"><span class="check">✓</span>${discount} for all maintenance agreement customers</div><br>` : ''}

  <div class="card">
    <div class="card-label">Ready to Accept?</div>
    <p style="font-size:14px;color:#6b7280;margin-bottom:16px;line-height:1.6;">By clicking the button below you agree to the terms of this maintenance agreement and will be taken to a secure payment page to complete your first year's payment.</p>
    ${payUrl
      ? `<a class="accept-btn" href="${payUrl}" target="_blank" rel="noopener">✓ Accept &amp; Pay Now</a>`
      : `<div style="background:#f9fafb;border-radius:8px;padding:14px;text-align:center;font-size:13px;color:#9ca3af;">Payment link will appear here once the invoice is ready.</div>`}
  </div>

  <div class="footer">
    Questions? Call or text us — we're happy to walk you through it.<br>
    CJB Comfort · Licensed &amp; Insured · Arizona
  </div>
</div>
</body>
</html>`;

        return new Response(html, { headers: { 'Content-Type': 'text/html;charset=UTF-8' } });
      } catch(err) {
        return new Response('Could not load proposal: ' + err.message, { status: 500 });
      }
    }

    // ── Send contract proposal invoice ────────────────────────────────────────
    if (path === '/api/contract/send-proposal' && request.method === 'POST') {
      const STRIPE_KEY = env.STRIPE_SECRET_KEY;
      try {
        const { contractId } = await request.json();
        if (!contractId) return new Response(JSON.stringify({ error: 'Missing contractId' }),
          { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

        const contract = await airtableGetById('Maintenance Contracts', contractId);
        const cf = contract.fields;

        // Get customer email
        const custId   = (cf['Customer'] || [])[0];
        const custRec  = custId ? await airtableGetById('Customers', custId) : null;
        const custEmail = custRec?.fields?.['Email'] || '';
        const custName  = cf['Customer Name']
          ? (Array.isArray(cf['Customer Name']) ? cf['Customer Name'][0] : cf['Customer Name'])
          : (custRec?.fields?.['Customer Name'] || '');
        if (!custEmail) return new Response(JSON.stringify({ error: 'Customer has no email address on file.' }),
          { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

        const annualValue = cf['Annual Value'] || 0;
        const planName    = cf['Plan Name'] || 'Annual Maintenance Agreement';

        // Find or create Stripe customer
        const srchRes  = await fetch(
          `https://api.stripe.com/v1/customers?email=${encodeURIComponent(custEmail)}&limit=1`,
          { headers: { Authorization: `Bearer ${STRIPE_KEY}` } });
        const srchData = await srchRes.json();
        let stripeCustId;
        if (srchData.data?.length > 0) {
          stripeCustId = srchData.data[0].id;
        } else {
          const cc = await stripePost(STRIPE_KEY, '/v1/customers', { email: custEmail, name: custName });
          stripeCustId = cc.id;
        }

        // Create invoice item
        await stripePost(STRIPE_KEY, '/v1/invoiceitems', {
          customer:    stripeCustId,
          amount:      Math.round(annualValue * 100),
          currency:    'usd',
          description: planName,
        });

        // Create invoice with contract metadata
        const workerUrl = new URL(request.url).origin;
        const proposalUrl = `${workerUrl}/api/contract/proposal?id=${contractId}`;
        const inv = await stripePost(STRIPE_KEY, '/v1/invoices', {
          customer:             stripeCustId,
          description:          `${planName} — Review your agreement: ${proposalUrl}`,
          'metadata[invoice_type]':             'maintenance_contract',
          'metadata[contract_airtable_id]':     contractId,
          'collection_method':  'send_invoice',
          'days_until_due':     '30',
        });

        // Finalize and send
        await stripePost(STRIPE_KEY, `/v1/invoices/${inv.id}/finalize`, {});
        const sent = await stripePost(STRIPE_KEY, `/v1/invoices/${inv.id}/send`, {});

        // Write Stripe Invoice ID + URL back to contract
        await airtablePatch('Maintenance Contracts', contractId, {
          'Stripe Invoice ID':  sent.id,
          'Stripe Invoice URL': sent.hosted_invoice_url || '',
        });

        return new Response(JSON.stringify({
          ok: true,
          stripeInvoiceId: sent.id,
          hostedUrl: sent.hosted_invoice_url || '',
          proposalUrl,
        }), { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      } catch(err) {
        return new Response(JSON.stringify({ error: err.message }),
          { status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      }
    }

    // ── Send renewal proposal: two Stripe Quotes (Option A and B) ─────────────
    if (path === '/api/contract/send-renewal-proposal' && request.method === 'POST') {
      const STRIPE_KEY = env.STRIPE_SECRET_KEY;
      try {
        const { contractId, preview, customNote = '' } = await request.json();
        if (!contractId) return new Response(JSON.stringify({ error: 'Missing contractId' }),
          { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

        const contract = await airtableGetById('Maintenance Contracts', contractId);
        const cf = contract.fields;

        // Prefer Primary Contact email over Customer email for commercial clients
        const contactIds = cf['Primary Contact'] || [];
        let contactEmail = '', contactName = '', contactFirst = '';
        if (contactIds[0]) {
          try {
            const cr = await airtableGetById('Contacts', contactIds[0]);
            contactEmail = cr.fields?.['Email'] || '';
            contactName  = cr.fields?.['Contact Name'] || '';
            contactFirst = cr.fields?.['First Name'] || contactName.split(' ')[0] || 'there';
          } catch(e) {}
        }
        if (!contactEmail) {
          const custId  = (cf['Customer'] || [])[0];
          const custRec = custId ? await airtableGetById('Customers', custId).catch(() => null) : null;
          contactEmail = custRec?.fields?.['Email'] || '';
          contactName  = custRec?.fields?.['Customer Name'] || '';
          contactFirst = custRec?.fields?.['First Name'] || contactName.split(' ')[0] || 'there';
        }
        if (!contactEmail) return new Response(JSON.stringify({ error: 'No email address found for primary contact or customer.' }),
          { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

        const planName     = cf['Plan Name'] || 'Annual Maintenance Agreement';
        const annualValue  = cf['Annual Value'] || 0;
        const upgradePrice = cf['Renewal Upgrade Price'] || 0;
        const visitsPerYr  = cf['Visits Per Year'] || 2;
        const endDate      = cf['End Date'] || '';
        const endDateFmt   = endDate
          ? new Date(endDate + 'T12:00:00').toLocaleDateString('en-US', {month:'long',day:'numeric',year:'numeric'})
          : '';

        const includedServices = cf['Included Services'] || '';
        const optionBDetails   = cf['Option B Details']  || '';

        const optionA = {
          label: 'Option A — Renewal at Current Rate',
          price: annualValue,
          visits: visitsPerYr,
          description: includedServices || `${visitsPerYr} scheduled maintenance visit${visitsPerYr !== 1 ? 's' : ''} per year`,
        };
        const optionB = upgradePrice > 0 ? {
          label: 'Option B — Enhanced Coverage',
          price: upgradePrice,
          description: optionBDetails || `Enhanced coverage — contact us for details`,
        } : null;

        // Fetch property name for the contract
        const propId = (cf['Property'] || [])[0] || null;
        let propertyName = '';
        if (propId) {
          try {
            const propRec = await airtableGetById('Properties', propId);
            propertyName = propRec.fields?.['Property Name'] || propRec.fields?.['Service Address'] || '';
          } catch(e) {}
        }

        // Generate or reuse customer portal link
        const _custId = (cf['Customer'] || [])[0] || '';
        let portalLink = '';
        if (_custId && env.PORTAL_KV) {
          try {
            const existingToken = await env.PORTAL_KV.get(`cust:${_custId}`);
            if (existingToken) {
              const stored = await env.PORTAL_KV.get(existingToken, { type: 'json' });
              if (stored && stored.expiresAt > Date.now()) {
                portalLink = `${PORTAL_URL}/p/${existingToken}`;
              }
            }
            if (!portalLink) {
              const rand    = crypto.getRandomValues(new Uint8Array(32));
              const token   = [...rand].map(b => b.toString(16).padStart(2, '0')).join('');
              const ttlSecs = 365 * 24 * 60 * 60;
              await env.PORTAL_KV.put(token, JSON.stringify({ customerId: _custId, createdAt: Date.now(), expiresAt: Date.now() + ttlSecs * 1000 }), { expirationTtl: ttlSecs });
              await env.PORTAL_KV.put(`cust:${_custId}`, token, { expirationTtl: ttlSecs });
              portalLink = `${PORTAL_URL}/p/${token}`;
            }
          } catch(e) {}
        }

        if (preview) {
          return new Response(JSON.stringify({
            ok: true,
            preview: { contactEmail, contactName, contactFirst, planName, propertyName, endDateFmt, optionA, optionB, portalLink },
          }), { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
        }

        if (!STRIPE_KEY || !env.RESEND_API_KEY) return new Response(
          JSON.stringify({ error: 'Missing Stripe or email API keys.' }),
          { status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

        // Find or create Stripe customer for the contact
        const srchRes  = await fetch(
          `https://api.stripe.com/v1/customers?email=${encodeURIComponent(contactEmail)}&limit=1`,
          { headers: { Authorization: `Bearer ${STRIPE_KEY}`, 'Stripe-Version': STRIPE_VERSION } });
        const srchData = await srchRes.json();
        let stripeCustId;
        if (srchData.data?.length > 0) {
          stripeCustId = srchData.data[0].id;
        } else {
          const cc = await stripePost(STRIPE_KEY, '/v1/customers', { email: contactEmail, name: contactName });
          stripeCustId = cc.id;
        }

        const expiresAt = Math.floor(Date.now() / 1000) + 30 * 86400;
        const quoteFooter = 'Questions? Reply to this email or call us at (480) 604-8622.';

        // Stripe Quotes require a Product ID in price_data — create one-time products
        const prodA = await stripePost(STRIPE_KEY, '/v1/products', {
          name: `${planName} — Option A`,
          description: optionA.description.slice(0, 500),
        });
        const quoteA = await stripePost(STRIPE_KEY, '/v1/quotes', {
          customer:                               stripeCustId,
          expires_at:                             expiresAt,
          header:                                 `${planName} — Renewal Proposal`,
          footer:                                 quoteFooter,
          'metadata[renewal_type]':               'contract_renewal',
          'metadata[contract_id]':                contractId,
          'metadata[option]':                     'A',
          'line_items[0][price_data][currency]':  'usd',
          'line_items[0][price_data][unit_amount]': String(Math.round(annualValue * 100)),
          'line_items[0][price_data][product]':   prodA.id,
          'line_items[0][quantity]':              '1',
        });
        await stripePost(STRIPE_KEY, `/v1/quotes/${quoteA.id}/finalize`, {});
        const quoteAAcceptUrl = `https://portal.cjbcomfort.com/accept-renewal?id=${quoteA.id}`;
        const quoteAUrl       = quoteAAcceptUrl;

        // Create and finalize Quote B (if upgrade price is set)
        let quoteBId = '', quoteBUrl = '', quoteBAcceptUrl = '';
        if (optionB) {
          const prodB = await stripePost(STRIPE_KEY, '/v1/products', {
            name: `${planName} — Option B`,
            description: optionB.description.slice(0, 500),
          });
          const quoteB = await stripePost(STRIPE_KEY, '/v1/quotes', {
            customer:                               stripeCustId,
            expires_at:                             expiresAt,
            header:                                 `${planName} — Renewal Proposal`,
            footer:                                 quoteFooter,
            'metadata[renewal_type]':               'contract_renewal',
            'metadata[contract_id]':                contractId,
            'metadata[option]':                     'B',
            'line_items[0][price_data][currency]':  'usd',
            'line_items[0][price_data][unit_amount]': String(Math.round(upgradePrice * 100)),
            'line_items[0][price_data][product]':   prodB.id,
            'line_items[0][quantity]':              '1',
          });
          await stripePost(STRIPE_KEY, `/v1/quotes/${quoteB.id}/finalize`, {});
          quoteBId        = quoteB.id;
          quoteBAcceptUrl = `https://portal.cjbcomfort.com/accept-renewal?id=${quoteB.id}`;
          quoteBUrl       = quoteBAcceptUrl;
        }

        // Send proposal email
        const subject = `${planName} — Your Renewal Options`;
        await sendEmail(env.RESEND_API_KEY, {
          to:      contactEmail,
          subject,
          html:    emailRenewalProposalHtml({
            contactFirst,
            planName,
            propertyName,
            endDateFmt,
            optionA: { ...optionA, url: quoteAAcceptUrl },
            optionB: optionB ? { ...optionB, url: quoteBAcceptUrl } : null,
            portalLink,
            customNote,
          }),
        });
        logCommunication(env, {
          type:    'Email',
          trigger: 'Contract Renewal Proposal',
          sentTo:  contactEmail,
          subject,
        }).catch(() => {});

        const today = new Date().toISOString().split('T')[0];
        await airtablePatch('Maintenance Contracts', contractId, {
          'Renewal Invoice Sent':   today,
          'Renewal Quote A URL':    quoteAUrl || null,
          'Renewal Quote B URL':    quoteBUrl || null,
          'Option A Price':         optionA.price || null,
          ...(optionB ? { 'Renewal Upgrade Price': optionB.price || null } : {}),
        });

        return new Response(JSON.stringify({
          ok: true, quoteAId: quoteA.id, quoteAUrl,
          ...(optionB ? { quoteBId, quoteBUrl } : {}),
        }), { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

      } catch(err) {
        return new Response(JSON.stringify({ error: err.message }),
          { status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      }
    }

    if (path === '/api/contract/reset-renewal' && request.method === 'POST') {
      try {
        const { contractId, quoteAId, quoteBId } = await request.json();
        if (!contractId) return new Response(JSON.stringify({ error: 'contractId required' }), { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
        const STRIPE_KEY = env.STRIPE_SECRET_KEY;
        const cancelled = [];
        for (const qId of [quoteAId, quoteBId].filter(Boolean)) {
          try {
            await stripePost(STRIPE_KEY, `/v1/quotes/${qId}/cancel`, {});
            cancelled.push(qId);
          } catch(e) { cancelled.push(`${qId} (already closed: ${e.message})`); }
        }
        await airtablePatch('Maintenance Contracts', contractId, {
          'Renewal Invoice Sent': null,
          'Renewal Quote A URL':  null,
          'Renewal Quote B URL':  null,
        });
        return new Response(JSON.stringify({ ok: true, cancelled }), { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      } catch(e) {
        return new Response(JSON.stringify({ error: e.message }), { status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      }
    }

    if (path === '/api/contract/backfill-quote-urls' && request.method === 'POST') {
      try {
        const { contractId, quoteAId, quoteBId } = await request.json();
        if (!contractId || !quoteAId) return new Response(JSON.stringify({ error: 'contractId and quoteAId required' }), { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
        const STRIPE_KEY = env.STRIPE_SECRET_KEY;
        const quoteAUrl = `https://portal.cjbcomfort.com/accept-renewal?id=${quoteAId}`;
        const quoteBUrl = quoteBId ? `https://portal.cjbcomfort.com/accept-renewal?id=${quoteBId}` : '';
        await airtablePatch('Maintenance Contracts', contractId, {
          'Renewal Quote A URL': quoteAUrl,
          'Renewal Quote B URL': quoteBUrl || null,
        });
        return new Response(JSON.stringify({ ok: true, quoteAUrl, quoteBUrl }), { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      } catch(e) {
        return new Response(JSON.stringify({ error: e.message }), { status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      }
    }

    if (path === '/api/config/stripe-pk' && request.method === 'GET') {
      const pk = env.STRIPE_PUBLISHABLE_KEY || '';
      return new Response(JSON.stringify({ publishableKey: pk }),
        { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
    }

    // ── Charge a card via Stripe Elements PaymentMethod ───────────────────
    if (path === '/api/invoice/charge-card' && request.method === 'POST') {
      try {
        const { workOrderId, paymentMethodId } = await request.json();
        if (!workOrderId) throw new Error('workOrderId required');
        if (!paymentMethodId) throw new Error('paymentMethodId required');
        const STRIPE_KEY = env.STRIPE_SECRET_KEY;

        const wo = await airtableGetById('Work Orders', workOrderId);
        const stripeInvoiceId = (wo.fields['Stripe Invoice ID'] || '').trim();
        if (!stripeInvoiceId) {
          return new Response(JSON.stringify({ error: 'No Stripe invoice on file for this work order. Create an invoice first.' }),
            { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
        }

        // Attach metadata before charging
        await stripePost(STRIPE_KEY, `/v1/invoices/${stripeInvoiceId}`, {
          'metadata[payment_method]': 'Card — key-in',
          'metadata[collected_by]':   'Admin — manual entry'
        });

        // Pay the open invoice with the supplied PaymentMethod
        const paid = await stripePost(STRIPE_KEY, `/v1/invoices/${stripeInvoiceId}/pay`, {
          payment_method: paymentMethodId,
          off_session:    'true'
        });

        if (paid.status === 'paid') {
          // Patch Airtable immediately — don't wait for the webhook (avoids race on UI refresh)
          await airtablePatch('Work Orders', workOrderId, { 'Status': 'Paid' });
          return new Response(JSON.stringify({ ok: true }),
            { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
        } else {
          return new Response(JSON.stringify({ error: `Stripe returned status: ${paid.status}` }),
            { status: 402, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
        }
      } catch (err) {
        return new Response(JSON.stringify({ error: err.message }),
          { status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      }
    }

    // ── Mark invoice paid out-of-band (cash / check) ─────────────────────
    if (path === '/api/invoice/pay-offline' && request.method === 'POST') {
      try {
        const { workOrderId, method, checkNumber, amount, slot = 'standard' } = await request.json();
        if (!workOrderId) throw new Error('workOrderId required');
        const STRIPE_KEY = env.STRIPE_SECRET_KEY;

        const wo = await airtableGetById('Work Orders', workOrderId);
        // A WO can have up to three invoices linked simultaneously (customer deposit, customer
        // final balance/standard, and the internal EA rebate receivable) — slot picks which one.
        const stripeInvoiceIdField = slot === 'deposit'   ? 'Deposit Invoice Stripe ID'
                                    : slot === 'ea_rebate' ? 'EA Rebate Invoice Stripe ID'
                                    : 'Stripe Invoice ID';
        const stripeInvoiceId = (wo.fields[stripeInvoiceIdField] || '').trim();
        if (!stripeInvoiceId) {
          // No Stripe invoice on this WO — nothing to do, not an error
          return new Response(JSON.stringify({ ok: true, skipped: true }),
            { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
        }

        // Airtable Payment Method is a select field — must match exact option values
        const paymentMethodSelect = method === 'check'  ? 'Check'
          : (method === 'keyin' || method === 'card')   ? 'Credit Card'
          : 'Cash';
        // Human-readable note includes check number detail
        const paymentNote = method === 'check'
          ? `Check${checkNumber ? ' #' + checkNumber : ''}`
          : paymentMethodSelect;

        // Check current Stripe invoice status — $0 warranty invoices are auto-paid
        // by Stripe immediately on send, so calling /pay again would throw an error.
        const stripeInv  = await stripeGet(STRIPE_KEY, `/v1/invoices/${stripeInvoiceId}`);
        const paidDate   = new Date().toISOString().split('T')[0];
        // A WO can have up to three Invoice records linked at once (deposit, final/standard,
        // EA rebate) — match the one whose own Stripe Invoice ID matches the invoice we're
        // actually acting on here, rather than blindly taking the first link.
        const linkedInvIdsForSlot = wo.fields['Invoice'] || [];
        let atInvId = null;
        for (const invId of linkedInvIdsForSlot) {
          try {
            const candidate = await airtableGetById('Invoices', invId);
            if (candidate.fields['Stripe Invoice ID'] === stripeInvoiceId) { atInvId = invId; break; }
          } catch(e) { /* skip */ }
        }
        if (!atInvId) atInvId = linkedInvIdsForSlot[0] || null; // legacy fallback

        if (stripeInv.status === 'paid') {
          // Already paid (auto-paid $0 or previously collected) — just sync Airtable.
          // Never flip the WO/Jobs to Paid for the EA rebate slot — that's CJB's own
          // receivable, not the customer's job-completion state.
          if (slot !== 'ea_rebate') {
            await airtablePatch('Work Orders', wo.id, { 'Status': 'Paid' });
            await patchBillableJobs(wo.fields['Jobs'] || [], 'Paid');
          }
          if (atInvId) {
            await airtablePatch('Invoices', atInvId, {
              'Status':         'Paid in Full',
              'Paid Date':      paidDate,
              'Amount Paid':    (stripeInv.amount_paid || 0) / 100,
            });
          }
          return new Response(JSON.stringify({ ok: true }),
            { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
        }

        // Determine invoice total and whether this is a partial payment.
        // amount_due = full balance Stripe expects; amount_remaining = after any prior Stripe payments.
        const invoiceTotal = (stripeInv.amount_due || 0) / 100;
        const payAmount    = (amount && Number(amount) > 0) ? Number(amount) : invoiceTotal;

        // Read prior partial payments already recorded in Airtable Invoice
        let priorPaid        = 0;
        let priorPayNotes    = '';
        if (atInvId) {
          try {
            const atInv   = await airtableGetById('Invoices', atInvId);
            priorPaid      = Number(atInv.fields['Amount Paid'] || 0);
            priorPayNotes  = atInv.fields['Payment Notes'] || '';
          } catch(e) { /* non-fatal */ }
        }

        const totalPaid  = priorPaid + payAmount;
        const balanceDue = Math.max(0, invoiceTotal - totalPaid);
        // Treat as full if the remaining balance is ≤ 1¢ (rounding tolerance)
        const isFullPayment = balanceDue <= 0.01;

        // Append timestamped payment note
        const dateStr    = new Date().toLocaleDateString('en-US', { month: 'short', day: 'numeric', year: 'numeric' });
        const newNote    = `${dateStr}: $${payAmount.toFixed(2)} — ${paymentNote}`;
        const allNotes   = priorPayNotes ? `${priorPayNotes}\n${newNote}` : newNote;

        if (!isFullPayment) {
          // ── Partial / deposit payment ────────────────────────────────────
          // Use deposit fields; leave Stripe invoice open.
          // Payment Method is a multiple-select field — must pass an array.
          // Balance Due is a formula field — don't write it.
          if (atInvId) {
            await airtablePatch('Invoices', atInvId, {
              'Status':            'Deposit Paid',
              'Amount Paid':       totalPaid,
              'Deposit Amount':    payAmount,
              'Deposit Paid':      true,
              'Deposit Paid Date': paidDate,
              'Payment Method':    [paymentMethodSelect],
              'Payment Notes':     allNotes,
            });
          }
          // Update Stripe invoice footer — visible to customer on hosted invoice + PDF.
          // Appends to any existing footer text rather than replacing it.
          try {
            const depositLine = `Deposit received: $${payAmount.toFixed(2)} (${paymentNote}) on ${dateStr} · Balance due: $${balanceDue.toFixed(2)}`;
            const existingFooter = (stripeInv.footer || '').trim();
            const newFooter = existingFooter ? `${existingFooter}\n${depositLine}` : depositLine;
            await stripePost(STRIPE_KEY, `/v1/invoices/${stripeInvoiceId}`, {
              footer: newFooter,
              'metadata[deposit_received]': `$${payAmount.toFixed(2)} — ${paymentNote} — ${dateStr}`,
              'metadata[balance_due]':      `$${balanceDue.toFixed(2)}`,
            });
          } catch(e) { /* non-fatal — Airtable already has the record */ }

          // Append a note to the WO Internal Notes for visibility
          const existingNotes = (wo.fields['Internal Notes'] || '');
          const partialNote   = `\n[Deposit: $${payAmount.toFixed(2)} — ${paymentNote} — ${dateStr}]`;
          await airtablePatch('Work Orders', workOrderId, {
            'Internal Notes': existingNotes + partialNote
          });
          return new Response(JSON.stringify({ ok: true, partial: true, amountPaid: payAmount, totalPaid, balanceDue }),
            { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
        }

        // ── Full payment ─────────────────────────────────────────────────
        // Finalize draft invoices first — Stripe rejects /pay on a draft.
        if (stripeInv.status === 'draft') {
          await stripePost(STRIPE_KEY, `/v1/invoices/${stripeInvoiceId}/finalize`, {
            auto_advance: 'false'  // don't auto-send to customer
          });
        }
        // Update Stripe invoice metadata, then mark paid out of band.
        await stripePost(STRIPE_KEY, `/v1/invoices/${stripeInvoiceId}`, {
          'metadata[payment_method]': paymentNote,
          'metadata[collected_by]':   'Technician — on site'
        });
        // Triggers invoice.paid webhook → worker updates WO status to Paid
        await stripePost(STRIPE_KEY, `/v1/invoices/${stripeInvoiceId}/pay`, {
          paid_out_of_band: 'true'
        });

        // Also sync Airtable Invoice so it shows correct totals even before webhook fires
        // Balance Due is a formula field — don't write it.
        // Payment Method is multiple-select — must be an array.
        if (atInvId) {
          await airtablePatch('Invoices', atInvId, {
            'Status':          'Paid in Full',
            'Paid Date':       paidDate,
            'Amount Paid':     totalPaid,
            'Payment Method':  [paymentMethodSelect],
            'Payment Notes':   allNotes,
          });
        }

        // Create Wave bookkeeping invoice for EA rebate receivable.
        // Wave API never emails on invoiceCreate/invoiceApprove — safe to run without
        // notifying the EA contact. Customer = Efficiency Arizona, not the homeowner.
        if (slot === 'ea_rebate' && env.WAVE_API_KEY) {
          try {
            const WAVE_KEY   = env.WAVE_API_KEY;
            const eaCustId   = await waveEnsureCustomer(WAVE_KEY, 'Efficiency Arizona', 'incentives@efficiencyarizona.com', null);
            const waveProdId = await waveEnsureServiceProduct(WAVE_KEY);
            const today3     = new Date().toISOString().split('T')[0];
            const waveInv    = await waveQuery(WAVE_KEY, `
              mutation($input: InvoiceCreateInput!) {
                invoiceCreate(input: $input) {
                  invoice { id invoiceNumber }
                  didSucceed
                  inputErrors { message path code }
                }
              }`, {
              input: {
                businessId: WAVE_BUSINESS_ID,
                customerId: eaCustId,
                invoiceDate: today3,
                dueDate:    today3,
                memo: `EA HEAR Rebate — ${wo.fields['Job Name'] || workOrderId}`,
                items: [{
                  productId:   waveProdId,
                  description: 'EA HEAR Rebate',
                  quantity:    '1',
                  unitPrice:   String(invoiceTotal.toFixed(2)),
                }]
              }
            });
            if (waveInv.invoiceCreate.didSucceed) {
              await waveQuery(WAVE_KEY, `
                mutation($input: InvoiceApproveInput!) {
                  invoiceApprove(input: $input) { didSucceed inputErrors { message } }
                }`, { input: { invoiceId: waveInv.invoiceCreate.invoice.id } });
            } else {
              console.error('Wave EA rebate invoiceCreate failed:', JSON.stringify(waveInv.invoiceCreate.inputErrors));
            }
          } catch (waveErr) {
            console.error('Wave EA rebate sync failed:', waveErr.message);
            // non-fatal — payment recorded; Wave invoice can be created manually
          }
        }

        return new Response(JSON.stringify({ ok: true }),
          { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      } catch (err) {
        return new Response(JSON.stringify({ error: err.message }),
          { status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      }
    }

    // ── Manual invoice reminder / resend ─────────────────────────────────
    if (path === '/api/send-invoice-reminder' && request.method === 'POST') {
      try {
        const { stripeInvoiceId } = await request.json();
        if (!stripeInvoiceId) return new Response(JSON.stringify({ error: 'stripeInvoiceId required' }),
          { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

        // Look up the Airtable invoice by its Stripe Invoice ID field
        const invSearch = await fetch(
          `https://api.airtable.com/v0/${AIRTABLE_BASE_ID}/Invoices?filterByFormula=${encodeURIComponent(`{Stripe Invoice ID}="${stripeInvoiceId}"`)}&maxRecords=1`,
          { headers: { Authorization: `Bearer ${AIRTABLE_API_KEY}` } }
        );
        if (!invSearch.ok) return new Response(JSON.stringify({ error: 'Airtable lookup failed' }),
          { status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
        const { records: invRecs = [] } = await invSearch.json();
        const atInv = invRecs[0] || null;
        if (!atInv) return new Response(JSON.stringify({ error: 'Invoice not found in Airtable' }),
          { status: 404, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

        const f = atInv.fields;
        const custId = (f['Customers'] || [])[0];
        if (!custId) return new Response(JSON.stringify({ error: 'No customer on invoice' }),
          { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

        const custRec = await airtableGetById('Customers', custId).catch(() => null);
        if (!custRec) return new Response(JSON.stringify({ error: 'Customer not found' }),
          { status: 404, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

        const custEmail = custRec.fields['Email'] || '';
        const custPhone = custRec.fields['Phone'] || '';
        const custName  = custRec.fields['Customer Name'] || '';
        const custFirst = custRec.fields['First Name'] || custName.split(' ')[0] || 'there';
        if (!custEmail) return new Response(JSON.stringify({ error: 'Customer has no email address' }),
          { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

        const stripeInvId = (f['Stripe Invoice ID'] || '').trim();
        let hostedUrl = '', amountDue = 0, invNumber = '';
        if (stripeInvId && env.STRIPE_SECRET_KEY) {
          const sr = await fetch(`https://api.stripe.com/v1/invoices/${stripeInvId}`,
            { headers: { Authorization: `Bearer ${env.STRIPE_SECRET_KEY}` } });
          if (sr.ok) {
            const sd  = await sr.json();
            hostedUrl = sd.hosted_invoice_url || '';
            amountDue = (sd.amount_due || 0) / 100;
            invNumber = sd.number || '';
          }
        }

        const dueDate = f['Due Date'] || '';
        const dueFmt  = dueDate ? new Date(dueDate + 'T12:00:00').toLocaleDateString('en-US', { month:'long', day:'numeric', year:'numeric' }) : '';
        const amtStr  = amountDue > 0 ? ` ($${amountDue.toFixed(2)})` : '';
        const payStr  = hostedUrl ? ` Pay here: ${hostedUrl}` : '';

        const today       = new Date();
        const daysPastDue = dueDate ? Math.floor((today - new Date(dueDate + 'T12:00:00')) / 86400000) : 0;
        const todayStr    = today.toISOString().split('T')[0];

        const emailSubject = daysPastDue > 0
          ? `Reminder: your CJB Comfort invoice${invNumber ? ` #${invNumber}` : ''} is past due`
          : `Reminder: your CJB Comfort invoice${invNumber ? ` #${invNumber}` : ''} is due${dueFmt ? ` on ${dueFmt}` : ''}`;
        const emailBody = daysPastDue > 0
          ? `Your invoice${invNumber ? ` #${invNumber}` : ''}${amtStr} was due on ${dueFmt} and has not been paid. Please pay as soon as possible.`
          : `Your invoice${invNumber ? ` #${invNumber}` : ''}${amtStr} is due on ${dueFmt}. Please pay before the due date to avoid a late fee.`;
        const smsBody = `Hi ${custFirst} — a reminder about your CJB Comfort invoice${amtStr}${dueFmt ? ` due ${dueFmt}` : ''}.${payStr} Questions? Call/text ${OFFICE_PHONE}. – CJB Comfort`;

        await sendEmail(env.RESEND_API_KEY, {
          to: custEmail, subject: emailSubject,
          html: emailOverdueHtml({ customerName: custFirst, invoiceNumber: invNumber, amountDue, hostedUrl, dueDate, daysOverdue: Math.max(daysPastDue, 0), bodyText: emailBody, isWarning: daysPastDue >= 25 }),
        }).catch(e => console.error('Manual reminder email error:', e));

        await logCommunication(env, { type: 'Email', trigger: 'Manual Reminder', sentTo: custEmail, subject: emailSubject, customerId: custId }).catch(() => {});

        if (custPhone && env.QUO_API_KEY) {
          await sendSms(env.QUO_API_KEY, custPhone, smsBody)
            .then(() => logCommunication(env, { type: 'SMS', trigger: 'Manual Reminder', sentTo: custPhone, subject: 'Manual reminder SMS', customerId: custId }))
            .catch(e => console.error('Manual reminder SMS error:', e));
        }

        // Notify Bridgett
        await sendEmail(env.RESEND_API_KEY, {
          to: ADMIN_EMAIL, replyTo: ADMIN_EMAIL,
          subject: `📋 Manual invoice reminder sent: ${custName}${amountDue ? ` — $${amountDue.toFixed(2)}` : ''}`,
          html: emailBase({ preheader: 'Manual reminder sent to customer.', body: `
            <p style="font-size:17px;font-weight:700;color:#111827;margin:0 0 16px;">Manual Reminder Sent</p>
            <p style="font-size:14px;color:#374151;line-height:1.6;margin:0 0 12px;">Reminder sent to <strong>${custName}</strong>${invNumber ? ` for invoice #${invNumber}` : ''}${amountDue ? ` ($${amountDue.toFixed(2)})` : ''} due ${dueFmt || 'N/A'}.</p>
            ${hostedUrl ? `<div style="text-align:center;"><a href="${hostedUrl}" style="display:inline-block;background:#c81f25;color:white;font-size:15px;font-weight:700;padding:13px 28px;border-radius:8px;text-decoration:none;">View Invoice ↗</a></div>` : ''}`,
          }),
        }).catch(() => {});

        return new Response(JSON.stringify({ ok: true, sent: true, to: custEmail }),
          { status: 200, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      } catch (err) {
        return new Response(JSON.stringify({ error: err.message }),
          { status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      }
    }

    // ── Invoice — apply credit note to reduce amount ──────────────────────
    if (path === '/api/invoice/adjust' && request.method === 'POST') {
      try {
        const { stripeInvoiceId, newAmountCents, memo, notifyCustomer } = await request.json();
        if (!stripeInvoiceId || newAmountCents == null)
          return new Response(JSON.stringify({ error: 'stripeInvoiceId and newAmountCents required' }),
            { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

        const sr = await fetch(`https://api.stripe.com/v1/invoices/${stripeInvoiceId}`,
          { headers: { Authorization: `Bearer ${env.STRIPE_SECRET_KEY}` } });
        if (!sr.ok) return new Response(JSON.stringify({ error: 'Failed to fetch invoice from Stripe' }),
          { status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
        const sd = await sr.json();

        if (sd.status !== 'open') return new Response(JSON.stringify({ error: `Invoice is "${sd.status}" — can only adjust open (unpaid) invoices` }),
          { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

        const currentCents = sd.amount_due;
        const creditCents  = currentCents - newAmountCents;
        if (creditCents <= 0) return new Response(JSON.stringify({ error: 'New amount must be less than the current amount due' }),
          { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

        // Create the Stripe credit note — keeps the same invoice ID, just lowers amount_due
        const cnBody = new URLSearchParams({ invoice: stripeInvoiceId, amount: String(creditCents), reason: 'order_change' });
        if (memo) cnBody.set('memo', memo);
        const cnRes = await fetch('https://api.stripe.com/v1/credit_notes', {
          method: 'POST',
          headers: { Authorization: `Bearer ${env.STRIPE_SECRET_KEY}`, 'Content-Type': 'application/x-www-form-urlencoded' },
          body: cnBody,
        });
        if (!cnRes.ok) {
          const cnErr = await cnRes.json();
          return new Response(JSON.stringify({ error: cnErr?.error?.message || 'Credit note creation failed' }),
            { status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
        }
        const cn = await cnRes.json();

        const newAmountDollars = newAmountCents / 100;
        const creditDollars    = creditCents / 100;

        // Update Airtable invoice record
        const invSearch = await fetch(
          `https://api.airtable.com/v0/${AIRTABLE_BASE_ID}/Invoices?filterByFormula=${encodeURIComponent(`{Stripe Invoice ID}="${stripeInvoiceId}"`)}&maxRecords=1`,
          { headers: { Authorization: `Bearer ${AIRTABLE_API_KEY}` } }
        );
        const { records: invRecs = [] } = await invSearch.json();
        const atInv = invRecs[0] || null;
        let custId = null, custName = '', custEmail = '', custFirst = '';

        if (atInv) {
          custId = (atInv.fields['Customers'] || [])[0] || null;
          const existingNotes = atInv.fields['Internal Notes'] || '';
          const noteLine = `\nAdjustment ${new Date().toISOString().split('T')[0]}: −$${creditDollars.toFixed(2)} credit${memo ? ` — ${memo}` : ''}`;
          await airtablePatch('Invoices', atInv.id, {
            'Amount': newAmountDollars,
            'Internal Notes': (existingNotes + noteLine).trim(),
          }).catch(() => {});
        }

        if (custId) {
          const custRec = await airtableGetById('Customers', custId).catch(() => null);
          if (custRec) {
            custName  = custRec.fields['Customer Name'] || '';
            custEmail = custRec.fields['Email'] || '';
            custFirst = custRec.fields['First Name'] || custName.split(' ')[0] || 'there';
          }
        }

        // Optionally resend the updated invoice to customer via Stripe
        if (notifyCustomer && custEmail) {
          await fetch(`https://api.stripe.com/v1/invoices/${stripeInvoiceId}/send`, {
            method: 'POST',
            headers: { Authorization: `Bearer ${env.STRIPE_SECRET_KEY}`, 'Content-Type': 'application/x-www-form-urlencoded' },
          }).catch(() => {});
          if (custId) {
            await logCommunication(env, {
              type: 'Email', trigger: 'Invoice Adjusted',
              sentTo: custEmail, subject: `Updated invoice — ${sd.number || stripeInvoiceId}`,
              customerId: custId,
            }).catch(() => {});
          }
        }

        // Admin summary
        await sendEmail(env.RESEND_API_KEY, {
          to: ADMIN_EMAIL, replyTo: ADMIN_EMAIL,
          subject: `Invoice adjusted: ${custName || '(customer)'} — −$${creditDollars.toFixed(2)} credit`,
          html: emailBase({ body: `
            <p style="font-size:17px;font-weight:700;color:#111827;margin:0 0 16px;">Invoice Adjusted</p>
            <table style="width:100%;border-collapse:collapse;font-size:14px;color:#374151;line-height:2;">
              <tr><td style="color:#6b7280;padding-right:16px;">Customer</td><td>${custName || sd.customer_name || '—'}</td></tr>
              <tr><td style="color:#6b7280;">Invoice</td><td>${sd.number || stripeInvoiceId}</td></tr>
              <tr><td style="color:#6b7280;">Previous amount</td><td>$${(currentCents/100).toFixed(2)}</td></tr>
              <tr><td style="color:#6b7280;">Credit applied</td><td style="color:#059669;">−$${creditDollars.toFixed(2)}</td></tr>
              <tr><td style="color:#6b7280;font-weight:700;">New amount due</td><td style="font-weight:700;">$${newAmountDollars.toFixed(2)}</td></tr>
              ${memo ? `<tr><td style="color:#6b7280;">Note</td><td>${memo}</td></tr>` : ''}
              <tr><td style="color:#6b7280;">Customer notified</td><td>${notifyCustomer ? 'Yes — invoice resent via Stripe' : 'No'}</td></tr>
            </table>
            ${sd.hosted_invoice_url ? `<div style="text-align:center;margin-top:20px;"><a href="${sd.hosted_invoice_url}" style="display:inline-block;background:#c81f25;color:white;font-size:15px;font-weight:700;padding:13px 28px;border-radius:8px;text-decoration:none;">View Invoice ↗</a></div>` : ''}
          `}),
        }).catch(() => {});

        return new Response(JSON.stringify({ ok: true, creditNoteId: cn.id, newAmount: newAmountDollars, creditAmount: creditDollars }),
          { status: 200, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      } catch (err) {
        return new Response(JSON.stringify({ error: err.message }),
          { status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      }
    }

    // ── Stripe Invoice — create / update ─────────────────────────────────
    if (path === '/api/invoice' && request.method === 'POST') {
      try {
        const body = await request.json();
        const { workOrderId, notes } = body;
        const invoiceType    = body.invoiceType   || 'standard'; // 'standard' | 'deposit' | 'final_balance' | 'ea_rebate'
        // EA rebate invoices are an internal receivable (EA owes CJB, not the customer) - always
        // billed to the shared EA customer record regardless of what's passed in, and never sent
        // by email (sendNow forced false) since there's no one to email it to.
        const customerId = invoiceType === 'ea_rebate' ? EA_REBATE_CUSTOMER_ID : body.customerId;
        const sendNow     = invoiceType === 'ea_rebate' ? false : body.sendNow;
        const depositAmount  = body.depositAmount || 0;          // dollar amount for deposit invoices
        const discountType   = body.discountType  || 'pct';      // 'pct' | 'dollar'
        const discountValue  = Number(body.discountValue) || 0;  // percent (0-100) or dollar amount
        const discountReason    = body.discountReason || '';
        const ccEmails          = (body.ccEmails || []).filter(e => e && typeof e === 'string' && e.includes('@'));
        const paymentCollected  = body.paymentCollected || null; // { method, amount, date, note? }

        if (!customerId) throw new Error('customerId is required');

        // For deposit invoices, keep the real estimate line items (so the customer can see
        // what the deposit is against) and add a single balancing credit line so the
        // invoice's net total still equals only the deposit being collected now — the rest
        // stays due on the final invoice. Falls back to a flat "Deposit" line when no
        // estimate lines were passed, or when the deposit isn't actually less than them.
        let lineItems = body.lineItems || [];
        if (invoiceType === 'deposit') {
          if (!depositAmount || depositAmount <= 0) throw new Error('depositAmount is required for deposit invoices');
          if (lineItems.length) {
            const estimateSubtotal = lineItems.reduce((s, li) => s + ((li.unitPrice || 0) * (li.quantity || 1)), 0);
            const balanceNotDueYet = Math.round((estimateSubtotal - depositAmount) * 100) / 100;
            lineItems = balanceNotDueYet > 0.004
              ? [...lineItems, { productName: 'Balance due upon completion', quantity: 1, unitPrice: -balanceNotDueYet }]
              : [{ productName: 'Deposit', quantity: 1, unitPrice: depositAmount }];
          } else {
            lineItems = [{ productName: 'Deposit', quantity: 1, unitPrice: depositAmount }];
          }
        }
        if (!lineItems?.length) throw new Error('At least one line item is required');

        const STRIPE_KEY = env.STRIPE_SECRET_KEY;
        if (!STRIPE_KEY) throw new Error('STRIPE_SECRET_KEY not configured in Worker environment');

        // 1. Get customer from Airtable
        const custRec   = await airtableGetById('Customers', customerId);
        const custEmail = (custRec.fields['Email']         || '').trim();
        const custName  = (custRec.fields['Customer Name'] || '').trim();
        if (!custEmail) throw new Error(`Customer "${custName}" has no email — required for Stripe invoicing`);

        const billingAddr  = (custRec.fields['Billing Address'] || '').trim();
        const billingCity  = (custRec.fields['Billing City']    || '').trim();
        const billingState = (custRec.fields['Billing State']   || '').trim();
        const billingZip   = (custRec.fields['Billing Zip']     || '').trim();
        const addrParams   = {};
        if (billingAddr)  addrParams['address[line1]']       = billingAddr;
        if (billingCity)  addrParams['address[city]']        = billingCity;
        if (billingState) addrParams['address[state]']       = billingState;
        if (billingZip)   addrParams['address[postal_code]'] = billingZip;
        if (billingAddr)  addrParams['address[country]']     = 'US';

        // 2. Get Work Order record (needed for existing-draft check and WO name)
        let woRecord = null;
        if (workOrderId) {
          woRecord = await airtableGetById('Work Orders', workOrderId);
        }

        // For deposit invoices, carry over the EA (Efficiency Arizona) disclosure from the
        // linked estimate (Stripe Quote) — it lives only on the quote's description/footer
        // and is never generated fresh for an invoice, so it has to be copied over here or
        // it's lost. Quotes split it across description (project/equipment identity, ≤500
        // chars) and footer (financial breakdown + signature, ≤5000 chars) — mirrored below.
        let quoteDescription = '';
        let quoteFooter      = '';
        if (invoiceType === 'deposit') {
          const linkedQuoteId = (woRecord?.fields?.['Stripe Quote ID'] || '').trim();
          if (linkedQuoteId) {
            try {
              const linkedQuote = await stripeGet(STRIPE_KEY, `/v1/quotes/${linkedQuoteId}`);
              quoteDescription = linkedQuote.description || '';
              quoteFooter       = linkedQuote.footer      || '';
            } catch (e) { /* best effort — invoice still gets created without the disclosure */ }
          }
        }

        // 3. Find or create Stripe customer
        let stripeCustId;
        const srchRes  = await fetch(
          `https://api.stripe.com/v1/customers?email=${encodeURIComponent(custEmail)}&limit=1`,
          { headers: { Authorization: `Bearer ${STRIPE_KEY}` } }
        );
        const srchData = await srchRes.json();
        if (srchData.data?.length > 0) {
          stripeCustId = srchData.data[0].id;
          if (Object.keys(addrParams).length) {
            await stripePost(STRIPE_KEY, `/v1/customers/${stripeCustId}`, addrParams);
          }
        } else {
          const cc = await stripePost(STRIPE_KEY, '/v1/customers', { email: custEmail, name: custName, ...addrParams });
          stripeCustId = cc.id;
        }

        // Build shared values used in both update-in-place and new-invoice paths
        const woUnwrap = key => {
          const v = woRecord?.fields?.[key];
          return Array.isArray(v) ? (v[0] || '') : (v || '');
        };
        const woName      = woRecord?.fields?.['Work Order Name'] || '';
        const svcAddr     = [woUnwrap('Service Address'), woUnwrap('City'), woUnwrap('State'), woUnwrap('Zip')]
          .filter(Boolean).join(', ');
        const descParts   = [];
        if (svcAddr) descParts.push(`Service Address: ${svcAddr}`);
        if (quoteDescription) descParts.push(quoteDescription);
        if (notes)   descParts.push(notes);
        const fullDesc    = descParts.join('\n\n').slice(0, 500);
        const isCommercial = (custRec.fields['Type'] || '').toLowerCase() === 'commercial';

        // Helper: attach line items directly to a known Stripe invoice ID.
        // Using the `invoice` param on invoiceitems guarantees attachment — no "floating
        // pending items" that rely on Stripe auto-collection (which proved unreliable here).
        const attachLineItems = async (invoiceId) => {
          for (const item of lineItems) {
            const qty      = Number(item.quantity) || 1;
            const isWhole  = Number.isInteger(qty);
            const stripeAmt  = Math.round((item.unitPrice || 0) * (isWhole ? 1 : qty) * 100);
            const stripeDesc = isWhole
              ? (item.productName || 'Service')
              : `${item.productName || 'Service'} (${qty}x)`;
            // Stripe rejects negative unit_amount_decimal — use 'amount' for credits/discounts
            const itemParams = { customer: stripeCustId, invoice: invoiceId, currency: 'usd', description: stripeDesc };
            if (stripeAmt < 0) {
              itemParams.amount = String(stripeAmt);
            } else {
              itemParams.unit_amount_decimal = String(stripeAmt);
              itemParams.quantity = isWhole ? String(Math.max(1, qty)) : '1';
            }
            await stripePost(STRIPE_KEY, '/v1/invoiceitems', itemParams);
          }
        };

        // 4. If a draft invoice already exists, delete it entirely and start fresh.
        //    Attempting to surgically delete individual line items proved unreliable —
        //    Stripe silently keeps items in some cases, causing doubles on every save.
        //    Deleting the whole draft and recreating is simpler and always correct.
        //    The new ID gets written back to Airtable immediately after creation.
        // Deposit invoices track their Stripe ID on their own dedicated field (see the
        // write-back below) — look there, not at the standard Stripe Invoice ID field,
        // or a re-saved deposit draft never gets found/deleted and piles up as an orphan.
        const existingStripeId = invoiceType === 'ea_rebate'
          ? (woRecord?.fields?.['EA Rebate Invoice Stripe ID'] || '').trim()
          : invoiceType === 'deposit'
          ? (woRecord?.fields?.['Deposit Invoice Stripe ID'] || '').trim()
          : (woRecord?.fields?.['Stripe Invoice ID'] || '').trim();
        let inv = null;

        if (existingStripeId) {
          try {
            const existingInv = await stripeGet(STRIPE_KEY, `/v1/invoices/${existingStripeId}`);
            if (existingInv.status === 'draft') {
              await stripeDelete(STRIPE_KEY, `/v1/invoices/${existingStripeId}`);
            }
          } catch (e) { /* invoice gone or inaccessible — proceed to create fresh */ }
        }

        // 5. Guard: delete any floating pending invoice items for this customer
        try {
          const pendRes  = await fetch(
            `https://api.stripe.com/v1/invoiceitems?customer=${stripeCustId}&limit=100`,
            { headers: { Authorization: `Bearer ${STRIPE_KEY}` } }
          );
          const pendData = await pendRes.json();
          for (const pitem of (pendData.data || [])) {
            if (!pitem.invoice) await stripeDelete(STRIPE_KEY, `/v1/invoiceitems/${pitem.id}`).catch(() => {});
          }
        } catch (e) { /* best effort */ }

        // 6. Create a fresh draft invoice
        const invParams = {
          customer:          stripeCustId,
          auto_advance:      'false',
          collection_method: 'send_invoice',
          days_until_due:    isCommercial ? '30' : '0'
        };
        if (fullDesc)     invParams.description = fullDesc;
        if (quoteFooter)  invParams.footer       = quoteFooter.slice(0, 5000);
        if (woName)   invParams['metadata[work_order]'] = woName;
        // Tag invoice type so the paid webhook knows what to do
        invParams['metadata[invoice_type]'] = invoiceType;
        if (workOrderId) invParams['metadata[airtable_wo_id]'] = workOrderId;
        // Receipt was sent at creation time — tell the webhook to skip the duplicate email
        if (paymentCollected) invParams['metadata[skip_payment_email]'] = 'true';
        inv = await stripePost(STRIPE_KEY, '/v1/invoices', invParams);

        // Compute subtotal and discount BEFORE attaching line items to Stripe
        const subtotal    = lineItems.reduce((s, li) => s + ((li.unitPrice || 0) * (li.quantity || 1)), 0);
        const discountAmt = discountValue > 0
          ? (discountType === 'pct' ? Math.round(subtotal * (discountValue / 100) * 100) / 100 : discountValue)
          : 0;
        if (discountAmt > 0) {
          const discLabel = discountReason
            ? `Discount — ${discountReason}`
            : discountType === 'pct' ? `Discount (${discountValue}%)` : 'Discount';
          lineItems = [...lineItems, { productName: discLabel, quantity: 1, unitPrice: -discountAmt }];
        }

        // 7. Attach line items directly to the new invoice (includes discount if any)
        await attachLineItems(inv.id);

        // 8. Before finalizing: purge any floating pending invoice items for this customer.
        //    When Stripe finalizes an invoice it auto-collects ALL unattached pending items
        //    for the customer onto it — doubling items if any strays exist from a prior
        //    failed save or the old "floating items" approach. Run this on every path
        //    (update-in-place AND new invoice) right before finalize.
        if (sendNow) {
          try {
            const pendRes  = await fetch(
              `https://api.stripe.com/v1/invoiceitems?customer=${stripeCustId}&pending=true&limit=100`,
              { headers: { Authorization: `Bearer ${STRIPE_KEY}` } }
            );
            const pendData = await pendRes.json();
            for (const pitem of (pendData.data || [])) {
              if (!pitem.invoice) {
                await stripeDelete(STRIPE_KEY, `/v1/invoiceitems/${pitem.id}`).catch(() => {});
              }
            }
          } catch (e) { /* best effort — don't block send */ }
        }
        const today   = new Date().toISOString().split('T')[0];
        const dueDate = new Date(Date.now() + (isCommercial ? 30 : 0) * 86400000).toISOString().split('T')[0];

        // 9. Finalize + send only if sendNow — otherwise leave as Stripe draft
        let finalInv = inv;
        if (sendNow) {
          await stripePost(STRIPE_KEY, `/v1/invoices/${inv.id}/finalize`, {});

          if (paymentCollected) {
            // Payment was collected in person — mark paid out-of-band instead of emailing invoice
            finalInv = await stripePost(STRIPE_KEY, `/v1/invoices/${inv.id}/pay`, { paid_out_of_band: 'true' });
            // Send a receipt email instead of an invoice email
            if (custEmail && env.RESEND_API_KEY) {
              const firstName      = custName.split(' ')[0] || custName;
              const receiptSubject = `Payment receipt from CJB Comfort${finalInv.number ? ` — ${finalInv.number}` : ''}`;
              await sendEmail(env.RESEND_API_KEY, {
                to:      custEmail,
                subject: receiptSubject,
                cc:      ccEmails,
                html:    emailPaymentThankYouHtml({
                  customerName:  firstName,
                  amountPaid:    paymentCollected.amount || (finalInv.amount_paid || 0) / 100,
                  invoiceNumber: finalInv.number || null,
                  googleReviewUrl: GOOGLE_REVIEW_URL,
                }),
              }).catch(e => console.error('Receipt email error:', e));
              logCommunication(env, {
                type:        'Email',
                trigger:     'Receipt Sent',
                sentTo:      custEmail,
                subject:     receiptSubject,
                customerId,
                workOrderId: workOrderId || null,
              }).catch(() => {});
            }
          } else {
            // Standard path — send Stripe invoice email + branded Resend email
            finalInv = await stripePost(STRIPE_KEY, `/v1/invoices/${inv.id}/send`, {});

            // Send our own branded invoice email via Resend (in addition to Stripe's)
            if (custEmail && env.RESEND_API_KEY) {
              const firstName      = custName.split(' ')[0] || custName;
              const isDeposit      = invoiceType === 'deposit';
              const isFinal        = invoiceType === 'final_balance';
              const invoiceSubject = isDeposit
                ? `Deposit invoice from CJB Comfort${finalInv.number ? ` — ${finalInv.number}` : ''}`
                : isFinal
                ? `Final balance due — CJB Comfort${finalInv.number ? ` — ${finalInv.number}` : ''}`
                : `Your invoice from CJB Comfort${finalInv.number ? ` — ${finalInv.number}` : ''}`;
              await sendEmail(env.RESEND_API_KEY, {
                to:      custEmail,
                subject: invoiceSubject,
                cc:      ccEmails,
                html:    emailInvoiceHtml({
                  customerName:  firstName,
                  invoiceNumber: finalInv.number || null,
                  total:         subtotal,
                  hostedUrl:     finalInv.hosted_invoice_url || '',
                  dueDate,
                  isDeposit,
                  isFinal,
                }),
              }).catch(e => console.error('Invoice email error:', e));
              logCommunication(env, {
                type:        'Email',
                trigger:     'Invoice Sent',
                sentTo:      custEmail,
                subject:     invoiceSubject,
                customerId,
                workOrderId: workOrderId || null,
              }).catch(() => {});
            }
          }
        }

        // 10. Create Wave invoice (only on sendNow — drafts don't go to Wave yet)
        let waveInvoiceId = null;
        if (sendNow && env.WAVE_API_KEY) {
          try {
            const WAVE_KEY   = env.WAVE_API_KEY;
            const waveCustId = await waveEnsureCustomer(WAVE_KEY, custName, custEmail, customerId);
            const waveProdId = await waveEnsureServiceProduct(WAVE_KEY);
            const today2     = new Date().toISOString().split('T')[0];
            const due2       = new Date(Date.now() + (isCommercial ? 30 : 0) * 86400000).toISOString().split('T')[0];
            const waveInv    = await waveQuery(WAVE_KEY, `
              mutation($input: InvoiceCreateInput!) {
                invoiceCreate(input: $input) {
                  invoice { id invoiceNumber viewUrl }
                  didSucceed
                  inputErrors { message path code }
                }
              }`, {
              input: {
                businessId:    WAVE_BUSINESS_ID,
                customerId:    waveCustId,
                invoiceDate:   today2,
                dueDate:       due2,
                memo:          notes || '',
                ...(finalInv.number ? { invoiceNumber: finalInv.number } : {}),
                items: lineItems.map(li => ({
                  productId:   waveProdId,
                  description: li.productName || 'Service',
                  quantity:    String(Number(li.quantity) || 1),
                  unitPrice:   String((li.unitPrice || 0).toFixed(2))
                }))
              }
            });
            if (!waveInv.invoiceCreate.didSucceed) {
              throw new Error(waveInv.invoiceCreate.inputErrors?.[0]?.message || 'Wave invoiceCreate failed');
            }
            waveInvoiceId = waveInv.invoiceCreate.invoice.id;
            // Approve the invoice so it shows as Accounts Receivable in Wave
            await waveQuery(WAVE_KEY, `
              mutation($input: InvoiceApproveInput!) {
                invoiceApprove(input: $input) { didSucceed inputErrors { message } }
              }`, { input: { invoiceId: waveInvoiceId } });
            // Store Wave Customer ID back to Airtable so future invoices skip the search
            await airtablePatch('Customers', customerId, { 'Wave Customer ID': waveCustId });
          } catch (waveErr) {
            // Wave failure doesn't block the Stripe invoice — log and continue
            console.error('Wave sync failed:', waveErr.message);
          }
        }

        // 10. Create or update Airtable Invoice record

        // Map invoiceType to Airtable Invoice Type select value.
        const atInvoiceType = invoiceType === 'deposit'        ? 'Deposit'
                            : invoiceType === 'final_balance'  ? 'Final — Balance Due'
                            : invoiceType === 'ea_rebate'       ? 'EA Rebate'
                            : 'Standard';

        const paidInFull  = paymentCollected && sendNow;
        const paidDate    = paymentCollected?.date || today;
        const atFields = {
          'Invoice Name':   `${custName} — ${today}${invoiceType === 'deposit' ? ' (Deposit)' : invoiceType === 'final_balance' ? ' (Final)' : invoiceType === 'ea_rebate' ? ' (EA Rebate)' : ''}`,
          'Customers':      [customerId],
          'Active':         true,
          'Status':         paidInFull ? 'Paid in Full' : sendNow ? 'Sent' : 'Draft',
          'Invoice Type':   atInvoiceType,
          'Invoice Date':   today,
          'Due Date':       dueDate,
          'Subtotal':       subtotal,
          'Stripe Invoice ID': finalInv.id,
          'Internal Notes': `Stripe Invoice ID: ${finalInv.id}${waveInvoiceId ? '\nWave Invoice ID: ' + waveInvoiceId : ''}${finalInv.hosted_invoice_url ? '\n' + finalInv.hosted_invoice_url : ''}${paymentCollected?.note ? '\nPayment note: ' + paymentCollected.note : ''}`,
          ...(sendNow ? { 'Sent Date': today } : {}),
          ...(paidInFull ? {
            'Paid Date':      paidDate,
            'Amount Paid':    paymentCollected.amount,
            'Payment Method': [paymentCollected.method],
            ...(paymentCollected.note ? { 'Payment Notes': paymentCollected.note } : {}),
          } : {}),
          ...(waveInvoiceId ? { 'Wave Exported': true, 'Wave Invoice ID': waveInvoiceId } : {}),
          // Deposit-specific fields
          ...(invoiceType === 'deposit' ? {
            'Deposit Required': true,
            'Deposit Amount':   depositAmount,
          } : {}),
          // Discount fields
          ...(discountAmt > 0 ? {
            'Discount Amount': discountAmt,
            'Discount Reason': discountReason || (discountType === 'pct' ? `${discountValue}%` : `$${discountAmt.toFixed(2)}`),
          } : {}),
        };
        if (workOrderId) atFields['Work Orders'] = [workOrderId];
        if (notes)       atFields['Notes']        = notes;

        // For deposit invoices: always create a NEW Airtable record (don't overwrite any existing invoice)
        // For final_balance: also create a new record (second invoice on the same WO)
        // For standard: check for existing draft invoice to update in place
        let atInvId;
        const isNewInvoiceType = invoiceType === 'deposit' || invoiceType === 'final_balance' || invoiceType === 'ea_rebate';
        const existingAtInvoiceId = isNewInvoiceType ? null :
          (woRecord?.fields?.['Invoice'] || [])[0] || null;

        if (existingAtInvoiceId) {
          await airtablePatch('Invoices', existingAtInvoiceId, atFields);
          atInvId = existingAtInvoiceId;
        } else {
          const atInv = await airtablePost('Invoices', atFields);
          atInvId = atInv.id;
        }

        // 11. Update Work Order with Stripe Invoice ID and status
        // For $0 invoices Stripe auto-pays immediately on send (status='paid').
        const zeroDollarAutoPaid = sendNow && finalInv.status === 'paid';
        if (workOrderId) {
          // Deposit and EA rebate invoices each write to their own dedicated field so the
          // main Stripe Invoice ID stays clean for the standard / final balance invoice —
          // a WO can have all three open at once (customer deposit, customer final balance,
          // and the internal EA rebate receivable) without them colliding.
          const stripeIdField = invoiceType === 'deposit'   ? 'Deposit Invoice Stripe ID'
                              : invoiceType === 'ea_rebate'  ? 'EA Rebate Invoice Stripe ID'
                              : 'Stripe Invoice ID';
          const woUpdate = { [stripeIdField]: finalInv.id };
          // Only set Total Amount on standard / final invoices billed to the actual customer —
          // not deposit (partial) or EA rebate (a different payer entirely, not part of what
          // the customer owes).
          if (invoiceType !== 'deposit' && invoiceType !== 'ea_rebate') woUpdate['Total Amount'] = subtotal - discountAmt;
          if (invoiceType !== 'ea_rebate' && finalInv.hosted_invoice_url) woUpdate['Internal Notes'] = finalInv.hosted_invoice_url;
          if (sendNow) {
            if (invoiceType === 'deposit') {
              // Deposit sent — don't flip WO to Invoiced; keep current status
              // (WO remains Scheduled/In Progress until deposit is paid)
            } else if (paidInFull) {
              // Payment already collected in person — mark WO as Paid immediately
              woUpdate['Status'] = 'Paid';
              await patchBillableJobs(woRecord?.fields?.['Jobs'] || [], 'Paid');
            } else {
              woUpdate['Status'] = zeroDollarAutoPaid ? 'Paid' : 'Invoiced';
              const jobStatus = zeroDollarAutoPaid ? 'Paid' : 'Invoiced';
              await patchBillableJobs(woRecord?.fields?.['Jobs'] || [], jobStatus);
            }
          }
          await airtablePatch('Work Orders', workOrderId, woUpdate);
        }

        // For $0 auto-paid: also flip Airtable Invoice record to Paid in Full now
        if (zeroDollarAutoPaid && atInvId) {
          const paidDate = new Date().toISOString().split('T')[0];
          await airtablePatch('Invoices', atInvId, {
            'Status':      'Paid in Full',
            'Paid Date':   paidDate,
            'Amount Paid': (finalInv.amount_paid || 0) / 100,
          });
        }

        return new Response(JSON.stringify({
          ok:              true,
          stripeInvoiceId: finalInv.id,
          hostedUrl:       finalInv.hosted_invoice_url || null,
          waveInvoiceId:   waveInvoiceId,
          isDraft:         !sendNow,
          airtableId:      atInvId
        }), { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

      } catch (err) {
        return new Response(JSON.stringify({ error: err.message }), {
          status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' }
        });
      }
    }

    // ── Stripe Quote — fetch ──────────────────────────────────────────────
    if (path.startsWith('/api/quote/') && request.method === 'GET') {
      const stripeQuoteId = path.replace('/api/quote/', '');
      const STRIPE_KEY = env.STRIPE_SECRET_KEY;
      if (!STRIPE_KEY) return new Response(JSON.stringify({ error: 'STRIPE_SECRET_KEY not configured' }), {
        status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' }
      });
      try {
        const [quote, lineItems] = await Promise.all([
          stripeGet(STRIPE_KEY, `/v1/quotes/${stripeQuoteId}`),
          stripeGet(STRIPE_KEY, `/v1/quotes/${stripeQuoteId}/line_items?limit=50`)
        ]);
        return new Response(JSON.stringify({
          id:          quote.id,
          status:      quote.status,
          hostedUrl:   quote.hosted_quote_url || null,
          pdfUrl:      quote.pdf             || null,
          quoteNumber: quote.number          || null,
          expiresAt:   quote.expires_at,
          amountTotal: (quote.amount_total   || 0) / 100,
          lines: (lineItems.data || []).map(l => ({
            description: l.description || '',
            quantity:    l.quantity    || 1,
            unitPrice:   (l.price?.unit_amount || 0) / 100
          }))
        }), { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      } catch (err) {
        return new Response(JSON.stringify({ error: err.message }), {
          status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' }
        });
      }
    }

    // ── Stripe Quote — send (finalize) ────────────────────────────────────
    if (path === '/api/quote/send' && request.method === 'POST') {
      try {
        const { stripeQuoteId, airtableQuoteId, workOrderId } = await request.json();
        const STRIPE_KEY = env.STRIPE_SECRET_KEY;
        if (!STRIPE_KEY) throw new Error('STRIPE_SECRET_KEY not configured');

        const finalizedQuote = await stripePost(STRIPE_KEY, `/v1/quotes/${stripeQuoteId}/finalize`, {});
        const hostedUrl  = finalizedQuote.hosted_quote_url || null;
        const quoteNumber = finalizedQuote.number          || null;
        const expiresAt  = finalizedQuote.expires_at
          ? new Date(finalizedQuote.expires_at * 1000).toISOString().split('T')[0]
          : null;

        if (airtableQuoteId) {
          const atUpdate = { 'Status': 'Open' };
          if (hostedUrl)   atUpdate['Stripe Quote URL']  = hostedUrl;
          if (quoteNumber) atUpdate['Quote Number']      = quoteNumber;
          if (expiresAt)   atUpdate['Expiration Date']   = expiresAt;
          await airtablePatch('Quotes', airtableQuoteId, atUpdate);
        }
        if (workOrderId) {
          await airtablePatch('Work Orders', workOrderId, { 'Status': 'Estimate Sent' });
        }

        return new Response(JSON.stringify({ ok: true, hostedUrl, quoteNumber }), {
          headers: { ...corsHeaders, 'Content-Type': 'application/json' }
        });
      } catch (err) {
        return new Response(JSON.stringify({ error: err.message }), {
          status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' }
        });
      }
    }

    // ── Stripe Quote — decline ────────────────────────────────────────────
    if (path === '/api/quote/decline' && request.method === 'POST') {
      try {
        const { stripeQuoteId, airtableQuoteId, workOrderId } = await request.json();
        const STRIPE_KEY = env.STRIPE_SECRET_KEY;
        if (!STRIPE_KEY) throw new Error('STRIPE_SECRET_KEY not configured');
        const today = new Date().toISOString().split('T')[0];

        if (stripeQuoteId) {
          await stripePost(STRIPE_KEY, `/v1/quotes/${stripeQuoteId}/cancel`, {});
        }
        if (airtableQuoteId) {
          await airtablePatch('Quotes', airtableQuoteId, { 'Status': 'Declined', 'Declined Date': today });
        }
        if (workOrderId) {
          let declineWoType = '';
          try { const dwo = await airtableGetById('Work Orders', workOrderId); declineWoType = dwo.fields?.['Work Order Type'] || ''; } catch(e) {}
          if (['Install Estimate', 'Estimate Only'].includes(declineWoType) || !declineWoType) {
            await airtablePatch('Work Orders', workOrderId, { 'Status': 'Estimate Declined' });
          }
        }

        return new Response(JSON.stringify({ ok: true }), {
          headers: { ...corsHeaders, 'Content-Type': 'application/json' }
        });
      } catch (err) {
        return new Response(JSON.stringify({ error: err.message }), {
          status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' }
        });
      }
    }

    // ── Stripe Quote — create ─────────────────────────────────────────────
    if (path === '/api/quote' && request.method === 'POST') {
      try {
        const body = await request.json();
        // Accept both field-app keys (woId, name, unitAmount[cents], qty)
        // and admin keys (workOrderId, productName, unitPrice[dollars], quantity)
        const workOrderId    = body.workOrderId || body.woId || null;
        const customerId     = body.customerId;
        const notes          = body.notes || '';
        const description    = body.description || '';
        const ccEmails       = (body.ccEmails || []).filter(e => e && typeof e === 'string' && e.includes('@'));
        const lineItems      = body.lineItems || [];
        const discountType   = body.discountType  || '';   // 'pct' | 'fixed'
        const discountValue  = Number(body.discountValue) || 0;
        const finalize     = body.finalize === true;     // finalize + email customer
        const finalizeOnly = body.finalizeOnly === true; // finalize for PDF only — no email, no WO status change
        if (!customerId)        throw new Error('customerId is required');
        if (!lineItems?.length) throw new Error('At least one line item is required');

        const STRIPE_KEY = env.STRIPE_SECRET_KEY;
        if (!STRIPE_KEY) throw new Error('STRIPE_SECRET_KEY not configured');

        // 1. Get customer
        const custRec   = await airtableGetById('Customers', customerId);
        const custEmail = (custRec.fields['Email']         || '').trim();
        const custName  = (custRec.fields['Customer Name'] || '').trim();
        if (!custEmail) throw new Error(`Customer "${custName}" has no email — required for Stripe`);

        // 2. Find or create Stripe customer
        let stripeCustId;
        const srchRes  = await fetch(
          `https://api.stripe.com/v1/customers?email=${encodeURIComponent(custEmail)}&limit=1`,
          { headers: { Authorization: `Bearer ${STRIPE_KEY}` } }
        );
        const srchData = await srchRes.json();
        if (srchData.data?.length > 0) {
          stripeCustId = srchData.data[0].id;
        } else {
          const cc = await stripePost(STRIPE_KEY, '/v1/customers', { email: custEmail, name: custName });
          stripeCustId = cc.id;
        }

        // 3. Build Stripe line items
        // Quotes API requires price_data[product] (an existing Stripe product ID).
        // product_data inline creation is not supported on quotes — create each product first.
        const stripeLineItems = [];
        for (const item of lineItems) {
          // Normalize field names: accept both admin format and field-app format
          const name      = (item.productName || item.name || 'Service').trim();
          const qty       = Number(item.quantity || item.qty) || 1;
          // unitPrice is dollars (admin); unitAmount is cents (field app)
          const unitPrice = item.unitPrice !== undefined
            ? Number(item.unitPrice)
            : (Number(item.unitAmount) || 0) / 100;
          const isWhole   = Number.isInteger(qty);
          const cents     = Math.round(unitPrice * (isWhole ? 1 : qty) * 100);

          // Create a one-off Stripe product for the display name on the quote
          const prod = await stripePost(STRIPE_KEY, '/v1/products', { name, type: 'service' });

          stripeLineItems.push({
            price_data: {
              currency:    'usd',
              product:     prod.id,
              unit_amount: String(cents),
            },
            quantity: String(isWhole ? Math.max(1, qty) : 1),
          });
        }

        // 4. Create the Stripe draft quote
        const expiresAt = Math.floor(Date.now() / 1000) + 30 * 24 * 60 * 60;
        const quoteParamsObj = {
          customer:   stripeCustId,
          expires_at: String(expiresAt),
          line_items: stripeLineItems,
        };
        // description (short WO context blurb, e.g. site notes) and notes (whatever was
        // typed into the customer-visible Notes box - which can run long, e.g. an EA
        // disclosure block) go to two different places on the rendered PDF. Cramming both
        // into description's 500-char header area was truncating long Notes content
        // mid-sentence; footer has real room (5000 chars) and renders at the bottom of the
        // document, where there's actually space.
        if (description) quoteParamsObj.description = description.slice(0, 500);
        if (notes)        quoteParamsObj.footer      = notes.slice(0, 5000);
        if (workOrderId) quoteParamsObj['metadata[work_order_airtable_id]'] = workOrderId;

        // Apply discount via Stripe coupon if provided
        if (discountValue > 0 && (discountType === 'pct' || discountType === 'fixed')) {
          const couponParams = { duration: 'once' };
          if (discountType === 'pct') {
            couponParams.percent_off = String(Math.min(100, Math.max(0, Math.round(discountValue))));
          } else {
            couponParams.amount_off = String(Math.round(discountValue * 100));
            couponParams.currency   = 'usd';
          }
          const coupon = await stripePost(STRIPE_KEY, '/v1/coupons', couponParams);
          quoteParamsObj['discounts[0][coupon]'] = coupon.id;
        }

        const stripeQuote = await stripePostNested(STRIPE_KEY, '/v1/quotes', quoteParamsObj);

        // 5. Airtable Quote record
        const subtotal = lineItems.reduce((s, li) => {
          const p = li.unitPrice !== undefined ? Number(li.unitPrice) : (Number(li.unitAmount) || 0) / 100;
          const q = Number(li.quantity || li.qty) || 1;
          return s + p * q;
        }, 0);
        const discountedTotal = discountValue > 0
          ? (discountType === 'pct'
              ? subtotal * (1 - Math.min(100, discountValue) / 100)
              : Math.max(0, subtotal - discountValue))
          : subtotal;
        const expiresDate = new Date(expiresAt * 1000).toISOString().split('T')[0];
        const today      = new Date().toISOString().split('T')[0];

        let woName = '', woType = '', woCustIds = [], woPropIds = [], woTechIds = [];
        if (workOrderId) {
          try {
            const wo = await airtableGetById('Work Orders', workOrderId);
            woName    = wo.fields?.['Work Order Name'] || '';
            woType    = wo.fields?.['Work Order Type'] || '';
            woCustIds = wo.fields?.['Customer']        || [];
            woPropIds = wo.fields?.['Property']        || [];
            woTechIds = wo.fields?.['Technician']      || [];
          } catch (e) {}
        }
        // Only Install Estimate / Estimate Only WOs track estimate status on the WO itself.
        // Service/repair/maintenance WOs keep their status independent of the estimate.
        const isEstimateTypeWO = ['Install Estimate', 'Estimate Only'].includes(woType) || !woType;

        const photoUrls = Array.isArray(body.photoUrls) ? body.photoUrls : [];

        const atQuoteFields = {
          'Quote Title':     `${custName} — ${woName || 'Estimate'} — ${today}`,
          'Status':          'Draft',
          'Stripe Quote ID': stripeQuote.id,
          'Expiration Date': expiresDate,
          'Total Amount':    discountedTotal,
          'Customer':        [customerId]
        };
        if (workOrderId)        atQuoteFields['Work Order'] = [workOrderId];
        if (notes)              atQuoteFields['Notes']      = notes;
        if (description)        atQuoteFields['Notes']      = description + (notes ? '\n' + notes : '');
        // Append photo URLs (delimited so GET /api/approve can parse them back)
        if (photoUrls.length) {
          const existing = atQuoteFields['Notes'] || '';
          atQuoteFields['Notes'] = (existing ? existing + '\n' : '') + '---PHOTOS---\n' + photoUrls.join('\n');
        }

        const atQuote = await airtablePost('Quotes', atQuoteFields);

        // Our own approval page URL — always available immediately from the WO ID
        const approveUrl = workOrderId ? `${APPROVE_BASE_URL}?wo=${workOrderId}` : null;

        // Write Stripe Quote ID + approve URL back to Work Order
        if (workOrderId) {
          const woUpdate = { 'Stripe Quote ID': stripeQuote.id };
          if (approveUrl) woUpdate['Stripe Quote URL'] = approveUrl;
          await airtablePatch('Work Orders', workOrderId, woUpdate);
        }

        // Send estimate email to customer only when finalizing (not on draft save)
        if (finalize && approveUrl && custEmail && env.RESEND_API_KEY) {
          try {
            const emailTotal = lineItems.reduce((s, li) => {
              const p = li.unitPrice !== undefined ? Number(li.unitPrice) : (Number(li.unitAmount) || 0) / 100;
              const q = Number(li.quantity || li.qty) || 1;
              return s + p * q;
            }, 0);
            const emailLineItems = lineItems.map(li => ({
              name:   (li.productName || li.name || 'Service').trim(),
              amount: li.unitPrice !== undefined
                ? Number(li.unitPrice) * (Number(li.quantity || li.qty) || 1)
                : (Number(li.unitAmount) || 0) / 100 * (Number(li.qty) || 1)
            }));
            const estSubject = 'Your CJB Comfort Estimate is Ready to Review';
            await sendEmail(env.RESEND_API_KEY, {
              to:      custEmail,
              cc:      ccEmails,
              subject: estSubject,
              html:    emailEstimateHtml({
                customerName: custName,
                approveUrl,
                description,
                lineItems:    emailLineItems,
                total:        emailTotal
              })
            });
            logCommunication(env, {
              type:        'Email',
              trigger:     'Estimate Sent',
              sentTo:      custEmail,
              subject:     estSubject,
              customerId,
              workOrderId: workOrderId || null,
            }).catch(() => {});
          } catch (emailErr) {
            console.error('Estimate email failed (non-fatal):', emailErr.message);
          }
        }

        // Finalize the Stripe quote (makes it Open in Stripe, enables PDF generation — non-fatal).
        // finalizeOnly finalizes for PDF purposes without notifying the customer or touching WO status —
        // e.g. attaching a PDF to an EA program SOW submission before the customer has seen the estimate.
        let quoteStatus = 'draft';
        if (finalize || finalizeOnly) {
          try {
            await stripePost(STRIPE_KEY, `/v1/quotes/${stripeQuote.id}/finalize`, {});
            quoteStatus = 'open';
            await airtablePatch('Quotes', atQuote.id, { 'Status': 'Open' });
            if (finalize && workOrderId && isEstimateTypeWO) {
              await airtablePatch('Work Orders', workOrderId, { 'Status': 'Estimate Sent' });
            }
          } catch (finErr) {
            console.error('Quote finalize failed (non-fatal):', finErr.message);
            if (finalize && workOrderId && isEstimateTypeWO) {
              try { await airtablePatch('Work Orders', workOrderId, { 'Status': 'Estimate Sent' }); } catch(e) {}
            }
          }
        }

        return new Response(JSON.stringify({
          ok: true, stripeQuoteId: stripeQuote.id, airtableQuoteId: atQuote.id,
          status: quoteStatus, approveUrl
        }), { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

      } catch (err) {
        return new Response(JSON.stringify({ error: err.message }), {
          status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' }
        });
      }
    }

    // ── Dual estimate: repair + replacement in one email ─────────────────
    if (path === '/api/quote/dual' && request.method === 'POST') {
      try {
        const body = await request.json();
        const workOrderId = body.woId || body.workOrderId || null;
        const customerId  = body.customerId;
        const repair      = body.repair;   // { lineItems, description, notes }
        const replace     = body.replace;  // { lineItems, description }
        if (!customerId)       throw new Error('customerId is required');
        if (!repair?.lineItems?.length)  throw new Error('Repair estimate requires at least one line item');
        if (!replace?.lineItems?.length) throw new Error('Replacement estimate requires at least one line item');

        const STRIPE_KEY = env.STRIPE_SECRET_KEY;
        if (!STRIPE_KEY) throw new Error('STRIPE_SECRET_KEY not configured');

        // Get customer info
        const custRec   = await airtableGetById('Customers', customerId);
        const custEmail = (custRec.fields['Email'] || '').trim();
        const custName  = (custRec.fields['Customer Name'] || '').trim();
        if (!custEmail) throw new Error(`Customer "${custName}" has no email`);

        // Find or create Stripe customer
        let stripeCustId;
        const srch = await fetch(`https://api.stripe.com/v1/customers?email=${encodeURIComponent(custEmail)}&limit=1`,
          { headers: { Authorization: `Bearer ${STRIPE_KEY}` } });
        const srchData = await srch.json();
        if (srchData.data?.length > 0) {
          stripeCustId = srchData.data[0].id;
        } else {
          const cc = await stripePost(STRIPE_KEY, '/v1/customers', { email: custEmail, name: custName });
          stripeCustId = cc.id;
        }

        // Helper: build Stripe line items from raw [{name, unitAmount(cents), qty}] or [{name, unitPrice(dollars), qty}]
        async function buildStripeLineItems(items) {
          const result = [];
          for (const item of items) {
            const name      = (item.productName || item.name || 'Service').trim();
            const qty       = Number(item.quantity || item.qty) || 1;
            const unitPrice = item.unitPrice !== undefined
              ? Number(item.unitPrice)
              : (Number(item.unitAmount) || 0) / 100;
            const isWhole   = Number.isInteger(qty);
            const cents     = Math.round(unitPrice * (isWhole ? 1 : qty) * 100);
            const prod = await stripePost(STRIPE_KEY, '/v1/products', { name, type: 'service' });
            result.push({
              price_data: { currency: 'usd', product: prod.id, unit_amount: String(cents) },
              quantity: String(isWhole ? Math.max(1, qty) : 1),
            });
          }
          return result;
        }

        const expiresAt = Math.floor(Date.now() / 1000) + 30 * 24 * 60 * 60;
        const today     = new Date().toISOString().split('T')[0];

        let woName = '', woCustIds = [], woPropIds = [], woTechIds = [];
        if (workOrderId) {
          try {
            const wo = await airtableGetById('Work Orders', workOrderId);
            woName    = wo.fields?.['Work Order Name'] || '';
            woCustIds = wo.fields?.['Customer']        || [];
            woPropIds = wo.fields?.['Property']        || [];
            woTechIds = wo.fields?.['Technician']      || [];
          } catch(e) {}
        }

        // Create repair quote in Stripe
        const repairLineItems  = await buildStripeLineItems(repair.lineItems);
        const repairQuoteObj   = { customer: stripeCustId, expires_at: String(expiresAt), line_items: repairLineItems };
        if (repair.description) repairQuoteObj.description = repair.description.slice(0, 500);
        if (repair.notes)       repairQuoteObj.footer      = repair.notes.slice(0, 5000);
        if (workOrderId)        repairQuoteObj['metadata[work_order_airtable_id]'] = workOrderId;
        repairQuoteObj['metadata[quote_type]'] = 'repair';
        const repairStripeQ = await stripePostNested(STRIPE_KEY, '/v1/quotes', repairQuoteObj);

        // Create replacement quote in Stripe
        const replaceLineItems = await buildStripeLineItems(replace.lineItems);
        const replaceQuoteObj  = { customer: stripeCustId, expires_at: String(expiresAt), line_items: replaceLineItems };
        if (replace.description) replaceQuoteObj.description = replace.description.slice(0, 500);
        if (workOrderId)         replaceQuoteObj['metadata[work_order_airtable_id]'] = workOrderId;
        replaceQuoteObj['metadata[quote_type]'] = 'replacement';
        const replaceStripeQ = await stripePostNested(STRIPE_KEY, '/v1/quotes', replaceQuoteObj);

        // Finalize both quotes
        await stripePost(STRIPE_KEY, `/v1/quotes/${repairStripeQ.id}/finalize`, {}).catch(e => console.error('Repair quote finalize:', e.message));
        await stripePost(STRIPE_KEY, `/v1/quotes/${replaceStripeQ.id}/finalize`, {}).catch(e => console.error('Replace quote finalize:', e.message));

        // Approve URLs — repair is primary (no qt param); replacement includes qt
        const repairApproveUrl  = workOrderId ? `${APPROVE_BASE_URL}?wo=${workOrderId}` : null;
        const replaceApproveUrl = workOrderId ? `${APPROVE_BASE_URL}?wo=${workOrderId}&qt=${replaceStripeQ.id}` : null;

        // Patch WO: repair quote is the primary Stripe Quote ID
        if (workOrderId) {
          const woUpdate = { 'Stripe Quote ID': repairStripeQ.id };
          if (repairApproveUrl) woUpdate['Stripe Quote URL'] = repairApproveUrl;
          await airtablePatch('Work Orders', workOrderId, woUpdate);
        }

        // Airtable Quote records for both
        const repairTotal = repair.lineItems.reduce((s, li) => {
          const p = li.unitPrice !== undefined ? Number(li.unitPrice) : (Number(li.unitAmount) || 0) / 100;
          return s + p * (Number(li.quantity || li.qty) || 1);
        }, 0);
        const replaceTotal = replace.lineItems.reduce((s, li) => {
          const p = li.unitPrice !== undefined ? Number(li.unitPrice) : (Number(li.unitAmount) || 0) / 100;
          return s + p * (Number(li.quantity || li.qty) || 1);
        }, 0);

        const repairAtFields = {
          'Quote Title':     `${custName} — ${woName || 'Repair Estimate'} — ${today}`,
          'Status':          'Open',
          'Stripe Quote ID': repairStripeQ.id,
          'Expiration Date': new Date(expiresAt * 1000).toISOString().split('T')[0],
          'Total Amount':    repairTotal,
          'Customer':        [customerId],
          'Notes':           (repair.description || '') + (repair.notes ? '\n' + repair.notes : ''),
        };
        if (workOrderId) repairAtFields['Work Order'] = [workOrderId];
        const photoUrls = Array.isArray(body.photoUrls) ? body.photoUrls : [];
        if (photoUrls.length) repairAtFields['Notes'] = (repairAtFields['Notes'] || '') + '\n---PHOTOS---\n' + photoUrls.join('\n');
        await airtablePost('Quotes', repairAtFields);

        const replaceAtFields = {
          'Quote Title':     `${custName} — ${woName || 'Replacement Estimate'} — ${today}`,
          'Status':          'Open',
          'Stripe Quote ID': replaceStripeQ.id,
          'Expiration Date': new Date(expiresAt * 1000).toISOString().split('T')[0],
          'Total Amount':    replaceTotal,
          'Customer':        [customerId],
          'Notes':           replace.description || '',
        };
        if (workOrderId) replaceAtFields['Work Order'] = [workOrderId];
        await airtablePost('Quotes', replaceAtFields);

        // Send dual email
        if (env.RESEND_API_KEY && custEmail && repairApproveUrl && replaceApproveUrl) {
          const repairEmailItems  = repair.lineItems.map(li => ({ name: (li.productName || li.name || 'Service').trim(), amount: (li.unitPrice !== undefined ? Number(li.unitPrice) : (Number(li.unitAmount)||0)/100) * (Number(li.quantity||li.qty)||1) }));
          const replaceEmailItems = replace.lineItems.map(li => ({ name: (li.productName || li.name || 'Service').trim(), amount: (li.unitPrice !== undefined ? Number(li.unitPrice) : (Number(li.unitAmount)||0)/100) * (Number(li.quantity||li.qty)||1) }));
          const estSubject = 'Your CJB Comfort Estimate — Two Options to Consider';
          await sendEmail(env.RESEND_API_KEY, {
            to:      custEmail,
            subject: estSubject,
            html:    emailDualEstimateHtml({
              customerName: custName,
              repair:  { description: repair.description || '', lineItems: repairEmailItems,  total: repairTotal,  approveUrl: repairApproveUrl },
              replace: { description: replace.description || '', lineItems: replaceEmailItems, total: replaceTotal, approveUrl: replaceApproveUrl },
            }),
          }).catch(e => console.error('Dual estimate email error:', e.message));
          logCommunication(env, {
            type: 'Email', trigger: 'Dual Estimate Sent', sentTo: custEmail,
            subject: estSubject, customerId, workOrderId: workOrderId || null,
          }).catch(() => {});
        }

        return new Response(JSON.stringify({
          ok: true,
          repairQuoteId:   repairStripeQ.id,
          replaceQuoteId:  replaceStripeQ.id,
          repairApproveUrl,
          replaceApproveUrl,
        }), { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

      } catch (err) {
        return new Response(JSON.stringify({ error: err.message }), { status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      }
    }

    // ── Stripe Quote — update draft ───────────────────────────────────────
    // Stripe doesn't support editing line items on an existing quote,
    // so we cancel the old draft and create a fresh one with the same Airtable record.
    if (path === '/api/quote' && request.method === 'PATCH') {
      try {
        const body2 = await request.json();
        const { stripeQuoteId, airtableQuoteId, workOrderId, customerId, lineItems, notes, description } = body2;
        const discountTypePatch  = body2.discountType  || '';
        const discountValuePatch = Number(body2.discountValue) || 0;
        const finalizePatch     = body2.finalize === true;
        const finalizeOnlyPatch = body2.finalizeOnly === true; // finalize for PDF only — no email, no WO status change
        const ccEmailsPatch = (body2.ccEmails || []).filter(e => e && typeof e === 'string' && e.includes('@'));
        if (!stripeQuoteId) throw new Error('stripeQuoteId is required');

        const STRIPE_KEY = env.STRIPE_SECRET_KEY;
        if (!STRIPE_KEY) throw new Error('STRIPE_SECRET_KEY not configured');

        // Get Stripe customer ID from Airtable customer
        let stripeCustId;
        if (customerId) {
          const custRec   = await airtableGetById('Customers', customerId);
          const custEmail = (custRec.fields['Email'] || '').trim();
          if (custEmail) {
            const srchRes  = await fetch(
              `https://api.stripe.com/v1/customers?email=${encodeURIComponent(custEmail)}&limit=1`,
              { headers: { Authorization: `Bearer ${STRIPE_KEY}` } }
            );
            const srchData = await srchRes.json();
            stripeCustId   = srchData.data?.[0]?.id;
            if (!stripeCustId) {
              const custRec2 = await airtableGetById('Customers', customerId);
              const cc = await stripePost(STRIPE_KEY, '/v1/customers', {
                email: custEmail, name: custRec2.fields?.['Customer Name'] || ''
              });
              stripeCustId = cc.id;
            }
          }
        }

        // Create replacement draft FIRST — cancel old quote only after new one succeeds.
        // (Old order was cancel-then-create; if create failed the quote was lost permanently.)
        const expiresAt = Math.floor(Date.now() / 1000) + 30 * 24 * 60 * 60;
        const patchLineItems = [];
        for (const item of lineItems) {
          const qty     = Number(item.quantity) || 1;
          const isWhole = Number.isInteger(qty);
          const cents   = Math.round((item.unitPrice || 0) * (isWhole ? 1 : qty) * 100);
          const prod    = await stripePost(STRIPE_KEY, '/v1/products', {
            name: (item.productName || 'Service').trim(), type: 'service'
          });
          patchLineItems.push({
            price_data: { currency: 'usd', product: prod.id, unit_amount: String(cents) },
            quantity:   String(isWhole ? Math.max(1, qty) : 1)
          });
        }
        const quoteParamsObj = {
          customer:   stripeCustId,
          expires_at: String(expiresAt),
          line_items: patchLineItems
        };
        // Same split as the POST handler: description is the short WO context blurb,
        // notes (which can be a long EA disclosure block) goes to footer instead, where
        // there's real room rather than a 500-char header area that truncates mid-sentence.
        if (description)  quoteParamsObj.description                         = description.slice(0, 500);
        if (notes)         quoteParamsObj.footer                              = notes.slice(0, 5000);
        if (workOrderId)  quoteParamsObj['metadata[work_order_airtable_id]'] = workOrderId;

        if (discountValuePatch > 0 && (discountTypePatch === 'pct' || discountTypePatch === 'fixed')) {
          const couponParamsPatch = { duration: 'once' };
          if (discountTypePatch === 'pct') {
            couponParamsPatch.percent_off = String(Math.min(100, Math.max(0, Math.round(discountValuePatch))));
          } else {
            couponParamsPatch.amount_off = String(Math.round(discountValuePatch * 100));
            couponParamsPatch.currency   = 'usd';
          }
          const couponPatch = await stripePost(STRIPE_KEY, '/v1/coupons', couponParamsPatch);
          quoteParamsObj['discounts[0][coupon]'] = couponPatch.id;
        }

        const newQuote = await stripePostNested(STRIPE_KEY, '/v1/quotes', quoteParamsObj);

        // New quote created successfully — now safe to cancel the old one
        try { await stripePost(STRIPE_KEY, `/v1/quotes/${stripeQuoteId}/cancel`, {}); } catch (e) {}

        const subtotal    = lineItems.reduce((s, li) => s + ((li.unitPrice || 0) * (Number(li.quantity) || 1)), 0);
        const discountedTotalPatch = discountValuePatch > 0
          ? (discountTypePatch === 'pct'
              ? subtotal * (1 - Math.min(100, discountValuePatch) / 100)
              : Math.max(0, subtotal - discountValuePatch))
          : subtotal;
        const expiresDate = new Date(expiresAt * 1000).toISOString().split('T')[0];

        const patchApproveUrl = workOrderId ? `${APPROVE_BASE_URL}?wo=${workOrderId}` : null;

        if (airtableQuoteId) {
          const upd = {
            'Status':          'Draft',
            'Stripe Quote ID': newQuote.id,
            'Expiration Date': expiresDate,
            'Total Amount':    discountedTotalPatch,
            'Stripe Quote URL': patchApproveUrl || ''
          };
          if (notes)       upd['Notes'] = notes;
          if (description) upd['Notes'] = description + (notes ? '\n' + notes : '');
          await airtablePatch('Quotes', airtableQuoteId, upd);
        }

        if (workOrderId && patchApproveUrl) {
          await airtablePatch('Work Orders', workOrderId, { 'Stripe Quote ID': newQuote.id, 'Stripe Quote URL': patchApproveUrl });
        }

        // Finalize + email if requested (non-fatal). finalizeOnlyPatch finalizes for PDF
        // purposes only — no email, no WO status change (see POST handler for why).
        let patchStatus = 'draft';
        if (finalizePatch || finalizeOnlyPatch) {
          try {
            await stripePost(STRIPE_KEY, `/v1/quotes/${newQuote.id}/finalize`, {});
            patchStatus = 'open';
            if (airtableQuoteId) await airtablePatch('Quotes', airtableQuoteId, { 'Status': 'Open' });
            if (finalizePatch && workOrderId) await airtablePatch('Work Orders', workOrderId, { 'Status': 'Estimate Sent' });
          } catch (finErr) {
            if (finalizePatch && workOrderId) { try { await airtablePatch('Work Orders', workOrderId, { 'Status': 'Estimate Sent' }); } catch(e) {} }
          }
          // Send estimate email (full finalize only)
          if (finalizePatch && patchApproveUrl && customerId && env.RESEND_API_KEY) {
            try {
              const cRec = await airtableGetById('Customers', customerId);
              const cEmail = (cRec.fields['Email'] || '').trim();
              const cName  = cRec.fields['Customer Name'] || 'Customer';
              if (cEmail) {
                const emailTotal = lineItems.reduce((s, li) => s + ((li.unitPrice||0) * (Number(li.quantity)||1)), 0);
                const emailLineItems = lineItems.map(li => ({ name: li.productName||'Service', amount: (li.unitPrice||0)*(Number(li.quantity)||1) }));
                const patchEstSubject = 'Your CJB Comfort Estimate is Ready to Review';
                await sendEmail(env.RESEND_API_KEY, {
                  to: cEmail, subject: patchEstSubject, cc: ccEmailsPatch,
                  html: emailEstimateHtml({ customerName: cName, approveUrl: patchApproveUrl, description: notes||'', lineItems: emailLineItems, total: emailTotal })
                });
                logCommunication(env, {
                  type:        'Email',
                  trigger:     'Estimate Sent',
                  sentTo:      cEmail,
                  subject:     patchEstSubject,
                  customerId,
                  workOrderId: workOrderId || null,
                }).catch(() => {});
              }
            } catch(e) { /* non-fatal */ }
          }
        }

        return new Response(JSON.stringify({
          ok: true, stripeQuoteId: newQuote.id, airtableQuoteId, status: patchStatus, approveUrl: patchApproveUrl
        }), { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

      } catch (err) {
        return new Response(JSON.stringify({ error: err.message }), {
          status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' }
        });
      }
    }

    // ── Equipment POST — serial number deduplication ─────────────────────
    // Prevents duplicate records when a tech retries a failed save or
    // double-scans the same data tag. If a real serial number is provided,
    // check whether that unit already exists at this property before creating.
    // ── Geocode all properties missing lat/lng ────────────────────────────
    if (path === '/api/geocode-properties' && request.method === 'POST') {
      try {
        const MAPS_KEY = env.GOOGLE_MAPS_KEY;
        if (!MAPS_KEY) throw new Error('GOOGLE_MAPS_KEY not configured in Worker secrets');

        const atHeaders = { Authorization: `Bearer ${AIRTABLE_API_KEY}` };
        const atBase    = `https://api.airtable.com/v0/${AIRTABLE_BASE_ID}`;

        // Fetch one batch of 20 properties missing lat/lng per invocation
        // (Cloudflare subrequest limit: ~50 free / 1000 paid — caller loops until total=0)
        const listUrl = `${atBase}/Properties?filterByFormula=${encodeURIComponent('OR({Latitude}=BLANK(),{Longitude}=BLANK())')}` +
          `&fields[]=Service Address&fields[]=City&fields[]=State&fields[]=Zip&pageSize=20`;
        const listRes  = await fetch(listUrl, { headers: atHeaders });
        const listData = await listRes.json();
        const props    = listData.records || [];

        let geocoded = 0, failed = 0, firstError = '';
        const updates = []; // collect successful geocodes for bulk Airtable PATCH

        for (const prop of props) {
          const f    = prop.fields;
          const addr = [f['Service Address'], f['City'], f['State'], f['Zip']].filter(Boolean).join(', ');
          if (!addr) { failed++; continue; }
          try {
            const gRes  = await fetch(`https://maps.googleapis.com/maps/api/geocode/json?address=${encodeURIComponent(addr)}&key=${MAPS_KEY}`);
            const gData = await gRes.json();
            if (gData.status !== 'OK' || !gData.results?.[0]) {
              if (!firstError) firstError = `Google status: ${gData.status} — ${gData.error_message || 'no results'}`;
              failed++; continue;
            }
            const loc = gData.results[0].geometry.location;
            updates.push({ id: prop.id, fields: { Latitude: loc.lat, Longitude: loc.lng } });
            geocoded++;
          } catch(e) {
            if (!firstError) firstError = e.message;
            failed++;
          }
        }

        // Bulk PATCH to Airtable in groups of 10 (API max per request)
        for (let i = 0; i < updates.length; i += 10) {
          const batch = updates.slice(i, i + 10);
          await fetch(`${atBase}/Properties`, {
            method: 'PATCH',
            headers: { ...atHeaders, 'Content-Type': 'application/json' },
            body: JSON.stringify({ records: batch })
          });
        }

        return new Response(JSON.stringify({ ok: true, geocoded, failed, total: props.length, firstError }),
          { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      } catch(err) {
        return new Response(JSON.stringify({ error: err.message }),
          { status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      }
    }

    // ── Dispatch — send booking confirmation from WO ID ───────────────────
    if (path === '/api/dispatch/confirm' && request.method === 'POST') {
      try {
        const { workOrderId, techId } = await request.json();
        if (!workOrderId) throw new Error('workOrderId required');

        const atH    = { Authorization: `Bearer ${AIRTABLE_API_KEY}` };
        const atBase = `https://api.airtable.com/v0/${AIRTABLE_BASE_ID}`;

        const woRes = await fetch(
          `${atBase}/Work%20Orders/${workOrderId}?fields[]=Customer&fields[]=Customer Name&fields[]=Service Address&fields[]=Work Order Type&fields[]=Scheduled Date&fields[]=Problem Description`,
          { headers: atH }
        );
        const wo = await woRes.json();
        const wf = wo.fields || {};

        const custId = (wf['Customer'] || [])[0];
        if (!custId || !wf['Scheduled Date']) {
          return new Response(JSON.stringify({ ok: true, skipped: 'no customer or no date' }),
            { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
        }

        const custRes = await fetch(`${atBase}/Customers/${custId}?fields[]=Email&fields[]=Phone&fields[]=First Name`, { headers: atH });
        const cf      = (await custRes.json()).fields || {};
        const email   = (cf['Email'] || '').trim();
        if (!email) {
          return new Response(JSON.stringify({ ok: true, skipped: 'no email on customer' }),
            { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
        }

        let techName = '';
        if (techId) {
          try {
            const tRes = await fetch(`${atBase}/Technicians/${techId}?fields[]=Technician Name`, { headers: atH });
            techName = (await tRes.json()).fields?.['Technician Name'] || '';
          } catch(e) {}
        }

        const firstName  = (cf['First Name'] || '').trim()
          || (Array.isArray(wf['Customer Name']) ? wf['Customer Name'][0] : wf['Customer Name'] || '').split(' ')[0]
          || 'there';
        const phone      = (cf['Phone'] || '').trim();
        const addr       = Array.isArray(wf['Service Address']) ? wf['Service Address'][0] : (wf['Service Address'] || '');
        const woType     = wf['Work Order Type'] || 'Service Visit';
        const cancelUrl  = `https://app.cjbcomfort.com/manage.html?wo=${workOrderId}&action=cancel`;
        const reschedUrl = `https://app.cjbcomfort.com/manage.html?wo=${workOrderId}&action=reschedule`;
        const { dateStr, timeStr, endTimeStr } = formatAZDateTime(wf['Scheduled Date']);

        const html    = emailBookingConfirmedHtml({ firstName, dateStr, timeStr, endTimeStr, address: addr, woType, problemDescription: wf['Problem Description'] || '', cancelUrl, rescheduleUrl: reschedUrl, techName });
        const subject = `Your CJB Comfort appointment is confirmed — ${dateStr}`;

        await sendEmail(env.RESEND_API_KEY, { to: email, subject, html });
        logCommunication(env, { type: 'Email', trigger: 'Booking Confirm (Dispatch)', sentTo: email, subject }).catch(() => {});

        if (phone && env.QUO_API_KEY) {
          const sms = `Hi ${firstName} — your CJB Comfort ${woType} is confirmed for ${dateStr}, ${timeStr}–${endTimeStr}. Questions? Call or text us at ${OFFICE_PHONE}. – CJB Comfort`;
          sendSms(env.QUO_API_KEY, phone, sms)
            .then(() => logCommunication(env, { type: 'SMS', trigger: 'Booking Confirm (Dispatch)', sentTo: phone, subject: 'Booking confirmation SMS' }))
            .catch(e => console.error('Dispatch SMS error:', e));
        }

        return new Response(JSON.stringify({ ok: true }),
          { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      } catch(err) {
        return new Response(JSON.stringify({ error: err.message }),
          { status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      }
    }

    // ── Dispatch — send reschedule notification from admin drag ─────────
    if (path === '/api/dispatch/reschedule-notify' && request.method === 'POST') {
      try {
        const { workOrderId } = await request.json();
        if (!workOrderId) throw new Error('workOrderId required');

        const atH    = { Authorization: `Bearer ${AIRTABLE_API_KEY}` };
        const atBase = `https://api.airtable.com/v0/${AIRTABLE_BASE_ID}`;

        const woRes = await fetch(
          `${atBase}/Work%20Orders/${workOrderId}?fields[]=Customer&fields[]=Customer%20Name&fields[]=Service%20Address&fields[]=Work%20Order%20Type&fields[]=Scheduled%20Date&fields[]=Scheduled%20End&fields[]=Problem%20Description&fields[]=Calendly%20Cancel%20URL&fields[]=Calendly%20Reschedule%20URL`,
          { headers: atH }
        );
        const wo = await woRes.json();
        const wf = wo.fields || {};

        const custId = (wf['Customer'] || [])[0];
        if (!custId || !wf['Scheduled Date']) {
          return new Response(JSON.stringify({ ok: true, skipped: 'no customer or no date' }),
            { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
        }

        const custRes = await fetch(`${atBase}/Customers/${custId}?fields[]=Email&fields[]=Phone&fields[]=First%20Name`, { headers: atH });
        const cf      = (await custRes.json()).fields || {};
        const email   = (cf['Email'] || '').trim();
        if (!email) {
          return new Response(JSON.stringify({ ok: true, skipped: 'no email on customer' }),
            { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
        }

        const firstName = (cf['First Name'] || '').trim()
          || (Array.isArray(wf['Customer Name']) ? wf['Customer Name'][0] : wf['Customer Name'] || '').split(' ')[0]
          || 'there';
        const phone   = (cf['Phone'] || '').trim();
        const addr    = Array.isArray(wf['Service Address']) ? wf['Service Address'][0] : (wf['Service Address'] || '');
        const woType  = wf['Work Order Type'] || 'Service Visit';
        const cancelUrl  = wf['Calendly Cancel URL']     || `https://app.cjbcomfort.com/manage.html?wo=${workOrderId}&action=cancel`;
        const reschedUrl = wf['Calendly Reschedule URL'] || `https://app.cjbcomfort.com/manage.html?wo=${workOrderId}&action=reschedule`;
        const { dateStr, timeStr, endTimeStr } = formatAZDateTime(wf['Scheduled Date']);

        const html    = emailBookingConfirmedHtml({ firstName, dateStr, timeStr, endTimeStr, address: addr, woType, problemDescription: wf['Problem Description'] || '', cancelUrl, rescheduleUrl: reschedUrl, isReschedule: true });
        const subject = `Your CJB Comfort appointment has been rescheduled — ${dateStr}`;

        await sendEmail(env.RESEND_API_KEY, { to: email, subject, html });
        logCommunication(env, { type: 'Email', trigger: 'Reschedule (Dispatch)', sentTo: email, subject }).catch(() => {});

        if (phone && env.QUO_API_KEY) {
          const sms = `Hi ${firstName} — your CJB Comfort ${woType} has been rescheduled to ${dateStr}, ${timeStr}–${endTimeStr}. Questions? Call or text us at ${OFFICE_PHONE}. – CJB Comfort`;
          sendSms(env.QUO_API_KEY, phone, sms)
            .then(() => logCommunication(env, { type: 'SMS', trigger: 'Reschedule (Dispatch)', sentTo: phone, subject: 'Reschedule notification SMS' }))
            .catch(e => console.error('Reschedule SMS error:', e));
        }

        return new Response(JSON.stringify({ ok: true }),
          { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      } catch(err) {
        return new Response(JSON.stringify({ error: err.message }),
          { status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      }
    }

    // ── Properties POST — intercept to auto-geocode new address ──────────
    if (path === '/api/Properties' && request.method === 'POST') {
      const bodyText = await request.text();
      const atBase   = `https://api.airtable.com/v0/${AIRTABLE_BASE_ID}/Properties`;
      const atH      = { Authorization: `Bearer ${AIRTABLE_API_KEY}`, 'Content-Type': 'application/json' };
      const createRes = await fetch(atBase, { method: 'POST', headers: atH, body: bodyText });
      const created   = await createRes.json();

      if (createRes.ok && env.GOOGLE_MAPS_KEY) {
        const f    = (JSON.parse(bodyText).fields || {});
        const addr = [f['Service Address'], f['City'], f['State'], f['Zip']].filter(Boolean).join(', ');
        if (addr && created.id) {
          _ctx?.waitUntil((async () => {
            try {
              const gRes  = await fetch(`https://maps.googleapis.com/maps/api/geocode/json?address=${encodeURIComponent(addr)}&key=${env.GOOGLE_MAPS_KEY}`);
              const gData = await gRes.json();
              if (gData.status === 'OK' && gData.results?.[0]) {
                const loc = gData.results[0].geometry.location;
                await fetch(`${atBase}/${created.id}`, {
                  method: 'PATCH', headers: atH,
                  body: JSON.stringify({ fields: { Latitude: loc.lat, Longitude: loc.lng } })
                });
              }
            } catch(e) { console.error('Auto-geocode error:', e); }
          })());
        }
      }

      return new Response(JSON.stringify(created), {
        status: createRes.status,
        headers: { ...corsHeaders, 'Content-Type': 'application/json' }
      });
    }

    if (path === '/api/Equipment' && request.method === 'POST') {
      const body = await request.json();
      const fields = body.fields || {};
      const serial  = (fields['Serial Number'] || '').trim();
      const propId  = (fields['Property'] || [])[0] || '';

      if (serial && serial !== 'SN-PENDING' && propId) {
        try {
          const formula = `AND({Serial Number}="${serial.replace(/"/g, '\\"')}",SEARCH("${propId}",ARRAYJOIN({Property},";")))`;
          const dupRes  = await airtableGet('Equipment', formula);
          if (dupRes.records && dupRes.records.length > 0) {
            // Already exists — return it as if we just created it (idempotent)
            return new Response(JSON.stringify(dupRes.records[0]), {
              status: 200,
              headers: { ...corsHeaders, 'Content-Type': 'application/json' }
            });
          }
        } catch(e) { /* dedup check failed — fall through and create normally */ }
      }

      // No duplicate found — create via normal Airtable proxy
      const atBase = `https://api.airtable.com/v0/${AIRTABLE_BASE_ID}/Equipment`;
      const atRes  = await fetch(atBase, {
        method: 'POST',
        headers: { Authorization: `Bearer ${AIRTABLE_API_KEY}`, 'Content-Type': 'application/json' },
        body: JSON.stringify(body),
      });
      const atBody = await atRes.text();
      return new Response(atBody, {
        status: atRes.status,
        headers: { ...corsHeaders, 'Content-Type': 'application/json' }
      });
    }

    // ── Contract renewal acceptance page ─────────────────────────────────
    if (path === '/accept-renewal' && request.method === 'GET') {
      const STRIPE_KEY = env.STRIPE_SECRET_KEY;
      const reqUrl  = new URL(request.url);
      const quoteId = reqUrl.searchParams.get('id') || '';
      if (!quoteId) return new Response('<p>Invalid renewal link.</p>', { status: 400, headers: { 'Content-Type': 'text/html' } });
      try {
        const quote = await stripeGet(STRIPE_KEY, `/v1/quotes/${quoteId}`);
        const option     = quote.metadata?.option || 'A';
        const contractId = quote.metadata?.contract_id || '';
        const priceDollars = ((quote.amount_total || 0) / 100).toLocaleString('en-US', { minimumFractionDigits: 2 });
        const alreadyAccepted = quote.status === 'accepted';
        const expired = quote.status === 'canceled' || (quote.expires_at && Date.now() / 1000 > quote.expires_at);

        let planName = '', propertyName = '', serviceDesc = '';
        if (contractId) {
          try {
            const contract = await airtableGetById('Maintenance Contracts', contractId);
            const cf = contract.fields;
            planName = cf['Plan Name'] || '';
            const propId = (cf['Property'] || [])[0] || null;
            if (propId) {
              const propRec = await airtableGetById('Properties', propId).catch(() => null);
              propertyName = propRec?.fields?.['Property Name'] || propRec?.fields?.['Service Address'] || '';
            }
            serviceDesc = option === 'B' ? (cf['Option B Details'] || '') : (cf['Included Services'] || '');
          } catch(e) {}
        }

        const titleLine = [planName, propertyName].filter(Boolean).join(' — ');
        const descHtml  = serviceDesc
          ? `<div style="background:#f9fafb;border-radius:8px;padding:14px 16px;margin:16px 0;font-size:14px;color:#374151;line-height:1.6;white-space:pre-line;">${serviceDesc}</div>`
          : '';

        let bodyHtml;
        if (alreadyAccepted) {
          bodyHtml = `<div style="text-align:center;padding:24px 0;">
            <div style="font-size:40px;margin-bottom:12px;">✅</div>
            <div style="font-size:20px;font-weight:700;color:#111;margin-bottom:8px;">Option ${option} Accepted</div>
            <p style="color:#6b7280;">Your maintenance agreement has been renewed. You'll receive a confirmation email with your new coverage dates and invoice shortly.</p>
          </div>`;
        } else if (expired) {
          bodyHtml = `<div style="text-align:center;padding:24px 0;">
            <div style="font-size:40px;margin-bottom:12px;">⏰</div>
            <div style="font-size:20px;font-weight:700;color:#111;margin-bottom:8px;">This proposal has expired</div>
            <p style="color:#6b7280;">Please contact CJB Comfort at (480) 604-8622 to get a fresh renewal proposal.</p>
          </div>`;
        } else {
          bodyHtml = `
            <div style="font-size:12px;font-weight:700;text-transform:uppercase;letter-spacing:0.8px;color:${option==='B'?'#0369a1':'#1a6b35'};margin-bottom:6px;">Option ${option}</div>
            <div style="font-size:32px;font-weight:800;color:#111;line-height:1;margin-bottom:4px;">$${priceDollars}<span style="font-size:15px;font-weight:400;color:#6b7280;"> / year</span></div>
            ${titleLine ? `<div style="font-size:15px;color:#6b7280;margin-bottom:4px;">${titleLine}</div>` : ''}
            ${descHtml}
            <p style="font-size:14px;color:#374151;margin:0 0 20px;">By clicking below you are accepting this renewal option. A renewal invoice will be sent to you automatically.</p>
            <form method="POST" action="/accept-renewal">
              <input type="hidden" name="quoteId" value="${quoteId}">
              <button type="submit" style="width:100%;background:${option==='B'?'#0369a1':'#1a6b35'};color:#fff;font-size:17px;font-weight:700;padding:16px;border:none;border-radius:10px;cursor:pointer;">Accept Option ${option} →</button>
            </form>`;
        }

        const html = `<!DOCTYPE html><html><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>CJB Comfort — Renewal Proposal</title></head>
<body style="margin:0;padding:0;background:#f3f4f6;font-family:Arial,sans-serif;">
  <div style="max-width:480px;margin:0 auto;padding:24px 16px;">
    <div style="background:#0f1729;padding:16px 20px;border-radius:10px 10px 0 0;text-align:center;">
      <img src="${BRAND_LOGO_URL}" alt="CJB Comfort" style="height:36px;width:auto;display:block;margin:0 auto;">
    </div>
    <div style="background:white;padding:28px 24px;border-radius:0 0 10px 10px;box-shadow:0 1px 3px rgba(0,0,0,0.08);">
      <h2 style="font-size:18px;font-weight:700;margin:0 0 16px;">Maintenance Agreement Renewal</h2>
      ${bodyHtml}
    </div>
    <p style="text-align:center;font-size:12px;color:#9ca3af;margin-top:16px;">CJB Comfort · Arizona HVAC Services · (480) 604-8622</p>
  </div>
</body></html>`;
        return new Response(html, { headers: { 'Content-Type': 'text/html;charset=UTF-8' } });
      } catch(e) {
        return new Response('<p>Could not load renewal details. Please contact CJB Comfort at (480) 604-8622.</p>', { status: 500, headers: { 'Content-Type': 'text/html' } });
      }
    }

    if (path === '/accept-renewal' && request.method === 'POST') {
      const STRIPE_KEY = env.STRIPE_SECRET_KEY;
      try {
        const body    = await request.formData();
        const quoteId = body.get('quoteId') || '';
        if (!quoteId) return new Response('<p>Missing quote ID.</p>', { status: 400, headers: { 'Content-Type': 'text/html' } });
        await stripePost(STRIPE_KEY, `/v1/quotes/${quoteId}/accept`, {});
        const html = `<!DOCTYPE html><html><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>CJB Comfort — Accepted</title></head>
<body style="margin:0;padding:0;background:#f3f4f6;font-family:Arial,sans-serif;">
  <div style="max-width:480px;margin:0 auto;padding:24px 16px;">
    <div style="background:#0f1729;padding:16px 20px;border-radius:10px 10px 0 0;text-align:center;">
      <span style="color:white;font-size:20px;font-weight:800;letter-spacing:1px;">CJB COMFORT</span>
    </div>
    <div style="background:white;padding:28px 24px;border-radius:0 0 10px 10px;box-shadow:0 1px 3px rgba(0,0,0,0.08);text-align:center;">
      <div style="font-size:48px;margin-bottom:16px;">✅</div>
      <h2 style="font-size:20px;font-weight:700;margin:0 0 12px;">You're all set!</h2>
      <p style="font-size:15px;color:#374151;line-height:1.6;margin:0 0 20px;">Your maintenance agreement has been renewed. We'll send a confirmation email with your new coverage dates and invoice shortly.</p>
      <p style="font-size:14px;color:#6b7280;">Questions? Call or text us at (480) 604-8622.</p>
    </div>
    <p style="text-align:center;font-size:12px;color:#9ca3af;margin-top:16px;">CJB Comfort · Arizona HVAC Services · (480) 604-8622</p>
  </div>
</body></html>`;
        return new Response(html, { headers: { 'Content-Type': 'text/html;charset=UTF-8' } });
      } catch(e) {
        return new Response(`<p>Error accepting proposal: ${e.message}. Please contact CJB Comfort at (480) 604-8622.</p>`, { status: 500, headers: { 'Content-Type': 'text/html' } });
      }
    }

    // ── Customer portal — serve HTML page ────────────────────────────────
    if (path.startsWith('/p/') && request.method === 'GET') {
      const token = path.slice(3).replace(/\/$/, '');
      if (!token || token.length < 16) {
        return new Response('Invalid portal link.', { status: 400 });
      }
      return new Response(buildPortalHtml(token), {
        headers: { 'Content-Type': 'text/html;charset=UTF-8' }
      });
    }

    // ── Customer portal — fetch data ──────────────────────────────────────
    if (path === '/api/portal/data' && request.method === 'GET') {
      try {
        const token = url.searchParams.get('token') || '';
        if (!token) return new Response(JSON.stringify({ error: 'missing_token' }), { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

        const stored = await env.PORTAL_KV.get(token, { type: 'json' });
        if (!stored || (stored.expiresAt && stored.expiresAt < Date.now())) {
          return new Response(JSON.stringify({ error: 'expired' }), { status: 401, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
        }

        const cId      = stored.customerId;
        const customer = await airtableGetById('Customers', cId);
        const cf       = customer.fields;
        const custName = cf['Customer Name'] || '';
        const nameEsc  = custName.replace(/\\/g, '\\\\').replace(/"/g, '\\"');

        // Fetch WOs, invoices, contracts, and open quotes in parallel
        const [wosData, invoicesData, contractsData, quotesData] = await Promise.all([
          airtableFetchAll('Work Orders',         `{Customer Name}="${nameEsc}"`, 60, [{ field: 'Scheduled Date', direction: 'desc' }]),
          airtableFetchAll('Invoices',             `{Customers}="${nameEsc}"`,   50, [{ field: 'Invoice Date',   direction: 'desc' }]),
          airtableFetchAll('Maintenance Contracts', `{Customer}="${nameEsc}"`,   10),
          airtableFetchAll('Quotes', `AND({Customer}="${nameEsc}",OR({Status}="Open",{Status}="Accepted"))`, 30),
        ]);

        const isProtectionPlus = contractsData.some(c => c.fields['Plan Type'] === 'Protection Plus');

        const ACTIVE    = new Set(['Scheduled', 'In Progress']);
        const TERMINAL  = new Set(['Complete', 'Invoiced', 'Paid', 'Paid in Full', 'Cancelled']);
        const UNPAID_ST = new Set(['Invoiced', 'Sent', 'Overdue', 'Deposit', 'Balance Due', 'Deposit Paid']);

        const activeWOs = wosData.filter(w => ACTIVE.has(w.fields['Status']) && w.fields['Work Order Type'] !== 'Estimate Only');
        const history   = wosData.filter(w => TERMINAL.has(w.fields['Status']) && w.fields['Work Order Type'] !== 'Estimate Only').slice(0, 24);
        const PAID_ST = new Set(['Paid in Full', 'Void']);
        const unpaidInvoices = invoicesData.filter(i =>
          UNPAID_ST.has(i.fields['Status']) && Number(i.fields['Balance Due'] || 0) > 0
        );
        const invoiceHistory = invoicesData.filter(i =>
          PAID_ST.has(i.fields['Status']) || (!UNPAID_ST.has(i.fields['Status']) && i.fields['Status'] !== 'Draft' && Number(i.fields['Amount Paid'] || 0) > 0)
        ).slice(0, 30);

        const addrStr = v => (Array.isArray(v) ? v[0] : v) || '';

        // Build WO lookup for quote joins
        const woById = {};
        wosData.forEach(w => { woById[w.id] = w; });

        const mapWO = w => ({
          id:          w.id,
          status:      w.fields['Status']              || '',
          type:        w.fields['Work Order Type']     || '',
          date:        w.fields['Scheduled Date']      || '',
          address:     addrStr(w.fields['Service Address']),
          problem:     w.fields['Problem Description'] || '',
          priority:    w.fields['Priority']            || '',
          totalAmount: Number(w.fields['Total Amount'] || 0),
          invoiceIds:  w.fields['Invoices']            || [],
        });

        const mapInv = i => ({
          id:          i.id,
          status:      i.fields['Status']             || '',
          date:        i.fields['Invoice Date']       || '',
          paidDate:    i.fields['Paid Date']          || '',
          total:       Number(i.fields['Total']       || 0),
          balanceDue:  Number(i.fields['Balance Due'] || 0),
          amountPaid:  Number(i.fields['Amount Paid'] || 0),
          payMethod:   i.fields['Payment Method']     || '',
          invoiceType: i.fields['Invoice Type']       || '',
          woIds:       i.fields['Work Orders']        || [],
        });

        // Estimates: Quotes table (Open/sent) is source of truth; fall back to Estimate Only WOs with no linked Quote
        const APPROVED_WO_ST = new Set(['Estimate Approved', 'Estimate Declined', 'Invoiced', 'Complete', 'Paid', 'Paid in Full', 'Cancelled']);
        const quoteWoIds = new Set(quotesData.map(q => (q.fields['Work Order'] || [])[0]).filter(Boolean));
        const mapQuote = q => {
          const woId = (q.fields['Work Order'] || [])[0] || null;
          const wo   = woId ? woById[woId] : null;
          const rawNotes = q.fields['Notes'] || '';
          return {
            id:          woId || q.id,
            quoteStatus: q.fields['Status'] || '',
            type:        'Estimate',
            date:        q.fields['Expiration Date'] || '',
            address:     wo ? addrStr(wo.fields['Service Address']) : '',
            problem:     wo?.fields['Problem Description'] || rawNotes.split('---PHOTOS---')[0].trim(),
            priority:    wo?.fields['Priority'] || '',
            totalAmount: Number(q.fields['Total Amount'] || 0),
            invoiceIds:  [],
            expiresDate: q.fields['Expiration Date'] || '',
            stripeUrl:   q.fields['Stripe Quote URL'] || wo?.fields['Stripe Quote URL'] || '',
          };
        };
        const woEstimates = wosData.filter(w =>
          w.fields['Work Order Type'] === 'Estimate Only' &&
          !APPROVED_WO_ST.has(w.fields['Status'] || '') &&
          !quoteWoIds.has(w.id)
        );
        // Pending: open quotes whose WO hasn't moved past estimate stage + Estimate Only WOs with no quote
        const estimates = [
          ...quotesData
            .filter(q => {
              if (q.fields['Status'] !== 'Open') return false;
              const woId = (q.fields['Work Order'] || [])[0] || null;
              const wo   = woId ? woById[woId] : null;
              return !wo || !APPROVED_WO_ST.has(wo.fields['Status'] || '');
            })
            .map(mapQuote),
          ...woEstimates.map(mapWO),
        ];
        // Approved: accepted quotes shown read-only (no action buttons)
        const approvedEstimates = quotesData
          .filter(q => q.fields['Status'] === 'Accepted')
          .map(mapQuote);

        // Batch-fetch property names for all contracts (linked field returns IDs only)
        const propIds = [...new Set(contractsData.flatMap(c => c.fields['Property'] || []).filter(Boolean))];
        const propMap = {};
        await Promise.all(propIds.map(async id => {
          try {
            const p = await airtableGetById('Properties', id);
            propMap[id] = p.fields['Property Name'] || p.fields['Service Address'] || '';
          } catch(e) {}
        }));

        const mapContract = c => ({
          id:              c.id,
          planName:        c.fields['Plan Name']              || '',
          propertyName:    propMap[(c.fields['Property'] || [])[0]] || '',
          status:          c.fields['Status']                 || '',
          startDate:       c.fields['Start Date']             || '',
          endDate:         c.fields['End Date']               || '',
          services:        c.fields['Included Services']      || '',
          visitsPerYear:   Number(c.fields['Visits Per Year']       || 0),
          visitsUsed:      Number(c.fields['Visits Used This Year'] || 0),
          annualValue:     Number(c.fields['Annual Value']    || 0),
          renewalQuoteAUrl: c.fields['Renewal Quote A URL']  || '',
          renewalQuoteBUrl: c.fields['Renewal Quote B URL']  || '',
          renewalSent:     c.fields['Renewal Invoice Sent']  || '',
          optionAPrice:    Number(c.fields['Option A Price'] || c.fields['Annual Value'] || 0),
          optionBPrice:    Number(c.fields['Renewal Upgrade Price'] || 0),
        });

        return new Response(JSON.stringify({
          customer: { id: cId, name: custName, firstName: cf['First Name'] || '', email: cf['Email'] || '' },
          isProtectionPlus,
          activeWOs:        activeWOs.map(mapWO),
          estimates,
          approvedEstimates,
          unpaidInvoices:   unpaidInvoices.map(mapInv),
          invoiceHistory:   invoiceHistory.map(mapInv),
          history:          history.map(mapWO),
          contracts:        contractsData.filter(c => c.fields['Status'] !== 'Cancelled').map(mapContract),
        }), { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

      } catch(e) {
        console.error('portal/data error:', e.message);
        return new Response(JSON.stringify({ error: e.message }), { status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      }
    }

    // ── Customer portal — work order detail (jobs) ───────────────────────
    if (path === '/api/portal/wo-detail' && request.method === 'GET') {
      try {
        const token = url.searchParams.get('token') || '';
        const woId  = url.searchParams.get('id')    || '';
        const stored = token ? await env.PORTAL_KV.get(token, { type: 'json' }) : null;
        if (!stored || stored.expiresAt < Date.now()) {
          return new Response(JSON.stringify({ error: 'expired' }), { status: 401, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
        }
        if (!woId) return new Response(JSON.stringify({ error: 'missing id' }), { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

        const wo = await airtableGetById('Work Orders', woId);
        const woCustIds = wo.fields['Customer'] || [];
        if (!woCustIds.includes(stored.customerId)) {
          return new Response(JSON.stringify({ error: 'access denied' }), { status: 403, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
        }

        const jobIds = wo.fields['Jobs'] || [];
        const jobs = jobIds.length
          ? await Promise.all(jobIds.map(id => airtableGetById('Jobs', id).catch(() => null)))
          : [];
        const validJobs = jobs.filter(Boolean);

        // Fetch equipment names for jobs that have them
        const eqFetches = {};
        for (const j of validJobs) {
          const eqId = (j.fields['Equipment'] || [])[0];
          if (eqId && !eqFetches[eqId]) eqFetches[eqId] = airtableGetById('Equipment', eqId).catch(() => null);
        }
        const eqMap = {};
        for (const [id, p] of Object.entries(eqFetches)) {
          const rec = await p;
          if (rec) eqMap[id] = rec.fields['Equipment Name'] || '';
        }

        const parsePhotos = raw => (raw || '').split(/[\n,]+/).map(s => s.trim()).filter(s => s.startsWith('http'));

        return new Response(JSON.stringify({
          id:         wo.id,
          type:       wo.fields['Work Order Type']     || '',
          status:     wo.fields['Status']              || '',
          date:       wo.fields['Scheduled Date']      || '',
          address:    wo.fields['Service Address']     || '',
          problem:    wo.fields['Problem Description'] || '',
          invoiceIds: wo.fields['Invoices']            || [],
          jobs: validJobs.map(j => {
            const eqId = (j.fields['Equipment'] || [])[0];
            return {
              type:            j.fields['Job Type']         || '',
              equipment:       eqId ? (eqMap[eqId] || '') : '',
              workPerformed:   j.fields['Work Performed']   || '',
              diagnosis:       j.fields['Diagnosis']        || '',
              recommendations: j.fields['Recommendations']  || '',
              photos:          parsePhotos(j.fields['Photo URLs']),
            };
          }).filter(j => j.workPerformed || j.diagnosis || j.recommendations || j.photos.length),
        }), { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      } catch(e) {
        return new Response(JSON.stringify({ error: e.message }), { status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      }
    }

    // ── Customer portal — printable service report ───────────────────────
    if (path === '/api/portal/service-report' && request.method === 'GET') {
      try {
        const token = url.searchParams.get('token') || '';
        const woId  = url.searchParams.get('id')    || '';
        const stored = token ? await env.PORTAL_KV.get(token, { type: 'json' }) : null;
        if (!stored || stored.expiresAt < Date.now()) {
          return new Response('Link expired. Please contact CJB Comfort for a new portal link.', { status: 401, headers: { 'Content-Type': 'text/plain' } });
        }
        if (!woId) return new Response('Missing work order id', { status: 400 });

        const wo = await airtableGetById('Work Orders', woId);
        const woCustIds = wo.fields['Customer'] || [];
        if (!woCustIds.includes(stored.customerId)) return new Response('Access denied', { status: 403 });

        // Fetch customer name for the report header
        const custRec  = await airtableGetById('Customers', stored.customerId).catch(() => null);
        const custName = custRec?.fields['Customer Name'] || '';

        const jobIds   = wo.fields['Jobs'] || [];
        const jobs     = jobIds.length ? await Promise.all(jobIds.map(id => airtableGetById('Jobs', id).catch(() => null))) : [];
        const validJobs = jobs.filter(Boolean);

        const eqFetches = {};
        for (const j of validJobs) {
          const eqId = (j.fields['Equipment'] || [])[0];
          if (eqId && !eqFetches[eqId]) eqFetches[eqId] = airtableGetById('Equipment', eqId).catch(() => null);
        }
        const eqMap = {};
        for (const [id, p] of Object.entries(eqFetches)) { const r = await p; if (r) eqMap[id] = r.fields['Equipment Name'] || ''; }

        const parsePhotos = raw => (raw || '').split(/[\n,]+/).map(s => s.trim()).filter(s => s.startsWith('http'));
        const fmtDateStr  = d => { try { return new Date(d).toLocaleDateString('en-US', { month: 'long', day: 'numeric', year: 'numeric', timeZone: 'America/Phoenix' }); } catch { return d || ''; } };

        const date    = fmtDateStr(wo.fields['Scheduled Date']);
        const addr    = wo.fields['Service Address'] || '';
        const woType  = wo.fields['Work Order Type'] || 'Service Call';
        const problem = wo.fields['Problem Description'] || '';

        function esc(s) { return String(s||'').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;'); }

        const jobRows = validJobs.map(j => {
          const eqId   = (j.fields['Equipment'] || [])[0];
          const eqName = eqId ? (eqMap[eqId] || '') : '';
          const photos = parsePhotos(j.fields['Photo URLs']);
          let h = '';
          if (eqName) h += `<p class="eq-label">🔧 ${esc(eqName)}</p>`;
          if (j.fields['Diagnosis'])       h += `<h3>What We Found</h3><p>${esc(j.fields['Diagnosis'])}</p>`;
          if (j.fields['Work Performed'])  h += `<h3>Work Performed</h3><p>${esc(j.fields['Work Performed'])}</p>`;
          if (j.fields['Recommendations']) h += `<h3>Recommendations</h3><p>${esc(j.fields['Recommendations'])}</p>`;
          if (photos.length) h += `<h3>Photos</h3><div class="photo-grid">${photos.map(u=>`<a href="${esc(u)}" target="_blank" rel="noopener"><img src="${esc(u)}" alt="Job photo" onerror="this.parentNode.style.display='none'"></a>`).join('')}</div>`;
          return h ? `<div class="job-block">${h}</div>` : '';
        }).filter(Boolean).join('<hr class="job-sep">');

        const html = `<!doctype html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Service Report — CJB Comfort</title>
<style>
*{box-sizing:border-box;margin:0;padding:0}
body{font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif;color:#2e2e2e;max-width:760px;margin:0 auto;padding:24px 20px 48px}
.report-header{display:flex;justify-content:space-between;align-items:flex-start;padding-bottom:16px;border-bottom:3px solid #c81f25;margin-bottom:24px}
.logo{height:40px;width:auto}
.report-label{font-size:11px;font-weight:700;color:#888;text-transform:uppercase;letter-spacing:1px;text-align:right;margin-top:4px}
.meta-grid{display:grid;grid-template-columns:1fr 1fr;gap:4px 24px;margin-bottom:24px;background:#f5f5f5;border-radius:8px;padding:16px}
.meta-key{font-size:11px;font-weight:700;color:#888;text-transform:uppercase;letter-spacing:.6px;padding:3px 0}
.meta-val{font-size:14px;color:#2e2e2e;padding:3px 0}
.section{margin-bottom:20px}
.section h2{font-size:13px;font-weight:700;color:#888;text-transform:uppercase;letter-spacing:.8px;margin-bottom:8px;padding-bottom:6px;border-bottom:1px solid #e0e0e0}
.section p{font-size:14px;color:#2e2e2e;line-height:1.7;white-space:pre-wrap}
.job-block{margin-bottom:0}
.job-block h3{font-size:12px;font-weight:700;color:#888;text-transform:uppercase;letter-spacing:.7px;margin:16px 0 6px}
.job-block p{font-size:14px;color:#2e2e2e;line-height:1.7;white-space:pre-wrap}
.job-sep{border:none;border-top:1px dashed #ddd;margin:20px 0}
.eq-label{font-size:13px;font-weight:700;color:#c81f25;margin-bottom:4px!important}
.photo-grid{display:flex;flex-wrap:wrap;gap:8px;margin-top:8px}
.photo-grid a{display:block;width:120px;height:90px;overflow:hidden;border-radius:6px;border:1px solid #e0e0e0}
.photo-grid img{width:100%;height:100%;object-fit:cover}
.report-footer{margin-top:32px;padding-top:16px;border-top:1px solid #e0e0e0;display:flex;justify-content:space-between;align-items:center;font-size:12px;color:#888}
.print-btn{background:#c81f25;color:#fff;border:none;border-radius:6px;padding:8px 18px;font-size:13px;font-weight:700;cursor:pointer}
@media print{.print-btn{display:none}body{padding:0}}
</style>
</head>
<body>
<div class="report-header">
  <img src="https://pub-53ca3c753a32459a8ecc3f361afc4ab2.r2.dev/CJBComfort_2026_logo_blk.svg" class="logo" alt="CJB Comfort">
  <div class="report-label">Service Report</div>
</div>
<div class="meta-grid">
  <span class="meta-key">Customer</span><span class="meta-val">${esc(custName)}</span>
  <span class="meta-key">Property</span><span class="meta-val">${esc(addr)}</span>
  <span class="meta-key">Date</span><span class="meta-val">${esc(date)}</span>
  <span class="meta-key">Service Type</span><span class="meta-val">${esc(woType)}</span>
</div>
${problem ? `<div class="section"><h2>What You Reported</h2><p>${esc(problem)}</p></div>` : ''}
${jobRows ? `<div class="section"><h2>Service Details</h2>${jobRows}</div>` : ''}
<div class="report-footer">
  <div>(480) 604-8622 &nbsp;&middot;&nbsp; service@cjbcomfort.com</div>
  <button class="print-btn" onclick="window.print()">Print / Save PDF</button>
</div>
</body>
</html>`;

        return new Response(html, { headers: { 'Content-Type': 'text/html;charset=UTF-8', 'Cache-Control': 'no-store' } });
      } catch(e) {
        return new Response('Could not generate report: '+e.message, { status: 500 });
      }
    }

    // ── Customer portal — pay / view invoice redirect ─────────────────────
    if (path === '/api/portal/pay-invoice' && request.method === 'GET') {
      try {
        const token = url.searchParams.get('token') || '';
        const atId  = url.searchParams.get('id')    || '';
        const stored = token ? await env.PORTAL_KV.get(token, { type: 'json' }) : null;
        if (!stored || stored.expiresAt < Date.now()) {
          return new Response('Your portal link has expired. Please contact CJB Comfort for a new one.', { status: 401, headers: { 'Content-Type': 'text/plain' } });
        }
        if (!atId) return new Response('Missing invoice id', { status: 400 });

        const inv     = await airtableGetById('Invoices', atId);
        const custIds = inv.fields['Customers'] || [];
        if (!custIds.includes(stored.customerId)) return new Response('Access denied', { status: 403 });

        // Try stored URL first; fall back to live Stripe fetch
        let payUrl = inv.fields['Stripe Invoice URL'] || '';
        if (!payUrl) {
          const stripeId = inv.fields['Stripe Invoice ID'] || '';
          if (!stripeId) return new Response('Invoice is not yet finalized. Please contact CJB Comfort.', { status: 400 });
          const sk = env.STRIPE_SECRET_KEY || '';
          const sr = await fetch(`https://api.stripe.com/v1/invoices/${stripeId}`, { headers: { Authorization: `Bearer ${sk}` } });
          if (!sr.ok) throw new Error(`Stripe ${sr.status}`);
          const si = await sr.json();
          payUrl = si.hosted_invoice_url || '';
        }
        if (!payUrl) return new Response('Payment link not available. Please call (480) 604-8622.', { status: 400 });
        return Response.redirect(payUrl, 302);
      } catch(e) {
        return new Response('Could not load invoice: ' + e.message, { status: 500 });
      }
    }

    // ── Customer portal — generate link only (no email) ──────────────────
    if (path === '/api/portal/get-link' && request.method === 'POST') {
      try {
        const body = await request.json();
        const cId  = body.customerId || '';
        if (!cId) return new Response(JSON.stringify({ error: 'customerId required' }), { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

        // Reuse existing token for this customer if still valid; otherwise create new one
        const existingToken = await env.PORTAL_KV.get(`cust:${cId}`);
        if (existingToken) {
          const stored = await env.PORTAL_KV.get(existingToken, { type: 'json' });
          if (stored && stored.expiresAt > Date.now()) {
            return new Response(JSON.stringify({ ok: true, portalLink: `${PORTAL_URL}/p/${existingToken}` }), { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
          }
        }

        // No valid token — generate a fresh one
        const rand    = crypto.getRandomValues(new Uint8Array(32));
        const token   = [...rand].map(b => b.toString(16).padStart(2, '0')).join('');
        const ttlSecs = 365 * 24 * 60 * 60;
        await env.PORTAL_KV.put(token, JSON.stringify({ customerId: cId, createdAt: Date.now(), expiresAt: Date.now() + ttlSecs * 1000 }), { expirationTtl: ttlSecs });
        await env.PORTAL_KV.put(`cust:${cId}`, token, { expirationTtl: ttlSecs });

        return new Response(JSON.stringify({ ok: true, portalLink: `${PORTAL_URL}/p/${token}` }), { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      } catch(e) {
        return new Response(JSON.stringify({ error: e.message }), { status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      }
    }

    // ── Customer portal — generate + send magic link ──────────────────────
    if (path === '/api/portal/send-link' && request.method === 'POST') {
      try {
        const body = await request.json();
        const cId  = body.customerId || '';
        if (!cId) return new Response(JSON.stringify({ error: 'customerId required' }), { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

        const customer = await airtableGetById('Customers', cId);
        const cf       = customer.fields;
        const email    = cf['Email'] || '';
        if (!email) return new Response(JSON.stringify({ error: 'no_email', message: 'Customer has no email address on file.' }), { status: 422, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

        const name      = cf['Customer Name'] || 'Customer';
        const firstName = cf['First Name'] || name.trim().split(' ')[0] || 'there';

        // Revoke any existing token for this customer before issuing a new one
        const oldToken = await env.PORTAL_KV.get(`cust:${cId}`);
        if (oldToken) await env.PORTAL_KV.delete(oldToken);

        // Generate a 64-char hex token
        const rand    = crypto.getRandomValues(new Uint8Array(32));
        const token   = [...rand].map(b => b.toString(16).padStart(2, '0')).join('');
        const ttlSecs = 365 * 24 * 60 * 60;
        await env.PORTAL_KV.put(token, JSON.stringify({ customerId: cId, createdAt: Date.now(), expiresAt: Date.now() + ttlSecs * 1000 }), { expirationTtl: ttlSecs });
        await env.PORTAL_KV.put(`cust:${cId}`, token, { expirationTtl: ttlSecs });

        const portalLink = `${PORTAL_URL}/p/${token}`;

        await sendEmail(env.RESEND_API_KEY, {
          to: email,
          subject: `Your CJB Comfort Service Portal`,
          html: portalLinkEmailHtml({ firstName, name, portalLink }),
        });

        logCommunication(env, {
          type: 'Email', trigger: 'Portal Link Sent', sentTo: email,
          subject: 'Your CJB Comfort Service Portal', customerId: cId,
        });

        return new Response(JSON.stringify({ ok: true, portalLink }), { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      } catch(e) {
        return new Response(JSON.stringify({ error: e.message }), { status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      }
    }

    // ── Customer portal — equipment list ─────────────────────────────────
    if (path === '/api/portal/equipment-list' && request.method === 'GET') {
      try {
        const token = url.searchParams.get('token') || '';
        if (!token) return new Response(JSON.stringify({ error: 'missing_token' }), { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
        const stored = await env.PORTAL_KV.get(token, { type: 'json' });
        if (!stored || (stored.expiresAt && stored.expiresAt < Date.now())) {
          return new Response(JSON.stringify({ error: 'expired' }), { status: 401, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
        }
        const customer = await airtableGetById('Customers', stored.customerId);
        const custName = customer.fields['Customer Name'] || '';
        const nameEsc  = custName.replace(/\\/g, '\\\\').replace(/"/g, '\\"');
        const eqFormula = await equipmentFormulaForCustomer(nameEsc, stored.customerId);
        const eqRecords = eqFormula
          ? await airtableFetchAll('Equipment', `AND(${eqFormula}, {Active}=1)`, 100, [{ field: 'Equipment Name', direction: 'asc' }])
          : [];

        // Batch-fetch property names for grouping
        const propIds = [...new Set(eqRecords.flatMap(e => e.fields['Property'] || []))];
        const propMap = {};
        if (propIds.length) {
          const formula = propIds.length === 1
            ? `RECORD_ID()="${propIds[0]}"`
            : `OR(${propIds.map(id => `RECORD_ID()="${id}"`).join(',')})`;
          const propRecs = await airtableFetchAll('Properties', formula, 50);
          propRecs.forEach(p => { propMap[p.id] = p.fields['Property Name'] || p.fields['Service Address'] || ''; });
        }

        const mapEq = e => {
          const propId = (e.fields['Property'] || [])[0] || null;
          return {
            id:          e.id,
            name:        e.fields['Equipment Name']       || '',
            type:        e.fields['Equipment Type']       || '',
            brand:       e.fields['Brand']                || '',
            model:       e.fields['Model Number']         || '',
            condition:   e.fields['Condition']            || '',
            location:    e.fields['Location in Building'] || '',
            address:     propId ? (propMap[propId] || '') : '',
            lastService: e.fields['Last Service Date']    || '',
            nextService: e.fields['Next Service Due']     || '',
          };
        };
        return new Response(JSON.stringify({ equipment: eqRecords.map(mapEq) }), { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      } catch(e) {
        return new Response(JSON.stringify({ error: e.message }), { status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      }
    }

    // ── Customer portal — equipment detail ───────────────────────────────
    if (path === '/api/portal/equipment-detail' && request.method === 'GET') {
      try {
        const token = url.searchParams.get('token') || '';
        const eqId  = url.searchParams.get('id')    || '';
        const stored = token ? await env.PORTAL_KV.get(token, { type: 'json' }) : null;
        if (!stored || stored.expiresAt < Date.now()) {
          return new Response(JSON.stringify({ error: 'expired' }), { status: 401, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
        }
        if (!eqId) return new Response(JSON.stringify({ error: 'missing id' }), { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

        const eq = await airtableGetById('Equipment', eqId);
        if (!(eq.fields['Customer'] || []).includes(stored.customerId)) {
          return new Response(JSON.stringify({ error: 'access denied' }), { status: 403, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
        }
        if (eq.fields['Active'] === false) {
          return new Response(JSON.stringify({ error: 'not found' }), { status: 404, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
        }

        // Fetch property for address display
        const propId = (eq.fields['Property'] || [])[0] || null;
        let propertyName = '';
        if (propId) {
          try {
            const prop = await airtableGetById('Properties', propId);
            propertyName = prop.fields['Property Name'] || prop.fields['Service Address'] || '';
          } catch(e) {}
        }

        const jobIds = eq.fields['Jobs'] || [];
        const jobs = jobIds.length
          ? (await Promise.all(jobIds.map(id => airtableGetById('Jobs', id).catch(() => null)))).filter(Boolean)
          : [];
        jobs.sort((a, b) => (b.fields['Scheduled Start'] || '').localeCompare(a.fields['Scheduled Start'] || ''));

        const parsePhotos = raw => (raw || '').split(/[\n,]+/).map(s => s.trim()).filter(s => s.startsWith('http'));
        // Formula fields in Airtable can return objects — coerce to string
        const strField = v => !v ? '' : (typeof v === 'object' ? String(v.value ?? v.number ?? '') : String(v));

        // Only include jobs that have at least one piece of useful content
        const usefulJobs = jobs.filter(j =>
          j.fields['Scheduled Start'] || j.fields['Diagnosis'] ||
          j.fields['Work Performed']  || j.fields['Recommendations'] ||
          j.fields['Photo URLs']
        );

        return new Response(JSON.stringify({
          id:           eq.id,
          name:         eq.fields['Equipment Name']       || '',
          type:         eq.fields['Equipment Type']       || '',
          brand:        eq.fields['Brand']                || '',
          model:        eq.fields['Model Number']         || '',
          serial:       eq.fields['Serial Number']        || '',
          installDate:  eq.fields['Install Date']         || '',
          age:          strField(eq.fields['Equipment Age']),
          condition:    eq.fields['Condition']            || '',
          refrigerant:  eq.fields['Refrigerant Type']     || '',
          capacity:     eq.fields['Capacity (Tons)']      || '',
          location:     eq.fields['Location in Building'] || '',
          propertyName,
          unitPhotos:   parsePhotos(eq.fields['Photo URLs']),
          lastService:  eq.fields['Last Service Date']    || '',
          nextService:  eq.fields['Next Service Due']     || '',
          jobs: usefulJobs.map(j => ({
            woId:            (j.fields['Work Order'] || [])[0] || null,
            date:            j.fields['Scheduled Start']  || '',
            type:            j.fields['Job Type']         || '',
            status:          j.fields['Status']           || '',
            diagnosis:       j.fields['Diagnosis']        || '',
            workPerformed:   j.fields['Work Performed']   || '',
            recommendations: j.fields['Recommendations']  || '',
            photos:          parsePhotos(j.fields['Photo URLs']),
          })),
        }), { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      } catch(e) {
        return new Response(JSON.stringify({ error: e.message }), { status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      }
    }

    // ── EA: upload Customer SOW PDF to R2 ────────────────────────────────
    if (path === '/api/ea/upload-sow' && request.method === 'POST') {
      try {
        const formData    = await request.formData();
        const eaProjectId = formData.get('eaProjectId') || '';
        const file        = formData.get('file');
        if (!eaProjectId || !file) return new Response(JSON.stringify({ error: 'Missing eaProjectId or file' }), { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
        if (!env.PHOTOS_BUCKET) return new Response(JSON.stringify({ error: 'R2 not configured' }), { status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

        const filename = file.name;
        const r2Key    = `ea-sow/${eaProjectId}/${filename}`;
        const bytes    = await file.arrayBuffer();
        await env.PHOTOS_BUCKET.put(r2Key, bytes, { httpMetadata: { contentType: 'application/pdf' } });
        const publicUrl = `${R2_PUBLIC_URL}/${r2Key}`;

        // Save the public URL to the EA Project's Documents URL field
        await airtablePatch('EA Projects', eaProjectId, { 'Documents URL': publicUrl });

        return new Response(JSON.stringify({ ok: true, filename, url: publicUrl }), { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      } catch (e) {
        return new Response(JSON.stringify({ error: e.message }), { status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      }
    }

    // ── EA: send Customer Package (estimate + disclosure + SOW PDF) ───────
    if (path === '/api/ea/send-package' && request.method === 'POST') {
      try {
        const { eaProjectId } = await request.json();
        if (!eaProjectId) return new Response(JSON.stringify({ error: 'Missing eaProjectId' }), { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

        // 1. Fetch EA Project
        const eaRecord = await airtableGetById('EA Projects', eaProjectId);
        const ef = eaRecord.fields || {};
        const sowUrl = ef['Documents URL'] || '';
        if (!sowUrl) return new Response(JSON.stringify({ error: 'No Customer SOW uploaded — upload the PDF first' }), { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

        // 2. Fetch customer for email address
        const custIds = ef['Customer'] || [];
        if (!custIds.length) return new Response(JSON.stringify({ error: 'No customer linked to this EA Project' }), { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
        const custRecord = await airtableGetById('Customers', custIds[0]);
        const cf = custRecord.fields || {};
        const custEmail = (cf['Email'] || '').trim();
        const custName  = cf['Customer Name'] || '';
        if (!custEmail) return new Response(JSON.stringify({ error: 'Customer has no email on file' }), { status: 400, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });

        // 3. Get Stripe Quote URL + ID + customer cost share from first linked WO that has a quote
        const woIds = ef['Work Orders'] || [];
        let stripeQuoteUrl = '';
        let stripeQuoteId  = '';
        let customerCostShare = 0; // WO Total Amount = what customer actually pays (after rebate)
        for (const woId of woIds) {
          try {
            const wo = await airtableGetById('Work Orders', woId);
            if (wo.fields['Stripe Quote URL'] || wo.fields['Stripe Quote ID'] || wo.fields['Total Amount']) {
              if (wo.fields['Stripe Quote URL']) stripeQuoteUrl = wo.fields['Stripe Quote URL'];
              if (wo.fields['Stripe Quote ID'])  stripeQuoteId  = wo.fields['Stripe Quote ID'];
              if (wo.fields['Total Amount'])      customerCostShare = Number(wo.fields['Total Amount']) || 0;
              break;
            }
          } catch(e) { /* non-fatal */ }
        }

        // 4. Fetch SOW PDF bytes from R2 public URL
        const sowRes = await fetch(sowUrl);
        if (!sowRes.ok) return new Response(JSON.stringify({ error: 'Could not retrieve Customer SOW from storage' }), { status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
        const sowBytes    = await sowRes.arrayBuffer();
        const sowBase64   = arrayBufferToBase64(sowBytes);
        const sowFilename = decodeURIComponent(sowUrl.split('/').pop()) || 'Customer_SOW.pdf';

        // 5. Build rebate rows and financial summary
        const rebateRows = [
          { label: 'HVAC Heat Pump',    val: ef['HVAC Heat Pump Rebate'] },
          { label: 'Water Heater',      val: ef['Water Heater Rebate'] },
          { label: 'Dryer',             val: ef['Dryer Rebate'] },
          { label: 'Home Efficiency',   val: ef['Home Efficiency Rebate'] },
          { label: 'Electrical Wiring', val: ef['Electrical Wiring Rebate'] },
          { label: 'Electrical Panel',  val: ef['Electrical Panel Rebate'] },
        ].filter(r => r.val > 0);
        const totalRebate       = Number(ef['Total Rebate Available']) || rebateRows.reduce((s, r) => s + r.val, 0);
        const depositPct        = Number(ef['EA Deposit Pct']) || 50;
        const totalProjectCost  = customerCostShare > 0 ? customerCostShare + totalRebate : 0;
        const depositAmt        = customerCostShare > 0 ? customerCostShare * depositPct / 100 : 0;
        const balanceDue        = customerCostShare > 0 ? customerCostShare - depositAmt : 0;
        const projNum = ef['EA Project Number'] || '';

        // 5b. Guardrail: auto-apply EA disclosure to Stripe quote footer if missing
        if (stripeQuoteId && env.STRIPE_SECRET_KEY && customerCostShare > 0) {
          try {
            const fmtD = n => '$' + Number(n || 0).toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
            const existingQuote = await fetch(`https://api.stripe.com/v1/quotes/${stripeQuoteId}`,
              { headers: { Authorization: `Bearer ${env.STRIPE_SECRET_KEY}` } }).then(r => r.json());
            const existingFooter = existingQuote.footer || '';
            if (!existingFooter.includes('EFFICIENCY ARIZONA HEAR PROGRAM DISCLOSURE')) {
              const rebateLinesTxt = rebateRows
                .map(r => `Efficiency Arizona HEAR Rebate — ${r.label}: -${fmtD(r.val)}`)
                .join('\n');
              const disclosureFooter =
                `EFFICIENCY ARIZONA HEAR PROGRAM DISCLOSURE\n` +
                `Total project cost: ${fmtD(totalProjectCost)}\n` +
                `${rebateLinesTxt}\n` +
                `Total EA/HEAR rebate: -${fmtD(totalRebate)}\n` +
                `Customer out-of-pocket total: ${fmtD(customerCostShare)}\n` +
                `Deposit due to schedule (${depositPct}%): ${fmtD(depositAmt)}\n` +
                `Balance due on completion: ${fmtD(balanceDue)}\n` +
                `Customer Signature: _______________________  Date: __________`;
              // Append disclosure to existing footer rather than replacing it
              const newFooter = existingFooter
                ? `${existingFooter}\n\n${disclosureFooter}`
                : disclosureFooter;
              const footerBody = new URLSearchParams({ footer: newFooter.slice(0, 5000) });
              await fetch(`https://api.stripe.com/v1/quotes/${stripeQuoteId}`, {
                method: 'POST',
                headers: { Authorization: `Bearer ${env.STRIPE_SECRET_KEY}`, 'Content-Type': 'application/x-www-form-urlencoded' },
                body: footerBody.toString()
              });
            }
          } catch(disclosureErr) {
            // Non-fatal — email still goes out with full disclosure; log and continue
            console.error('Auto-disclosure PATCH failed (non-fatal):', disclosureErr.message);
          }
        }

        // 6. Compose and send email
        const subject = `Your Efficiency Arizona Project Package${projNum ? ` — Project #${projNum}` : ''}`;
        const html = emailEAPackageHtml({ custName, projNum, rebateRows, totalRebate, totalProjectCost, customerCostShare, depositPct, depositAmt, balanceDue, stripeQuoteUrl });
        await sendEmail(env.RESEND_API_KEY, {
          to:          custEmail,
          subject,
          html,
          bcc:         [ADMIN_EMAIL],
          attachments: [{ filename: sowFilename, content: sowBase64 }],
        });

        // 7. Log to Communication Log (fire-and-forget)
        logCommunication(env, {
          type:       'Email',
          trigger:    'EA Package — Manual Send',
          sentTo:     custEmail,
          subject,
          customerId: custIds[0],
        });

        return new Response(JSON.stringify({ ok: true, sentTo: custEmail }), { headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      } catch (e) {
        return new Response(JSON.stringify({ error: e.message }), { status: 500, headers: { ...corsHeaders, 'Content-Type': 'application/json' } });
      }
    }

    // ── Airtable proxy ────────────────────────────────────────────────────
    const match = path.match(/^\/api\/([^/]+)\/?([^/]*)$/);
    if (match) {
      const tableName = decodeURIComponent(match[1]);
      const recordId  = match[2] || '';

      if (!ALLOWED_TABLES.includes(tableName)) {
        return new Response(JSON.stringify({ error: 'Table not allowed' }), {
          status: 403, headers: { ...corsHeaders, 'Content-Type': 'application/json' }
        });
      }

      // Hard-block DELETE — app uses Active:false soft-deletes only.
      // Prevents anyone with the worker URL from wiping Airtable records.
      if (request.method === 'DELETE') {
        return new Response(JSON.stringify({ error: 'DELETE not permitted' }), {
          status: 405, headers: { ...corsHeaders, 'Content-Type': 'application/json' }
        });
      }

      const atBase = `https://api.airtable.com/v0/${AIRTABLE_BASE_ID}/${encodeURIComponent(tableName)}`;
      const atUrl  = recordId ? `${atBase}/${recordId}` : `${atBase}${url.search}`;
      const atHeaders = { Authorization: `Bearer ${AIRTABLE_API_KEY}`, 'Content-Type': 'application/json' };

      let atReqInit = { method: request.method, headers: atHeaders };
      if (['POST','PATCH','PUT'].includes(request.method)) {
        atReqInit.body = await request.text();
      }

      const atRes  = await fetch(atUrl, atReqInit);
      const atBody = await atRes.text();
      return new Response(atBody, {
        status: atRes.status,
        headers: { ...corsHeaders, 'Content-Type': 'application/json' }
      });
    }

    return new Response('Not found', { status: 404, headers: corsHeaders });
  }
};

// ── Airtable helpers ──────────────────────────────────────────────────────
// Patch a set of Job records to a new status, skipping any that are Cancelled.
// Fetches current status in one batch query before patching.
async function patchBillableJobs(jobIds, status) {
  if (!jobIds || !jobIds.length) return;
  const formula = jobIds.length === 1
    ? `RECORD_ID()="${jobIds[0]}"`
    : `OR(${jobIds.map(id => `RECORD_ID()="${id}"`).join(',')})`;
  const url = `https://api.airtable.com/v0/${AIRTABLE_BASE_ID}/${encodeURIComponent('Jobs')}` +
    `?filterByFormula=${encodeURIComponent(formula)}&pageSize=100`;
  try {
    const res  = await fetch(url, { headers: { Authorization: `Bearer ${AIRTABLE_API_KEY}` } });
    const data = await res.json();
    const billable = (data.records || [])
      .filter(j => j.fields['Status'] !== 'Cancelled')
      .map(j => j.id);
    if (billable.length) {
      await Promise.all(billable.map(jid => airtablePatch('Jobs', jid, { 'Status': status })));
    }
  } catch(e) {
    console.error('patchBillableJobs failed (non-fatal):', e.message);
  }
}

// Retries on network errors and 5xx (transient Cloudflare<->Airtable connectivity issues —
// see the 522/525 incident + the silently-dropped Calendly webhook on 2026-06-23).
// 4xx is a real client error (bad formula, bad field, etc.) and is never retried.
async function airtableFetchWithRetry(url, options) {
  let lastErr = null;
  for (let attempt = 0; attempt < 3; attempt++) {
    try {
      const res = await fetch(url, options);
      if (res.ok || res.status < 500) return res;
      lastErr = new Error(`Airtable ${res.status}: ${await res.text().catch(() => '')}`);
    } catch (e) {
      lastErr = e;
    }
    if (attempt < 2) await new Promise(r => setTimeout(r, 800 * (attempt + 1)));
  }
  throw lastErr;
}

async function airtableGet(table, formula) {
  const url = `https://api.airtable.com/v0/${AIRTABLE_BASE_ID}/${encodeURIComponent(table)}` +
              `?filterByFormula=${encodeURIComponent(formula)}&maxRecords=5`;
  const res = await airtableFetchWithRetry(url, { headers: { Authorization: `Bearer ${AIRTABLE_API_KEY}` } });
  if (!res.ok) throw new Error(`Airtable GET ${table}: ${res.status}`);
  return res.json();
}

async function airtableGetById(table, recordId) {
  const url = `https://api.airtable.com/v0/${AIRTABLE_BASE_ID}/${encodeURIComponent(table)}/${recordId}`;
  const res = await airtableFetchWithRetry(url, { headers: { Authorization: `Bearer ${AIRTABLE_API_KEY}` } });
  if (!res.ok) throw new Error(`Airtable GET ${table}/${recordId}: ${res.status}`);
  return res.json();
}

async function airtableFetchAll(table, formula, limit = 100, sort = []) {
  const records = [];
  let offset = null;
  const base = `https://api.airtable.com/v0/${AIRTABLE_BASE_ID}/${encodeURIComponent(table)}`;
  const hdrs = { Authorization: `Bearer ${AIRTABLE_API_KEY}` };
  do {
    const p = new URLSearchParams({ filterByFormula: formula, pageSize: String(Math.min(100, limit - records.length)) });
    sort.forEach((s, i) => { p.set(`sort[${i}][field]`, s.field); p.set(`sort[${i}][direction]`, s.direction || 'asc'); });
    if (offset) p.set('offset', offset);
    const res = await airtableFetchWithRetry(`${base}?${p}`, { headers: hdrs });
    if (!res.ok) break;
    const data = await res.json();
    records.push(...(data.records || []));
    offset = data.offset || null;
  } while (offset && records.length < limit);
  return records;
}

// Equipment has its own direct Customer link, matched by name (Airtable linked-field formulas
// match the linked record's primary field value, not its record ID). A Property can be linked
// to more than one Customer (shared group-home style accounts), so matching by Customer name
// alone misses equipment whose Property is shared but whose own Customer link points at a
// different one of that property's customers. OR in a match on each of this customer's
// Property names too, so shared equipment shows up for every customer on the property.
async function equipmentFormulaForCustomer(custNameEsc, customerId) {
  const allProps = await airtableFetchAll('Properties', 'TRUE()', 1000);
  const propNames = [...new Set(
    allProps
      .filter(p => (p.fields['Customer'] || []).includes(customerId))
      .map(p => p.fields['Property Name'])
      .filter(Boolean)
  )].map(n => n.replace(/\\/g, '\\\\').replace(/"/g, '\\"'));

  const conditions = [];
  if (custNameEsc) conditions.push(`{Customer}="${custNameEsc}"`);
  propNames.forEach(n => conditions.push(`{Property}="${n}"`));
  if (!conditions.length) return '';
  return conditions.length === 1 ? conditions[0] : `OR(${conditions.join(',')})`;
}

async function airtablePost(table, fields) {
  const res = await airtableFetchWithRetry(
    `https://api.airtable.com/v0/${AIRTABLE_BASE_ID}/${encodeURIComponent(table)}`,
    {
      method: 'POST',
      headers: { Authorization: `Bearer ${AIRTABLE_API_KEY}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({ fields })
    }
  );
  if (!res.ok) {
    const err = await res.text();
    throw new Error(`Airtable POST ${table}: ${res.status} — ${err}`);
  }
  return res.json();
}

async function airtablePatch(table, recordId, fields) {
  const res = await airtableFetchWithRetry(
    `https://api.airtable.com/v0/${AIRTABLE_BASE_ID}/${encodeURIComponent(table)}/${recordId}`,
    {
      method: 'PATCH',
      headers: { Authorization: `Bearer ${AIRTABLE_API_KEY}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({ fields })
    }
  );
  if (!res.ok) {
    const err = await res.text();
    throw new Error(`Airtable PATCH ${table}/${recordId}: ${res.status} — ${err}`);
  }
  return res.json();
}

// ── Stripe helpers ────────────────────────────────────────────────────────
// Pin to a recent API version so hosted_quote_url and other newer fields are always returned.
const STRIPE_VERSION = '2026-04-22.dahlia';

async function stripePost(apiKey, path, params) {
  const body = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) {
    if (v !== undefined && v !== null) body.append(k, String(v));
  }
  const res = await fetch(`https://api.stripe.com${path}`, {
    method: 'POST',
    headers: {
      Authorization:    `Bearer ${apiKey}`,
      'Content-Type':   'application/x-www-form-urlencoded',
      'Stripe-Version': STRIPE_VERSION
    },
    body: body.toString()
  });
  const data = await res.json();
  if (!res.ok) throw new Error(`Stripe ${path}: ${data.error?.message || JSON.stringify(data)}`);
  return data;
}

// Handles nested objects/arrays → Stripe bracket notation (e.g. line_items[0][price_data][currency])
async function stripePostNested(apiKey, path, paramsObj) {
  const body = new URLSearchParams();
  function flatten(val, prefix) {
    if (val === null || val === undefined) return;
    if (Array.isArray(val)) {
      val.forEach((item, i) => flatten(item, `${prefix}[${i}]`));
    } else if (typeof val === 'object') {
      Object.entries(val).forEach(([k, v]) => flatten(v, `${prefix}[${k}]`));
    } else {
      body.append(prefix, String(val));
    }
  }
  Object.entries(paramsObj).forEach(([k, v]) => {
    // Pass through keys that already use bracket notation (e.g. metadata[key])
    if (typeof v !== 'object' || v === null) { body.append(k, String(v)); }
    else { flatten(v, k); }
  });
  const res = await fetch(`https://api.stripe.com${path}`, {
    method: 'POST',
    headers: {
      Authorization:    `Bearer ${apiKey}`,
      'Content-Type':   'application/x-www-form-urlencoded',
      'Stripe-Version': STRIPE_VERSION
    },
    body: body.toString()
  });
  const data = await res.json();
  if (!res.ok) throw new Error(`Stripe ${path}: ${data.error?.message || JSON.stringify(data)}`);
  return data;
}

async function stripeGet(apiKey, path) {
  const res = await fetch(`https://api.stripe.com${path}`, {
    headers: { Authorization: `Bearer ${apiKey}`, 'Stripe-Version': STRIPE_VERSION }
  });
  const data = await res.json();
  if (!res.ok) throw new Error(`Stripe GET ${path}: ${data.error?.message || JSON.stringify(data)}`);
  return data;
}

async function stripeDelete(apiKey, path) {
  const res = await fetch(`https://api.stripe.com${path}`, {
    method: 'DELETE',
    headers: { Authorization: `Bearer ${apiKey}` }
  });
  const data = await res.json();
  if (!res.ok) throw new Error(`Stripe DELETE ${path}: ${data.error?.message || JSON.stringify(data)}`);
  return data;
}

// ── Wave helpers ──────────────────────────────────────────────────────────
async function waveQuery(apiKey, query, variables = {}) {
  const res = await fetch('https://gql.waveapps.com/graphql/public', {
    method: 'POST',
    headers: {
      'Authorization': `Bearer ${apiKey}`,
      'Content-Type': 'application/json'
    },
    body: JSON.stringify({ query, variables })
  });
  const data = await res.json();
  if (data.errors?.length) throw new Error(`Wave: ${data.errors[0].message}`);
  return data.data;
}

async function waveEnsureCustomer(apiKey, name, email, airtableCustomerId) {
  // Check if Airtable already has the Wave Customer ID cached (skip when no Airtable record)
  if (airtableCustomerId) {
    const custRec = await airtableGetById('Customers', airtableCustomerId);
    const cachedId = custRec.fields?.['Wave Customer ID'];
    if (cachedId) return cachedId;
  }

  // Search Wave by email (up to 200 customers)
  if (email) {
    const data = await waveQuery(apiKey, `
      query($bizId: ID!) {
        business(id: $bizId) {
          customers(page: 1, pageSize: 200) {
            edges { node { id name email } }
          }
        }
      }`, { bizId: WAVE_BUSINESS_ID });
    const match = (data.business.customers.edges || [])
      .find(e => (e.node.email || '').toLowerCase() === email.toLowerCase());
    if (match) return match.node.id;
  }

  // Create new Wave customer
  const created = await waveQuery(apiKey, `
    mutation($input: CustomerCreateInput!) {
      customerCreate(input: $input) {
        customer { id }
        didSucceed
        inputErrors { message }
      }
    }`, { input: { businessId: WAVE_BUSINESS_ID, name, email } });
  if (!created.customerCreate.didSucceed) {
    throw new Error('Wave customer create: ' + created.customerCreate.inputErrors?.[0]?.message);
  }
  return created.customerCreate.customer.id;
}

async function waveEnsureServiceProduct(apiKey) {
  if (_waveServiceProductId) return _waveServiceProductId;

  // Search for existing generic product
  const data = await waveQuery(apiKey, `
    query($bizId: ID!) {
      business(id: $bizId) {
        products(page: 1, pageSize: 200) {
          edges { node { id name isArchived } }
        }
      }
    }`, { bizId: WAVE_BUSINESS_ID });
  const existing = (data.business.products.edges || [])
    .find(e => e.node.name === 'CJB Comfort Services' && !e.node.isArchived);
  if (existing) {
    _waveServiceProductId = existing.node.id;
    return _waveServiceProductId;
  }

  // Create it
  const created = await waveQuery(apiKey, `
    mutation($input: ProductCreateInput!) {
      productCreate(input: $input) {
        product { id }
        didSucceed
        inputErrors { message }
      }
    }`, {
    input: {
      businessId:       WAVE_BUSINESS_ID,
      name:             'CJB Comfort Services',
      incomeAccountId:  WAVE_INCOME_ACCOUNT_ID,
      unitPrice:        '0'
    }
  });
  if (!created.productCreate.didSucceed) {
    throw new Error('Wave product create: ' + created.productCreate.inputErrors?.[0]?.message);
  }
  _waveServiceProductId = created.productCreate.product.id;
  return _waveServiceProductId;
}

// ── Resend email helper ───────────────────────────────────────────────────────
// ── SMS via OpenPhone (Quo) ───────────────────────────────────────────────
// Parse a full address string (e.g. "123 Main St, Mesa, AZ 85201") into parts.
// If no commas (Q&A form returns street only), street = full string, rest empty.
function parseAddressString(addr) {
  if (!addr) return { street: '', city: '', state: 'AZ', zip: '' };
  const parts = addr.split(',').map(s => s.trim());
  const street = parts[0] || '';
  const city   = parts[1] || '';
  const stateZip = (parts[2] || '').trim().split(/\s+/);
  const state  = stateZip[0] || 'AZ';
  const zip    = stateZip[1] || '';
  return { street, city, state, zip };
}

function normalizePhone(raw) {
  if (!raw) return null;
  const digits = String(raw).replace(/\D/g, '');
  if (digits.length === 10) return '+1' + digits;
  if (digits.length === 11 && digits.startsWith('1')) return '+' + digits;
  return null; // can't normalize — don't send
}

async function sendSms(apiKey, toRaw, text) {
  if (!apiKey || !toRaw || !text) return;
  const to = normalizePhone(toRaw);
  if (!to) throw new Error(`sendSms: could not normalize phone: ${toRaw}`);
  const res = await fetch('https://api.openphone.com/v1/messages', {
    method: 'POST',
    headers: { Authorization: apiKey, 'Content-Type': 'application/json' }, // no "Bearer" for OpenPhone
    body: JSON.stringify({ from: QUO_FROM, to: [to], content: text }) // "content" not "text", "to" is array
  });
  if (!res.ok) {
    const errBody = await res.text();
    throw new Error(`OpenPhone ${res.status}: ${errBody}`);
  }
}

// ── AZ date/time formatter (always UTC-7, no DST) ─────────────────────────
function formatAZDateTime(isoUtc) {
  // Returns { dateStr, timeStr, endTimeStr (+2 hrs), dayStr } for use in emails.
  if (!isoUtc) return { dateStr: '', timeStr: '', endTimeStr: '', dayStr: '' };
  const d  = new Date(isoUtc);
  const az = new Date(d.getTime() - 7 * 3600000); // shift UTC → AZ
  const DAYS   = ['Sunday','Monday','Tuesday','Wednesday','Thursday','Friday','Saturday'];
  const MONTHS = ['January','February','March','April','May','June',
                  'July','August','September','October','November','December'];
  const fmt12 = azDate => {
    let h = azDate.getUTCHours(), m = azDate.getUTCMinutes();
    const ap = h >= 12 ? 'PM' : 'AM';
    h = h % 12 || 12;
    return `${h}${m > 0 ? ':' + String(m).padStart(2,'0') : ''} ${ap}`;
  };
  const end = new Date(az.getTime() + 2 * 3600000);
  return {
    dayStr:     DAYS[az.getUTCDay()],
    dateStr:    `${DAYS[az.getUTCDay()]}, ${MONTHS[az.getUTCMonth()]} ${az.getUTCDate()}, ${az.getUTCFullYear()}`,
    timeStr:    fmt12(az),
    endTimeStr: fmt12(end),
  };
}

// ── Base email wrapper (all customer-facing emails use this) ──────────────
function emailBase({ preheader = '', body, marketingFooter = false }) {
  const unsubFooter = marketingFooter
    ? `<p style="margin:8px 0 0;font-size:11px;color:#9ca3af;">You're receiving this because you're a CJB Comfort customer.
         <a href="{{unsubscribe_url}}" style="color:#9ca3af;">Unsubscribe</a></p>`
    : '';
  // preheader text is hidden but shown in email client inbox preview
  const preheaderHtml = preheader
    ? `<div style="display:none;max-height:0;overflow:hidden;mso-hide:all;">${preheader}${'&nbsp;‌'.repeat(40)}</div>`
    : '';
  return `<!DOCTYPE html>
<html lang="en">
<head><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>CJB Comfort</title></head>
<body style="margin:0;padding:0;background:#f3f4f6;font-family:Arial,Helvetica,sans-serif;">
${preheaderHtml}
<table width="100%" cellpadding="0" cellspacing="0" border="0" style="background:#f3f4f6;">
<tr><td align="center" style="padding:28px 16px;">
<table width="100%" cellpadding="0" cellspacing="0" border="0" style="max-width:560px;">
  <!-- Header -->
  <tr><td style="background:#c81f25;border-radius:12px 12px 0 0;padding:24px 28px;text-align:center;">
    ${BRAND_LOGO_URL
      ? `<img src="${BRAND_LOGO_URL}" alt="${BRAND_NAME}" style="height:48px;width:auto;display:block;margin:0 auto;" border="0">`
      : `<div style="font-size:24px;font-weight:800;color:#ffffff;letter-spacing:2px;font-family:Arial,sans-serif;line-height:1;">${BRAND_NAME.toUpperCase()}</div>`
    }
    ${BRAND_TAGLINE ? `<div style="font-size:11px;color:rgba(255,255,255,0.80);letter-spacing:2px;text-transform:uppercase;margin-top:6px;">${BRAND_TAGLINE}</div>` : ''}
  </td></tr>
  <!-- Body -->
  <tr><td style="background:#ffffff;padding:32px 28px;border-radius:0 0 12px 12px;box-shadow:0 1px 4px rgba(0,0,0,0.08);">
    ${body}
  </td></tr>
  <!-- Footer -->
  <tr><td style="padding:20px 0 4px;text-align:center;">
    <p style="margin:0 0 4px;font-size:13px;color:#6b7280;">Questions? Call or text us: <a href="${OFFICE_PHONE_URL}" style="color:#c81f25;text-decoration:none;font-weight:600;">${OFFICE_PHONE}</a></p>
    <p style="margin:0 0 4px;font-size:12px;color:#9ca3af;">CJB Comfort &middot; Chandler, AZ &middot; <a href="https://cjbcomfort.com" style="color:#9ca3af;text-decoration:none;">cjbcomfort.com</a></p>
    ${unsubFooter}
  </td></tr>
</table>
</td></tr>
</table>
</body></html>`;
}

// ── Booking confirmation email ─────────────────────────────────────────────
function emailBookingConfirmedHtml({ firstName, dateStr, timeStr, endTimeStr, address, woType, problemDescription, cancelUrl, rescheduleUrl, techName = '', isReschedule = false }) {
  const greeting   = isReschedule ? 'Your appointment has been rescheduled.' : 'Your appointment is confirmed.';
  const preheader  = isReschedule
    ? `Rescheduled: your CJB Comfort visit is now ${dateStr}`
    : `Confirmed: CJB Comfort is coming ${dateStr} between ${timeStr} and ${endTimeStr}`;
  const typeLabel  = woType || 'Service Visit';
  const name       = firstName || 'there';

  const problemBlock = problemDescription ? `
    <div style="background:#f9fafb;border-radius:8px;padding:14px 18px;margin:20px 0 0;">
      <div style="font-size:10px;font-weight:700;letter-spacing:1px;text-transform:uppercase;color:#9ca3af;margin-bottom:6px;">Your Request</div>
      <div style="font-size:14px;color:#374151;line-height:1.55;">${problemDescription}</div>
    </div>` : '';

  // Show reschedule/cancel links only if we have them (Calendly bookings).
  // Admin-scheduled bookings use the phone number instead.
  const changeBlock = (cancelUrl || rescheduleUrl)
    ? `<div style="border-top:1px solid #f3f4f6;margin-top:28px;padding-top:20px;">
        <p style="font-size:13px;color:#6b7280;margin:0 0 14px;line-height:1.5;">Need to make changes? You can reschedule or cancel up to 24&nbsp;hours before your appointment using the links below. After that, give us a call.</p>
        <div>
          ${rescheduleUrl ? `<a href="${rescheduleUrl}" style="display:inline-block;background:#f3f4f6;color:#374151;font-size:13px;font-weight:600;padding:10px 20px;border-radius:8px;text-decoration:none;margin-right:8px;">↩ Reschedule</a>` : ''}
          ${cancelUrl     ? `<a href="${cancelUrl}"     style="display:inline-block;background:#f3f4f6;color:#374151;font-size:13px;font-weight:600;padding:10px 20px;border-radius:8px;text-decoration:none;">✕ Cancel</a>` : ''}
        </div>
      </div>`
    : `<div style="border-top:1px solid #f3f4f6;margin-top:28px;padding-top:20px;">
        <p style="font-size:13px;color:#6b7280;margin:0;line-height:1.5;">Need to make changes? Call or text us at <a href="${OFFICE_PHONE_URL}" style="color:#c81f25;font-weight:600;">${OFFICE_PHONE}</a> at least 24&nbsp;hours before your appointment.</p>
      </div>`;

  const body = `
    <p style="font-size:18px;font-weight:700;color:#111827;margin:0 0 4px;">Hi ${name},</p>
    <p style="font-size:15px;color:#6b7280;margin:0 0 24px;">${greeting}</p>

    <div style="background:#fef2f2;border-left:4px solid #c81f25;border-radius:0 10px 10px 0;padding:20px 22px;">
      <div style="font-size:10px;font-weight:700;letter-spacing:1.5px;text-transform:uppercase;color:#c81f25;margin-bottom:10px;">${typeLabel}</div>
      <div style="font-size:20px;font-weight:800;color:#111827;margin-bottom:6px;">${dateStr}</div>
      <div style="font-size:15px;font-weight:600;color:#374151;">Arrival window: ${timeStr}&nbsp;&ndash;&nbsp;${endTimeStr}</div>
      ${address ? `<div style="font-size:13px;color:#6b7280;margin-top:8px;">&#128205; ${address}</div>` : ''}
    </div>

    ${problemBlock}

    <p style="font-size:15px;color:#374151;line-height:1.65;margin:24px 0 8px;">${techName ? techName : 'Your technician'} will send you a text when they&rsquo;re on the way&nbsp;&mdash; no need to wait by the door.</p>
    <p style="font-size:15px;color:#374151;line-height:1.65;margin:0;">They&rsquo;ll arrive ready to walk you through exactly what they find and answer any questions you have.</p>

    ${changeBlock}`;

  return emailBase({ preheader, body });
}

async function sendEmail(apiKey, { to, subject, html, replyTo = REPLY_TO_EMAIL, cc = [], bcc = [], attachments = [] }) {
  if (!apiKey || !to) return; // non-fatal if key not configured or no email on file
  const payload = { from: RESEND_FROM, to: [to], subject, html };
  if (replyTo) payload.reply_to = replyTo;
  if (cc && cc.length) payload.cc = cc;
  if (bcc && bcc.length) payload.bcc = bcc;
  if (attachments && attachments.length) payload.attachments = attachments; // [{ filename, content: base64 }]
  const res = await fetch('https://api.resend.com/emails', {
    method: 'POST',
    headers: { Authorization: `Bearer ${apiKey}`, 'Content-Type': 'application/json' },
    body: JSON.stringify(payload)
  });
  if (!res.ok) {
    const err = await res.text();
    console.error('Resend error:', err);
  }
}

// ── EA Package email ──────────────────────────────────────────────────────────
function emailEAPackageHtml({ custName, projNum, rebateRows, totalRebate, totalProjectCost, customerCostShare, depositPct, depositAmt, balanceDue, stripeQuoteUrl }) {
  const firstName = (custName || 'there').trim().split(' ')[0] || 'there';
  const fmt = n => '$' + Number(n || 0).toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });

  // Full HEAR disclosure table — matches the language on the estimate
  const rebateLines = rebateRows.map(r =>
    `<tr>
      <td style="padding:5px 12px 5px 0;color:#374151;font-size:14px;">Efficiency Arizona HEAR Rebate — ${r.label}</td>
      <td style="text-align:right;color:#1a6b35;font-weight:600;font-size:14px;white-space:nowrap;">−${fmt(r.val)}</td>
    </tr>`
  ).join('');

  const hasFinancials = customerCostShare > 0;
  const disclosureTable = hasFinancials
    ? `<table width="100%" cellpadding="0" cellspacing="0" style="margin:4px 0 0;border-collapse:collapse;">
        <tr>
          <td style="padding:6px 12px 6px 0;color:#374151;font-size:14px;border-bottom:1px solid #e5e7eb;">Total project cost</td>
          <td style="text-align:right;color:#374151;font-size:14px;font-weight:600;border-bottom:1px solid #e5e7eb;white-space:nowrap;">${fmt(totalProjectCost)}</td>
        </tr>
        ${rebateLines}
        <tr style="border-top:2px solid #166534;">
          <td style="padding:8px 12px 6px 0;color:#166534;font-weight:700;font-size:14px;">Total EA/HEAR rebate</td>
          <td style="text-align:right;color:#166534;font-weight:700;font-size:14px;padding:8px 0 6px;white-space:nowrap;">−${fmt(totalRebate)}</td>
        </tr>
        <tr style="background:#f0fdf4;">
          <td style="padding:8px 12px;color:#111827;font-weight:700;font-size:15px;border-radius:6px 0 0 6px;">Your cost-share total</td>
          <td style="text-align:right;color:#111827;font-weight:700;font-size:15px;padding:8px 0 8px 12px;border-radius:0 6px 6px 0;white-space:nowrap;">${fmt(customerCostShare)}</td>
        </tr>
        <tr>
          <td style="padding:6px 12px 4px 0;color:#374151;font-size:13px;">Deposit due to schedule (${depositPct}%)</td>
          <td style="text-align:right;color:#374151;font-size:13px;font-weight:600;white-space:nowrap;">${fmt(depositAmt)}</td>
        </tr>
        <tr>
          <td style="padding:4px 12px 6px 0;color:#374151;font-size:13px;">Balance due on completion</td>
          <td style="text-align:right;color:#374151;font-size:13px;font-weight:600;white-space:nowrap;">${fmt(balanceDue)}</td>
        </tr>
      </table>`
    : `<p style="margin:8px 0 0;font-size:13px;color:#6b7280;">Review your estimate for the full financial breakdown.</p>`;

  const estimateBtn = stripeQuoteUrl
    ? `<div style="text-align:center;margin:24px 0;">
        <a href="${stripeQuoteUrl}" style="display:inline-block;background:#c81f25;color:#ffffff;text-decoration:none;padding:13px 28px;border-radius:8px;font-weight:700;font-size:15px;">View &amp; Approve Your Estimate →</a>
       </div>`
    : '';

  const body = `
<p style="margin:0 0 18px;font-size:16px;color:#111827;">Hi ${firstName},</p>
<p style="margin:0 0 20px;font-size:15px;color:#374151;line-height:1.6;">
  Your Efficiency Arizona HEAR Program project has been approved and we're excited to move forward! Your complete project package is below — please review the financial summary and follow the signing instructions at the bottom.
</p>

<div style="background:#f0fdf4;border:1px solid #86efac;border-radius:10px;padding:20px 24px;margin:0 0 8px;">
  <div style="font-size:10px;font-weight:700;text-transform:uppercase;letter-spacing:1.2px;color:#166534;margin-bottom:4px;">Efficiency Arizona HEAR Program Disclosure</div>
  ${projNum ? `<div style="font-size:12px;color:#6b7280;margin-bottom:14px;">EA Project #${projNum}</div>` : '<div style="margin-bottom:14px;"></div>'}
  ${disclosureTable}
  <p style="margin:12px 0 0;font-size:12px;color:#6b7280;line-height:1.5;">
    The EA/HEAR rebate is applied on your behalf — you pay only your cost-share portion. The deposit is due when you schedule your installation; the balance is due upon completion.
  </p>
</div>

${estimateBtn}

<div style="border-top:1px solid #e5e7eb;padding-top:22px;margin-top:8px;">
  <p style="margin:0 0 10px;font-size:15px;font-weight:700;color:#111827;">Sign Your Customer Scope of Work</p>
  <p style="margin:0 0 14px;font-size:14px;color:#374151;line-height:1.6;">
    The <strong>Customer Scope of Work</strong> is attached to this email. This document from Efficiency Arizona must be signed before we can schedule your installation.
  </p>
  <table width="100%" cellpadding="0" cellspacing="0" style="margin:0 0 16px;">
    <tr><td style="padding:5px 0;font-size:14px;color:#374151;"><strong style="color:#c81f25;">1.</strong>&nbsp; Print the attached Customer Scope of Work</td></tr>
    <tr><td style="padding:5px 0;font-size:14px;color:#374151;"><strong style="color:#c81f25;">2.</strong>&nbsp; Review and sign the document</td></tr>
    <tr><td style="padding:5px 0;font-size:14px;color:#374151;"><strong style="color:#c81f25;">3.</strong>&nbsp; Take a clear photo or scan of the signed pages</td></tr>
    <tr><td style="padding:5px 0;font-size:14px;color:#374151;"><strong style="color:#c81f25;">4.</strong>&nbsp; Email the signed document to <a href="mailto:service@cjbcomfort.com" style="color:#c81f25;font-weight:600;">service@cjbcomfort.com</a></td></tr>
  </table>
  <p style="margin:0;font-size:14px;color:#374151;line-height:1.6;">
    Once we receive your signed Scope of Work, we will contact you to schedule your installation.
  </p>
</div>

<p style="margin:24px 0 0;font-size:14px;color:#374151;line-height:1.6;">
  Questions? Reply to this email or call us at <a href="tel:4806048622" style="color:#c81f25;font-weight:600;">(480) 604-8622</a>.
</p>
<p style="margin:10px 0 0;font-size:14px;color:#374151;">Thank you for choosing CJB Comfort!</p>`;
  return emailBase({ preheader: `Your EA project package is ready — full cost breakdown and Scope of Work inside`, body });
}

// ── Communication log — fire-and-forget, never blocks main flow ───────────────
function logCommunication(env, { type, trigger, sentTo, subject, customerId, workOrderId, status = 'Sent' }) {
  const promise = (async () => {
    try {
      const now     = new Date().toISOString();
      const logName = `${type} · ${trigger} · ${sentTo || ''} · ${now.substring(0, 10)}`;
      const fields  = {
        'Log Name': logName,
        'Type':     type,
        'Trigger':  trigger,
        'Sent To':  Array.isArray(sentTo) ? (sentTo[0] || '') : (sentTo || ''),
        'Subject':  subject || '',
        'Status':   status,
        'Sent At':  now,
      };
      if (customerId)  fields['Customer']   = [customerId];
      if (workOrderId) fields['Work Order'] = [workOrderId];
      await airtablePost('Communication Log', fields);
    } catch (e) {
      console.error('logCommunication failed:', e.message);
    }
  })();
  // Register with ctx.waitUntil() so Cloudflare keeps the worker alive
  // long enough to complete the Airtable write, even after the response is sent.
  if (_ctx) _ctx.waitUntil(promise);
  return promise;
}

function emailEstimateHtml({ customerName, approveUrl, description, lineItems, total }) {
  const itemRows = lineItems.length ? lineItems.map(li =>
    `<tr>
      <td style="padding:10px 0;font-size:15px;border-bottom:1px solid #f3f4f6;">${li.name}</td>
      <td style="padding:10px 0;font-size:15px;border-bottom:1px solid #f3f4f6;text-align:right;font-weight:600;">$${(li.amount||0).toFixed(2)}</td>
    </tr>`
  ).join('') : '';

  const totalRow = total > 0 ? `
    <tr>
      <td style="padding:14px 0 0;font-size:16px;font-weight:700;">Estimate Total</td>
      <td style="padding:14px 0 0;font-size:22px;font-weight:800;text-align:right;">$${total.toFixed(2)}</td>
    </tr>` : '';

  const descBlock = description ? `
    <div style="background:#f9fafb;border-radius:8px;padding:16px;margin-bottom:20px;">
      <div style="font-size:11px;font-weight:700;letter-spacing:0.8px;text-transform:uppercase;color:#6b7280;margin-bottom:8px;">Findings &amp; Recommendation</div>
      <div style="font-size:15px;color:#374151;line-height:1.55;white-space:pre-line;">${description}</div>
    </div>` : '';

  const tableBlock = (itemRows || totalRow) ? `
    <table style="width:100%;border-collapse:collapse;margin-bottom:8px;">
      <thead><tr>
        <th style="font-size:11px;font-weight:700;letter-spacing:0.5px;text-transform:uppercase;color:#6b7280;text-align:left;padding:0 0 10px;border-bottom:1px solid #e5e7eb;">Item</th>
        <th style="font-size:11px;font-weight:700;letter-spacing:0.5px;text-transform:uppercase;color:#6b7280;text-align:right;padding:0 0 10px;border-bottom:1px solid #e5e7eb;">Price</th>
      </tr></thead>
      <tbody>${itemRows}</tbody>
      ${totalRow ? `<tfoot>${totalRow}</tfoot>` : ''}
    </table>` : '';

  return `<!DOCTYPE html><html><head><meta charset="UTF-8"></head><body style="margin:0;padding:0;background:#f3f4f6;font-family:Arial,sans-serif;">
  <div style="max-width:520px;margin:0 auto;padding:24px 16px;">
    <div style="background:#0f1729;padding:16px 20px;border-radius:10px 10px 0 0;text-align:center;">
      <span style="color:white;font-size:20px;font-weight:800;letter-spacing:1px;">CJB COMFORT</span>
    </div>
    <div style="background:white;padding:28px 24px;border-radius:0 0 10px 10px;box-shadow:0 1px 3px rgba(0,0,0,0.08);">
      <p style="font-size:17px;margin:0 0 20px;">Hi ${customerName},</p>
      <p style="font-size:15px;color:#374151;margin:0 0 24px;line-height:1.5;">Your technician has prepared an estimate for your review. Please take a moment to approve or decline.</p>
      ${descBlock}
      ${tableBlock}
      <div style="text-align:center;margin:28px 0;">
        <a href="${approveUrl}" style="display:inline-block;background:#059669;color:white;font-size:17px;font-weight:700;padding:16px 32px;border-radius:10px;text-decoration:none;">Review &amp; Respond to Estimate →</a>
      </div>
      <p style="font-size:13px;color:#6b7280;text-align:center;margin:0;">Or copy this link into your browser:<br><span style="color:#1e40af;">${approveUrl}</span></p>
      <div style="border-top:1px solid #e5e7eb;margin-top:24px;padding-top:14px;font-size:11px;color:#9ca3af;line-height:1.7;">
        Due to the instability of equipment, supply chain and commodity, raw material costs, none of which are controlled by us or our suppliers, CJB Comfort reserves the right to pass on these increases during contractual agreement. Any alteration or deviation from above specifications involving extra costs, will be executed only upon written orders, and will become an extra charge over and above the proposal. All agreements contingent upon strikes, accidents, or delays beyond our control. Owner to carry fire, tornado, and other necessary insurance at time of above work.
      </div>
    </div>
    <p style="text-align:center;font-size:12px;color:#9ca3af;margin-top:16px;">CJB Comfort · Arizona HVAC Services</p>
  </div>
</body></html>`;
}

function emailDualEstimateHtml({ customerName, repair, replace }) {
  function optionBlock({ label, description, lineItems, total, approveUrl, color }) {
    const rows = lineItems.map(li =>
      `<tr>
        <td style="padding:8px 0;font-size:14px;border-bottom:1px solid #f3f4f6;">${li.name}</td>
        <td style="padding:8px 0;font-size:14px;border-bottom:1px solid #f3f4f6;text-align:right;font-weight:600;">$${(li.amount||0).toFixed(2)}</td>
      </tr>`
    ).join('');
    const descBlock = description ? `<div style="font-size:14px;color:#374151;line-height:1.5;white-space:pre-line;margin-bottom:12px;">${description}</div>` : '';
    return `
      <div style="border:2px solid ${color};border-radius:10px;padding:20px;margin-bottom:20px;">
        <div style="font-size:12px;font-weight:700;letter-spacing:0.8px;text-transform:uppercase;color:${color};margin-bottom:10px;">${label}</div>
        ${descBlock}
        ${rows ? `<table style="width:100%;border-collapse:collapse;margin-bottom:12px;">
          <tbody>${rows}</tbody>
          <tfoot><tr>
            <td style="padding:10px 0 0;font-size:15px;font-weight:700;">Total</td>
            <td style="padding:10px 0 0;font-size:20px;font-weight:800;text-align:right;">$${total.toFixed(2)}</td>
          </tr></tfoot>
        </table>` : ''}
        <div style="text-align:center;margin-top:16px;">
          <a href="${approveUrl}" style="display:inline-block;background:${color};color:white;font-size:15px;font-weight:700;padding:13px 28px;border-radius:8px;text-decoration:none;">Review &amp; Approve ${label} →</a>
        </div>
      </div>`;
  }

  return `<!DOCTYPE html><html><head><meta charset="UTF-8"></head><body style="margin:0;padding:0;background:#f3f4f6;font-family:Arial,sans-serif;">
  <div style="max-width:540px;margin:0 auto;padding:24px 16px;">
    <div style="background:#0f1729;padding:16px 20px;border-radius:10px 10px 0 0;text-align:center;">
      <span style="color:white;font-size:20px;font-weight:800;letter-spacing:1px;">CJB COMFORT</span>
    </div>
    <div style="background:white;padding:28px 24px;border-radius:0 0 10px 10px;box-shadow:0 1px 3px rgba(0,0,0,0.08);">
      <p style="font-size:17px;margin:0 0 12px;">Hi ${customerName},</p>
      <p style="font-size:15px;color:#374151;margin:0 0 24px;line-height:1.5;">Your technician has prepared two options for your review. Please look over both and choose the one that works best for you.</p>
      ${optionBlock({ label: 'Option A — Repair', ...repair, color: '#1e40af' })}
      ${optionBlock({ label: 'Option B — Replacement', ...replace, color: '#059669' })}
      <div style="border-top:1px solid #e5e7eb;margin-top:8px;padding-top:14px;font-size:11px;color:#9ca3af;line-height:1.7;">
        Estimates are valid 30 days. If you have questions, call or text us at <strong>480-604-8622</strong>.
      </div>
    </div>
    <p style="text-align:center;font-size:12px;color:#9ca3af;margin-top:16px;">CJB Comfort · Arizona HVAC Services</p>
  </div>
</body></html>`;
}

function emailApprovalHtml({ customerName, approved }) {
  const icon    = approved ? '✅' : '👍';
  const heading = approved ? 'Estimate Approved!' : 'Response Recorded';
  const body    = approved
    ? "Thank you for approving — CJB Comfort will proceed with your repair. We'll be in touch to confirm next steps."
    : "We've noted your decision. A CJB Comfort team member will reach out to discuss your options.";

  return `<!DOCTYPE html><html><head><meta charset="UTF-8"></head><body style="margin:0;padding:0;background:#f3f4f6;font-family:Arial,sans-serif;">
  <div style="max-width:520px;margin:0 auto;padding:24px 16px;">
    <div style="background:#0f1729;padding:16px 20px;border-radius:10px 10px 0 0;text-align:center;">
      <span style="color:white;font-size:20px;font-weight:800;letter-spacing:1px;">CJB COMFORT</span>
    </div>
    <div style="background:white;padding:40px 24px;border-radius:0 0 10px 10px;box-shadow:0 1px 3px rgba(0,0,0,0.08);text-align:center;">
      <div style="font-size:56px;margin-bottom:12px;">${icon}</div>
      <h2 style="font-size:24px;font-weight:800;margin:0 0 12px;">${heading}</h2>
      <p style="font-size:15px;color:#374151;line-height:1.5;margin:0;">Hi ${customerName},<br><br>${body}</p>
    </div>
    <p style="text-align:center;font-size:12px;color:#9ca3af;margin-top:16px;">CJB Comfort · Arizona HVAC Services</p>
  </div>
</body></html>`;
}

// ── Appointment reminder cron ─────────────────────────────────────────────────
async function sendAppointmentReminders(env) {
  const now = Date.now();
  const windows = [
    { hours: 48, field: '48hr Reminder Sent' },
    { hours: 24, field: '24hr Reminder Sent'  },
  ];

  for (const { hours, field } of windows) {
    const windowStart = new Date(now + (hours - 1) * 3600000).toISOString();
    const windowEnd   = new Date(now + (hours + 1) * 3600000).toISOString();

    const formula = `AND({Status}="Scheduled",NOT({${field}}),IS_AFTER({Scheduled Date},"${windowStart}"),IS_BEFORE({Scheduled Date},"${windowEnd}"))`;
    const res = await fetch(
      `https://api.airtable.com/v0/${AIRTABLE_BASE_ID}/Work%20Orders?filterByFormula=${encodeURIComponent(formula)}`,
      { headers: { Authorization: `Bearer ${AIRTABLE_API_KEY}` } }
    );
    if (!res.ok) continue;
    const data = await res.json();

    for (const wo of (data.records || [])) {
      const f     = wo.fields;
      const emailRaw = f['Email (from Customer)'];
      const email = Array.isArray(emailRaw) ? (emailRaw[0] || '') : (emailRaw || '');
      if (!email) continue;

      const { dateStr, timeStr, endTimeStr } = formatAZDateTime(f['Scheduled Date']);
      const firstName = (Array.isArray(f['Customer Name']) ? (f['Customer Name'][0] || '') : (f['Customer Name'] || '')).split(' ')[0] || 'there';
      const isDay = hours === 24;

      const cancelUrl     = `${MANAGE_BASE_URL}?wo=${wo.id}&action=cancel`;
      const rescheduleUrl = `${MANAGE_BASE_URL}?wo=${wo.id}&action=reschedule`;

      const subject = isDay
        ? `Reminder: your CJB Comfort appointment is tomorrow — ${dateStr}`
        : `Reminder: your CJB Comfort appointment is in 2 days — ${dateStr}`;

      await sendEmail(env.RESEND_API_KEY, {
        to: email, subject,
        html: emailReminderHtml({
          firstName, dateStr, timeStr, endTimeStr, isDay,
          address: f['Service Address'] || '',
          woType:  f['Work Order Type'] || 'Service Visit',
          cancelUrl, rescheduleUrl,
        }),
      });
      logCommunication(env, {
        type:        'Email',
        trigger:     isDay ? 'Appt Reminder 24hr' : 'Appt Reminder 48hr',
        sentTo:      email,
        subject,
        workOrderId: wo.id,
      }).catch(() => {});

      // SMS reminder — 24hr only (day-before is most useful; 48hr is email-only)
      if (isDay && env.QUO_API_KEY) {
        const custPhone = Array.isArray(f['Customer Phone (lookup)']) ? f['Customer Phone (lookup)'][0] : (f['Customer Phone (lookup)'] || '');
        if (custPhone) {
          const smsReminder = `Reminder: your CJB Comfort ${f['Work Order Type'] || 'appointment'} is TOMORROW, ${dateStr} between ${timeStr}–${endTimeStr}. Questions? Call or text ${OFFICE_PHONE}. – CJB Comfort`;
          sendSms(env.QUO_API_KEY, custPhone, smsReminder)
            .then(() => logCommunication(env, { type: 'SMS', trigger: 'Appt Reminder 24hr', sentTo: custPhone, subject: '24hr reminder SMS', workOrderId: wo.id }))
            .catch(e => console.error('Reminder SMS error:', e));
        }
      }

      // Mark sent so cron doesn't re-send
      await airtablePatch('Work Orders', wo.id, { [field]: true });
    }
  }
}

// ── Invoice reminder schedule ─────────────────────────────────────────────────
// Residential (due immediately): day 3, 10, 15, 25 (warning), 30 (late fee)
// Commercial  (due in 30 days):  day 25 (pre-due), day 30 (past due), day 60 (late fee)
// Progress tracked via Invoices."Reminder Stage" text field.

const RES_STAGES = ['res-3', 'res-10', 'res-15', 'res-25']; // late fee handled separately
const COM_STAGES = ['com-pre', 'com-due'];                   // late fee handled separately

function _targetStage(daysPastDue, isCommercial) {
  if (isCommercial) {
    if (daysPastDue < -5) return null;
    if (daysPastDue < 0)  return 'com-pre';
    return 'com-due';
  }
  if (daysPastDue >= 25) return 'res-25';
  if (daysPastDue >= 15) return 'res-15';
  if (daysPastDue >= 10) return 'res-10';
  if (daysPastDue >= 3)  return 'res-3';
  return null;
}

function _stageIndex(stage, isCommercial) {
  const list = isCommercial ? COM_STAGES : RES_STAGES;
  return list.indexOf(stage); // -1 = not in list (= no notice sent yet or late-fee stage)
}

async function checkOverdueInvoices(env) {
  if (!env.RESEND_API_KEY) return;
  try {
    const today    = new Date();
    const todayStr = today.toISOString().split('T')[0];

    // Fetch all outstanding sent invoices in one pass
    // Note: no {Active} filter — Status="Sent" already excludes drafts/voids, and
    // many invoices were created before Active was set on creation, so filtering on it
    // would silently skip them all.
    const formula = `{Status}="Sent"`;
    const res = await fetch(
      `https://api.airtable.com/v0/${AIRTABLE_BASE_ID}/Invoices?filterByFormula=${encodeURIComponent(formula)}&fields[]=Due%20Date&fields[]=Customers&fields[]=Work%20Orders&fields[]=Stripe%20Invoice%20ID&fields[]=Reminder%20Stage&fields[]=Overdue%20Notice%20Sent`,
      { headers: { Authorization: `Bearer ${AIRTABLE_API_KEY}` } }
    );
    if (!res.ok) return;
    const { records = [] } = await res.json();

    const remindersSent = []; // collect for end-of-run digest

    for (const inv of records) {
      const f            = inv.fields;
      const dueDate      = f['Due Date'];
      if (!dueDate) continue;

      // Check Stripe first — if the invoice was already paid (e.g. customer paid
      // via hosted link but Airtable wasn't synced), auto-heal and skip.
      const stripeInvId = (f['Stripe Invoice ID'] || '').trim();
      if (stripeInvId && env.STRIPE_SECRET_KEY) {
        const sr = await fetch(`https://api.stripe.com/v1/invoices/${stripeInvId}`,
          { headers: { Authorization: `Bearer ${env.STRIPE_SECRET_KEY}` } }).catch(() => null);
        if (sr && sr.ok) {
          const sd = await sr.json();
          if (sd.status === 'paid') {
            // Auto-heal: sync paid status back to Airtable and skip
            await airtablePatch('Invoices', inv.id, {
              'Status':      'Paid in Full',
              'Paid Date':   sd.status_transitions?.paid_at
                               ? new Date(sd.status_transitions.paid_at * 1000).toISOString().split('T')[0]
                               : todayStr,
              'Amount Paid': (sd.amount_paid || 0) / 100,
            }).catch(() => {});
            console.log(`Auto-healed paid invoice: ${inv.id} (Stripe: ${stripeInvId})`);
            continue;
          }
          if (sd.status === 'void' || sd.status === 'uncollectible') {
            // Skip — don't send reminders for voided invoices
            console.log(`Skipping ${sd.status} Stripe invoice: ${inv.id}`);
            continue;
          }
        }
      }

      const daysPastDue  = Math.floor((today - new Date(dueDate + 'T12:00:00')) / 86400000);
      const custId       = (f['Customers'] || [])[0];
      if (!custId) continue;

      const custRec      = await airtableGetById('Customers', custId).catch(() => null);
      if (!custRec) continue;
      const isCommercial = (custRec.fields['Type'] || '').toLowerCase() === 'commercial';

      // Determine which notice stage should be active now
      const targetStage  = _targetStage(daysPastDue, isCommercial);
      if (!targetStage) continue;

      const currentStage = f['Reminder Stage'] || '';
      const currentIdx   = _stageIndex(currentStage, isCommercial);
      const targetIdx    = _stageIndex(targetStage, isCommercial);

      // Only send if we've advanced beyond the last sent stage
      if (targetIdx > currentIdx) {
        await sendReminderNotice(env, inv, custRec, targetStage, daysPastDue, todayStr, remindersSent);
      }
    }

    // Send one digest email to Bridgett summarizing everything that fired this run
    if (remindersSent.length > 0 && env.RESEND_API_KEY) {
      const rows = remindersSent.map(r =>
        `<tr>
          <td style="padding:8px 12px;border-bottom:1px solid #f3f4f6;font-size:13px;">${r.customer}</td>
          <td style="padding:8px 12px;border-bottom:1px solid #f3f4f6;font-size:13px;">${r.label}</td>
          <td style="padding:8px 12px;border-bottom:1px solid #f3f4f6;font-size:13px;text-align:right;">${r.amount ? `$${r.amount.toFixed(2)}` : '—'}</td>
          <td style="padding:8px 12px;border-bottom:1px solid #f3f4f6;font-size:13px;">${r.type}</td>
        </tr>`
      ).join('');
      await sendEmail(env.RESEND_API_KEY, {
        to: ADMIN_EMAIL, replyTo: ADMIN_EMAIL,
        subject: `📋 Invoice reminders sent today (${remindersSent.length})`,
        html: emailBase({ preheader: `${remindersSent.length} reminder${remindersSent.length > 1 ? 's' : ''} sent this hour.`, body: `
          <p style="font-size:17px;font-weight:700;color:#111827;margin:0 0 16px;">Invoice Reminders Sent</p>
          <table style="width:100%;border-collapse:collapse;">
            <thead>
              <tr style="background:#f9fafb;">
                <th style="padding:8px 12px;text-align:left;font-size:11px;font-weight:700;text-transform:uppercase;letter-spacing:1px;color:#6b7280;">Customer</th>
                <th style="padding:8px 12px;text-align:left;font-size:11px;font-weight:700;text-transform:uppercase;letter-spacing:1px;color:#6b7280;">Stage</th>
                <th style="padding:8px 12px;text-align:right;font-size:11px;font-weight:700;text-transform:uppercase;letter-spacing:1px;color:#6b7280;">Amount</th>
                <th style="padding:8px 12px;text-align:left;font-size:11px;font-weight:700;text-transform:uppercase;letter-spacing:1px;color:#6b7280;">Type</th>
              </tr>
            </thead>
            <tbody>${rows}</tbody>
          </table>`,
        }),
      }).catch(e => console.error('Digest email error:', e));
    }
  } catch(e) {
    console.error('checkOverdueInvoices error:', e.message);
  }
}

async function sendReminderNotice(env, atInv, custRec, stage, daysPastDue, todayStr, remindersSent = []) {
  try {
    const f          = atInv.fields;
    const custEmail  = custRec.fields['Email'] || '';
    const custPhone  = custRec.fields['Phone'] || '';
    const custName   = custRec.fields['Customer Name'] || '';
    const custFirst  = custRec.fields['First Name'] || custName.split(' ')[0] || 'there';
    const custId     = (f['Customers'] || [])[0];
    if (!custEmail) return;

    // Stripe invoice details
    const stripeInvId = f['Stripe Invoice ID'] || '';
    let hostedUrl = '', amountDue = 0, invNumber = '';
    if (stripeInvId && env.STRIPE_SECRET_KEY) {
      const sr = await fetch(`https://api.stripe.com/v1/invoices/${stripeInvId}`,
        { headers: { Authorization: `Bearer ${env.STRIPE_SECRET_KEY}` } });
      if (sr.ok) {
        const sd  = await sr.json();
        hostedUrl = sd.hosted_invoice_url || '';
        amountDue = (sd.amount_due || 0) / 100;
        invNumber = sd.number || '';
      }
    }

    const dueDate  = f['Due Date'] || '';
    const dueFmt   = dueDate ? new Date(dueDate + 'T12:00:00').toLocaleDateString('en-US', { month:'long', day:'numeric', year:'numeric' }) : '';
    const amtLabel = amountDue > 0 ? ` — $${amountDue.toFixed(2)}` : '';
    const amtStr   = amountDue > 0 ? ` ($${amountDue.toFixed(2)})` : '';
    const payStr   = hostedUrl ? ` Pay here: ${hostedUrl}` : '';

    // Stage-specific messaging
    const isWarning = stage === 'res-25';
    const isPreDue  = stage === 'com-pre';
    const isPastDue = stage === 'com-due';

    let emailSubject, emailBody, smsBody, adminLabel;
    if (isPreDue) {
      emailSubject = `Reminder: your CJB Comfort invoice is due in 5 days`;
      emailBody    = `Your invoice${invNumber ? ` #${invNumber}` : ''}${amtStr} is due on ${dueFmt}. Please pay before the due date to avoid a late fee.`;
      smsBody      = `Hi ${custFirst} — a reminder that your CJB Comfort invoice${amtStr} is due on ${dueFmt}.${payStr} Questions? Call/text ${OFFICE_PHONE}. – CJB Comfort`;
      adminLabel   = `Due in 5 days`;
    } else if (isPastDue) {
      emailSubject = `Your CJB Comfort invoice is now past due`;
      emailBody    = `Your invoice${invNumber ? ` #${invNumber}` : ''}${amtStr} was due on ${dueFmt} and has not been paid. Please pay as soon as possible to avoid a late fee.`;
      smsBody      = `Hi ${custFirst} — your CJB Comfort invoice${amtStr} was due ${dueFmt} and is now past due.${payStr} Questions? Call/text ${OFFICE_PHONE}. – CJB Comfort`;
      adminLabel   = `Past due (commercial)`;
    } else if (isWarning) {
      emailSubject = `Action required: your CJB Comfort invoice is 25 days past due`;
      emailBody    = `Your invoice${invNumber ? ` #${invNumber}` : ''}${amtStr} is now 25 days past due. A 1.5% late fee will be added to your account in 5 days if payment has not been received.`;
      smsBody      = `Hi ${custFirst} — your CJB Comfort invoice${amtStr} is 25 days past due. A late fee will be added in 5 days if unpaid.${payStr} Questions? Call/text ${OFFICE_PHONE}. – CJB Comfort`;
      adminLabel   = `25 days past due — late fee warning sent`;
    } else {
      emailSubject = `Friendly reminder: your CJB Comfort invoice is past due`;
      emailBody    = `Your invoice${invNumber ? ` #${invNumber}` : ''}${amtStr} is ${daysPastDue} days past due. Please pay at your earliest convenience.`;
      smsBody      = `Hi ${custFirst} — a reminder that your CJB Comfort invoice${amtStr} is ${daysPastDue} days past due.${payStr} Questions? Call/text ${OFFICE_PHONE}. – CJB Comfort`;
      adminLabel   = `${daysPastDue} days past due`;
    }

    await sendEmail(env.RESEND_API_KEY, { to: custEmail, subject: emailSubject,
      html: emailOverdueHtml({ customerName: custFirst, invoiceNumber: invNumber, amountDue, hostedUrl, dueDate, daysOverdue: daysPastDue, bodyText: emailBody, isWarning }),
    }).catch(e => console.error('Reminder email error:', e));
    await logCommunication(env, { type: 'Email', trigger: `Reminder ${stage}`, sentTo: custEmail, subject: emailSubject, customerId: custId }).catch(() => {});

    // Create Follow-Up for Bridgett only at the final warning stage (res-25) and commercial past due
    if (isWarning || isPastDue) {
      const woIds = f['Work Orders'] || [];
      const fuFields = {
        'Title':    `⚠️ Invoice reminder sent — ${custName} (${adminLabel})`,
        'Type':     'Follow-Up',
        'Status':   'Open',
        'Due Date': new Date().toISOString(),
        'Notes':    `Invoice${invNumber ? ` #${invNumber}` : ''}${amountDue ? ` for $${amountDue.toFixed(2)}` : ''}: ${adminLabel}. Customer notified by email.`,
      };
      if (custId)   fuFields['Customer']   = [custId];
      if (woIds[0]) fuFields['Work Order'] = [woIds[0]];
      fetch(`https://api.airtable.com/v0/${AIRTABLE_BASE_ID}/Follow-Ups`, {
        method: 'POST',
        headers: { Authorization: `Bearer ${AIRTABLE_API_KEY}`, 'Content-Type': 'application/json' },
        body: JSON.stringify({ fields: fuFields }),
      }).catch(e => console.error('Reminder Follow-Up error:', e.message));
    }

    // Add to digest (no per-reminder admin email)
    remindersSent.push({ customer: custName, label: adminLabel, amount: amountDue, type: 'Reminder' });

    await airtablePatch('Invoices', atInv.id, {
      'Reminder Stage':     stage,
      'Overdue Notice Sent': todayStr,
    });
    console.log(`Reminder sent [${stage}]: ${atInv.id} → ${custEmail}`);
  } catch(e) {
    console.error('sendReminderNotice error:', e.message);
  }
}

// ── Create placeholder WOs for ALL visits in a contract period ───────────────
// fullVisits: count of full maintenance WOs (problem desc = fullDesc / Included Services)
// filterVisits: count of filter-change-only WOs (problem desc = filterDesc / Option B Details)
// Follow-up due dates are spaced evenly across a 12-month window.
async function scheduleAllContractVisits(env, contractId, { fullVisits, fullDesc, filterVisits = 0, filterDesc = '' } = {}) {
  const contract = await airtableGetById('Maintenance Contracts', contractId);
  const cf       = contract.fields;
  const custId   = (cf['Customer'] || [])[0] || null;
  const propId   = (cf['Property'] || [])[0] || null;
  const planName = cf['Plan Name'] || 'Maintenance Agreement';

  // Fall back to contract fields if caller didn't supply explicit counts
  const fv = fullVisits   ?? (cf['Visits Per Year'] || 2);
  const lv = filterVisits ?? 0;
  const fd = fullDesc     || cf['Included Services'] || '';
  const ld = filterDesc   || cf['Option B Details']  || '';

  const custRec  = custId ? await airtableGetById('Customers', custId).catch(() => null) : null;
  const custName = custRec?.fields?.['Customer Name'] || 'Customer';

  const totalVisits = fv + lv;

  const makeWO = async (label, problemDesc, visitIndex) => {
    const woName = `${custName} — ${planName} (${label})`;
    const woFields = {
      'Work Order Name':      woName,
      'Work Order Type':      'Maintenance',
      'Status':               'On Hold',
      'Active':               true,
      'Problem Description':  problemDesc,
      'Maintenance Contract': [contractId],
    };
    if (custId) woFields['Customer'] = [custId];
    if (propId) woFields['Property'] = [propId];

    const woRes = await fetch(`https://api.airtable.com/v0/${AIRTABLE_BASE_ID}/Work%20Orders`, {
      method:  'POST',
      headers: { Authorization: `Bearer ${AIRTABLE_API_KEY}`, 'Content-Type': 'application/json' },
      body:    JSON.stringify({ fields: woFields }),
    });
    const woData = await woRes.json();
    const woId = woData.id || null;

    const monthsOut = Math.round((visitIndex / totalVisits) * 12);
    const fuDue = new Date(Date.now() + Math.max(1, monthsOut) * 30 * 86400000).toISOString();
    const fuFields = {
      'Title':    `Schedule ${label} — ${custName} · ${planName}`,
      'Type':     'Follow-Up',
      'Status':   'Open',
      'Due Date': fuDue,
      'Notes':    `Contract renewed. WO: "${woName}".`,
    };
    if (custId) fuFields['Customer']   = [custId];
    if (woId)   fuFields['Work Order'] = [woId];

    await fetch(`https://api.airtable.com/v0/${AIRTABLE_BASE_ID}/Follow-Ups`, {
      method:  'POST',
      headers: { Authorization: `Bearer ${AIRTABLE_API_KEY}`, 'Content-Type': 'application/json' },
      body:    JSON.stringify({ fields: fuFields }),
    });
  };

  for (let i = 1; i <= fv; i++) {
    await makeWO(`Visit ${i} of ${fv}`, fd, i);
  }
  for (let i = 1; i <= lv; i++) {
    await makeWO(`Filter Change ${i} of ${lv}`, ld, fv + i);
  }

  console.log(`scheduleAllContractVisits: ${fv} maintenance + ${lv} filter-change WO(s) for contract ${contractId}`);
}

// ── Create first-visit Work Order + Follow-Up when a contract activates/renews ─
async function scheduleFirstContractVisit(env, contractId) {
  const contract  = await airtableGetById('Maintenance Contracts', contractId);
  const cf        = contract.fields;

  const custIds   = cf['Customer']  || [];
  const propIds   = cf['Property']  || [];
  const planName  = cf['Plan Name'] || 'Maintenance Agreement';
  const custId    = custIds[0] || null;
  const propId    = propIds[0] || null;

  // Customer name for WO/Follow-Up title
  const custRec   = custId ? await airtableGetById('Customers', custId).catch(() => null) : null;
  const custName  = custRec?.fields?.['Customer Name'] || 'Customer';

  // Due date = 2 weeks from now — prompt Bridgett to reach out and book soon
  const dueDate   = new Date(Date.now() + 14 * 86400000).toISOString();
  const woName    = `${custName} — ${planName} (Visit 1)`;

  // Create placeholder Work Order (On Hold — no scheduled date yet)
  const woFields = {
    'Work Order Name': woName,
    'Work Order Type': 'Maintenance',
    'Status':          'On Hold',
    'Active':          true,
    'Notes':           `Maintenance contract visit — contact customer to schedule. Contract: ${planName}.`,
  };
  if (custId) woFields['Customer']             = [custId];
  if (propId) woFields['Property']             = [propId];
  woFields['Maintenance Contract']             = [contractId];

  const woRes  = await fetch(`https://api.airtable.com/v0/${AIRTABLE_BASE_ID}/Work%20Orders`, {
    method:  'POST',
    headers: { Authorization: `Bearer ${AIRTABLE_API_KEY}`, 'Content-Type': 'application/json' },
    body:    JSON.stringify({ fields: woFields }),
  });
  const woData = await woRes.json();
  const woId   = woData.id || null;

  // Create Follow-Up task for Bridgett to schedule the visit
  const fuFields = {
    'Title':    `Schedule Visit 1 — ${custName} · ${planName}`,
    'Type':     'Follow-Up',
    'Status':   'Open',
    'Due Date': dueDate,
    'Notes':    `Contract activated/renewed. Reach out to schedule the first maintenance visit. Placeholder work order created: "${woName}".`,
  };
  if (custId) fuFields['Customer']   = [custId];
  if (woId)   fuFields['Work Order'] = [woId];

  await fetch(`https://api.airtable.com/v0/${AIRTABLE_BASE_ID}/Follow-Ups`, {
    method:  'POST',
    headers: { Authorization: `Bearer ${AIRTABLE_API_KEY}`, 'Content-Type': 'application/json' },
    body:    JSON.stringify({ fields: fuFields }),
  });

  console.log(`scheduleFirstContractVisit: WO + Follow-Up created for contract ${contractId}`);
}

// ── Maintenance contract renewal check (runs every cron tick, idempotent) ────
async function checkContractRenewals(env) {
  try {
    // Target window: End Date is 28–32 days from today (catches any missed ticks)
    const now        = new Date();
    const dayMs      = 86400000;
    const windowLow  = new Date(now.getTime() + 28 * dayMs).toISOString().split('T')[0];
    const windowHigh = new Date(now.getTime() + 32 * dayMs).toISOString().split('T')[0];
    const today      = now.toISOString().split('T')[0];

    // Find Active contracts expiring in the window that haven't had a renewal notice sent yet
    const formula = `AND({Status}="Active",NOT({Renewal Invoice Sent}),IS_AFTER({End Date},"${windowLow}"),IS_BEFORE({End Date},"${windowHigh}"))`;
    const res = await fetch(
      `https://api.airtable.com/v0/${AIRTABLE_BASE_ID}/Maintenance%20Contracts?filterByFormula=${encodeURIComponent(formula)}`,
      { headers: { Authorization: `Bearer ${AIRTABLE_API_KEY}` } }
    );
    if (!res.ok) { console.error('Contract renewal query failed:', await res.text()); return; }
    const data = await res.json();
    const contracts = data.records || [];

    for (const contract of contracts) {
      const cf         = contract.fields;
      const contractId = contract.id;
      const planName   = cf['Plan Name'] || 'Annual Maintenance Agreement';
      const autoRenew  = !!(cf['Auto Renew']);
      const annualVal  = cf['Annual Value'] || 0;
      const endDate    = cf['End Date'] || '';

      // Fetch customer
      const custId    = (cf['Customer'] || [])[0] || null;
      const custRec   = custId ? await airtableGetById('Customers', custId).catch(() => null) : null;
      const custEmail = custRec?.fields?.['Email'] || '';
      const custName  = custRec?.fields?.['Customer Name'] || '';
      const custFirst = custRec?.fields?.['First Name'] || custName.split(' ')[0] || 'there';

      if (autoRenew) {
        // ── Auto-renew: create and send renewal invoice ───────────────────
        if (!custEmail || !env.STRIPE_SECRET_KEY || !env.RESEND_API_KEY) {
          console.error(`Contract ${contractId}: missing email or API keys, skipping auto-renew`);
          continue;
        }

        // Find or create Stripe customer
        const srchRes  = await fetch(
          `https://api.stripe.com/v1/customers?email=${encodeURIComponent(custEmail)}&limit=1`,
          { headers: { Authorization: `Bearer ${env.STRIPE_SECRET_KEY}` } }
        );
        const srchData = await srchRes.json();
        let stripeCustId;
        if (srchData.data?.length > 0) {
          stripeCustId = srchData.data[0].id;
        } else {
          const cc = await stripePost(env.STRIPE_SECRET_KEY, '/v1/customers', { email: custEmail, name: custName });
          stripeCustId = cc.id;
        }

        // Invoice item + invoice
        await stripePost(env.STRIPE_SECRET_KEY, '/v1/invoiceitems', {
          customer:    stripeCustId,
          amount:      Math.round(annualVal * 100),
          currency:    'usd',
          description: `${planName} — Annual Renewal`,
        });

        const inv = await stripePost(env.STRIPE_SECRET_KEY, '/v1/invoices', {
          customer:                          stripeCustId,
          description:                       `${planName} — Annual Renewal`,
          'metadata[invoice_type]':          'maintenance_renewal',
          'metadata[contract_airtable_id]':  contractId,
          'collection_method':               'send_invoice',
          'days_until_due':                  '30',
        });

        await stripePost(env.STRIPE_SECRET_KEY, `/v1/invoices/${inv.id}/finalize`, {});
        const sent = await stripePost(env.STRIPE_SECRET_KEY, `/v1/invoices/${inv.id}/send`, {});

        // Email customer
        const endDateFmt = endDate
          ? new Date(endDate + 'T12:00:00').toLocaleDateString('en-US', { month: 'long', day: 'numeric', year: 'numeric' })
          : '';
        const renewSubj = `Your CJB Comfort maintenance agreement is renewing — action required`;
        await sendEmail(env.RESEND_API_KEY, {
          to:      custEmail,
          subject: renewSubj,
          html:    emailRenewalInvoiceHtml({
            customerName: custFirst,
            planName,
            annualValue:  annualVal,
            hostedUrl:    sent.hosted_invoice_url || '',
            expiresDate:  endDateFmt,
          }),
        }).catch(e => console.error('Renewal invoice email error:', e));
        logCommunication(env, {
          type:       'Email',
          trigger:    'Contract Renewal Invoice',
          sentTo:     custEmail,
          subject:    renewSubj,
          customerId: custId,
        }).catch(() => {});

        // Write Stripe Invoice ID back to contract + mark notice sent
        await airtablePatch('Maintenance Contracts', contractId, {
          'Stripe Invoice ID':    sent.id,
          'Stripe Invoice URL':   sent.hosted_invoice_url || '',
          'Renewal Invoice Sent': today,
        });

        console.log(`Contract renewal invoice sent: ${contractId} → ${custEmail}`);

      } else {
        // ── Not auto-renew: flag for Bridgett, no customer email ─────────
        const endDateFmt = endDate
          ? new Date(endDate + 'T12:00:00').toLocaleDateString('en-US', { month: 'long', day: 'numeric', year: 'numeric' })
          : endDate;

        // Create Follow-Up record
        await fetch(`https://api.airtable.com/v0/${AIRTABLE_BASE_ID}/Follow-Ups`, {
          method:  'POST',
          headers: { Authorization: `Bearer ${AIRTABLE_API_KEY}`, 'Content-Type': 'application/json' },
          body: JSON.stringify({ fields: {
            'Title':      `Contract Renewal — ${custName || 'Customer'} · ${planName}`,
            'Type':       'Follow-Up',
            'Status':     'Open',
            'Due Date':   new Date(now.getTime() + 7 * dayMs).toISOString(), // follow up within a week
            'Customer':   custId ? [custId] : undefined,
            'Notes':      `Maintenance agreement "${planName}" expires ${endDateFmt}. Auto-renew is OFF — manual renewal needed.`,
          }}),
        }).catch(e => console.error('Follow-Up create error:', e.message));

        // Notify Bridgett
        if (env.RESEND_API_KEY) {
          await sendEmail(env.RESEND_API_KEY, {
            to:      ADMIN_EMAIL,
            subject: `⚠️ Contract expiring (no auto-renew): ${custName} — ${planName}`,
            replyTo: ADMIN_EMAIL, // internal email, reply to self
            html:    emailBase({
              preheader: `${custName}'s maintenance agreement expires ${endDateFmt} — no auto-renew set.`,
              body: `
                <p style="font-size:17px;font-weight:700;color:#111827;margin:0 0 16px;">Maintenance Agreement Expiring</p>
                <div style="background:#fef3c7;border-left:4px solid #d97706;border-radius:0 8px 8px 0;padding:16px 20px;margin-bottom:20px;">
                  <div style="font-size:12px;font-weight:700;text-transform:uppercase;letter-spacing:1px;color:#d97706;margin-bottom:8px;">No Auto-Renew</div>
                  <div style="font-size:15px;font-weight:700;color:#111827;">${custName}</div>
                  <div style="font-size:14px;color:#374151;margin-top:4px;">${planName}</div>
                  <div style="font-size:13px;color:#6b7280;margin-top:4px;">Expires: ${endDateFmt}</div>
                  <div style="font-size:13px;color:#6b7280;">Annual value: $${annualVal.toFixed(2)}</div>
                </div>
                <p style="font-size:14px;color:#374151;line-height:1.6;margin:0 0 20px;">This customer's contract does not have auto-renew enabled. A follow-up has been created in Airtable. You'll need to reach out manually to offer renewal.</p>
                <div style="text-align:center;">
                  <a href="https://app.cjbcomfort.com/CJB_Admin.html" style="display:inline-block;background:#c81f25;color:white;font-size:15px;font-weight:700;padding:13px 28px;border-radius:8px;text-decoration:none;">Open Admin App →</a>
                </div>`,
            }),
          }).catch(e => console.error('Admin renewal notice error:', e));
        }

        // Mark notice sent so we don't create duplicate follow-ups
        await airtablePatch('Maintenance Contracts', contractId, {
          'Renewal Invoice Sent': today,
        });

        console.log(`Contract renewal notice sent to admin: ${contractId} (no auto-renew)`);
      }
    }
  } catch(e) {
    console.error('checkContractRenewals error:', e.message);
  }
}

function emailReminderHtml({ firstName, dateStr, timeStr, endTimeStr, address, woType, cancelUrl, rescheduleUrl, isDay }) {
  const timeLabel = isDay ? 'tomorrow' : 'in 2 days';
  const preheader = `Reminder: your CJB Comfort ${woType} is ${timeLabel} — ${dateStr}, ${timeStr}–${endTimeStr}`;
  const typeLabel = woType || 'Service Visit';

  const body = `
    <p style="font-size:18px;font-weight:700;color:#111827;margin:0 0 4px;">Hi ${firstName},</p>
    <p style="font-size:15px;color:#6b7280;margin:0 0 24px;">Just a reminder — your appointment is coming up ${timeLabel}.</p>

    <div style="background:#fef2f2;border-left:4px solid #c81f25;border-radius:0 10px 10px 0;padding:20px 22px;">
      <div style="font-size:10px;font-weight:700;letter-spacing:1.5px;text-transform:uppercase;color:#c81f25;margin-bottom:10px;">${typeLabel}</div>
      <div style="font-size:20px;font-weight:800;color:#111827;margin-bottom:6px;">${dateStr}</div>
      <div style="font-size:15px;font-weight:600;color:#374151;">Arrival window: ${timeStr}&nbsp;&ndash;&nbsp;${endTimeStr}</div>
      ${address ? `<div style="font-size:13px;color:#6b7280;margin-top:8px;">&#128205; ${address}</div>` : ''}
    </div>

    <p style="font-size:15px;color:#374151;line-height:1.65;margin:24px 0 0;">Your technician will send you a text when they&rsquo;re on the way &mdash; no need to wait by the door.</p>

    <div style="border-top:1px solid #f3f4f6;margin-top:28px;padding-top:20px;">
      <p style="font-size:13px;color:#6b7280;margin:0 0 14px;line-height:1.5;">Need to make changes? You can reschedule or cancel up to 24&nbsp;hours before your appointment.</p>
      <div>
        <a href="${rescheduleUrl}" style="display:inline-block;background:#f3f4f6;color:#374151;font-size:13px;font-weight:600;padding:10px 20px;border-radius:8px;text-decoration:none;margin-right:8px;">↩ Reschedule</a>
        <a href="${cancelUrl}"     style="display:inline-block;background:#f3f4f6;color:#374151;font-size:13px;font-weight:600;padding:10px 20px;border-radius:8px;text-decoration:none;">✕ Cancel</a>
      </div>
    </div>`;

  return emailBase({ preheader, body });
}

function emailAdminAlertHtml({ type, customerName, dateStr, timeStr, address, woType }) {
  const isCancel = type === 'cancel';
  const icon     = isCancel ? '❌' : '🔄';
  const headline = isCancel ? 'Appointment Cancelled' : 'Reschedule Requested';
  const detail   = isCancel
    ? `<strong>${customerName}</strong> has cancelled their ${woType} appointment${dateStr ? ` on <strong>${dateStr}</strong>${timeStr ? ` at ${timeStr}` : ''}` : ''}${address ? ` at ${address}` : ''}.`
    : `<strong>${customerName}</strong> has requested to reschedule their ${woType} appointment${dateStr ? ` on <strong>${dateStr}</strong>${timeStr ? ` at ${timeStr}` : ''}` : ''}${address ? ` at ${address}` : ''}. Please reach out to confirm a new time.`;

  const preheader = `${headline}: ${customerName}${dateStr ? ' — ' + dateStr : ''}`;
  const body = `
    <div style="text-align:center;font-size:48px;margin-bottom:16px;">${icon}</div>
    <p style="font-size:20px;font-weight:800;color:#111827;margin:0 0 16px;text-align:center;">${headline}</p>
    <p style="font-size:15px;color:#374151;line-height:1.65;margin:0;">${detail}</p>
    ${!isCancel ? `<p style="font-size:14px;color:#6b7280;margin:16px 0 0;">Log into the <a href="https://app.cjbcomfort.com/CJB_Admin.html" style="color:#c81f25;font-weight:600;">admin app</a> to view and reschedule this work order.</p>` : ''}`;

  return emailBase({ preheader, body });
}

// ── Invoice sent email ────────────────────────────────────────────────────────
function emailInvoiceHtml({ customerName, invoiceNumber, total, hostedUrl, dueDate }) {
  const invoiceLabel  = invoiceNumber ? `Invoice ${invoiceNumber}` : 'Your Invoice';
  const formattedTotal = typeof total === 'number' && total > 0 ? `$${total.toFixed(2)}` : '';
  const dueLine        = dueDate ? `<div style="font-size:13px;color:#6b7280;margin-top:6px;">Due: ${dueDate}</div>` : '';
  const preheader      = `Your invoice from CJB Comfort is ready${formattedTotal ? ` — ${formattedTotal}` : ''}. Tap to view and pay.`;

  const body = `
    <p style="font-size:18px;font-weight:700;color:#111827;margin:0 0 4px;">Hi ${customerName},</p>
    <p style="font-size:15px;color:#6b7280;margin:0 0 24px;">Your invoice is ready. You can view and pay securely online using the button below.</p>

    <div style="background:#fef2f2;border-left:4px solid #c81f25;border-radius:0 10px 10px 0;padding:20px 22px;margin-bottom:24px;">
      <div style="font-size:10px;font-weight:700;letter-spacing:1.5px;text-transform:uppercase;color:#c81f25;margin-bottom:10px;">${invoiceLabel}</div>
      ${formattedTotal ? `<div style="font-size:28px;font-weight:800;color:#111827;margin-bottom:4px;">${formattedTotal}</div>` : ''}
      ${dueLine}
    </div>

    <div style="text-align:center;margin:0 0 28px;">
      <a href="${hostedUrl}" style="display:inline-block;background:#c81f25;color:white;font-size:17px;font-weight:700;padding:16px 36px;border-radius:10px;text-decoration:none;">View &amp; Pay Invoice &rarr;</a>
    </div>

    <p style="font-size:13px;color:#6b7280;text-align:center;margin:0 0 6px;">We accept all major credit and debit cards.</p>
    <p style="font-size:13px;color:#6b7280;text-align:center;margin:0;">Prefer to pay by check or have questions? Call or text us at <a href="${OFFICE_PHONE_URL}" style="color:#c81f25;font-weight:600;">${OFFICE_PHONE}</a>.</p>`;

  return emailBase({ preheader, body });
}

// ── Invoice paid — thank you + Google Review ask ──────────────────────────────
function emailPaymentThankYouHtml({ customerName, amountPaid, invoiceNumber, googleReviewUrl }) {
  const amountStr  = typeof amountPaid === 'number' && amountPaid > 0 ? `$${amountPaid.toFixed(2)}` : '';
  const invoiceRef = invoiceNumber ? ` (${invoiceNumber})` : '';
  const preheader  = `Payment received${amountStr ? ` — ${amountStr}` : ''}. Thank you for choosing CJB Comfort!`;

  const body = `
    <p style="font-size:18px;font-weight:700;color:#111827;margin:0 0 4px;">Hi ${customerName},</p>
    <p style="font-size:15px;color:#6b7280;margin:0 0 24px;">We&rsquo;ve received your payment${invoiceRef}. Thank you for choosing CJB Comfort &mdash; it means a lot to us.</p>

    ${amountStr ? `
    <div style="background:#f0fdf4;border-left:4px solid #16a34a;border-radius:0 10px 10px 0;padding:20px 22px;margin-bottom:24px;">
      <div style="font-size:10px;font-weight:700;letter-spacing:1.5px;text-transform:uppercase;color:#16a34a;margin-bottom:10px;">Payment Received</div>
      <div style="font-size:28px;font-weight:800;color:#111827;">${amountStr}</div>
    </div>` : ''}

    <p style="font-size:15px;color:#374151;line-height:1.65;margin:0 0 24px;">If you have any questions about your service or notice anything we can help with, don&rsquo;t hesitate to reach out &mdash; we&rsquo;re always a call or text away.</p>

    <div style="background:#f9fafb;border-radius:10px;padding:24px;text-align:center;">
      <p style="font-size:15px;font-weight:700;color:#111827;margin:0 0 8px;">Happy with your service?</p>
      <p style="font-size:14px;color:#6b7280;margin:0 0 18px;line-height:1.5;">A quick Google review helps our small business more than you know. It takes less than a minute and means the world to us.</p>
      <a href="${googleReviewUrl}" style="display:inline-block;background:#111827;color:white;font-size:15px;font-weight:700;padding:13px 28px;border-radius:8px;text-decoration:none;">&#11088; Leave a Google Review</a>
    </div>`;

  return emailBase({ preheader, body });
}

// ── Deposit received confirmation ─────────────────────────────────────────────
function emailDepositReceivedHtml({ customerName, amountPaid, invoiceNumber }) {
  const amountStr  = typeof amountPaid === 'number' && amountPaid > 0 ? `$${amountPaid.toFixed(2)}` : '';
  const invoiceRef = invoiceNumber ? ` (${invoiceNumber})` : '';
  const preheader  = `Deposit received${amountStr ? ` — ${amountStr}` : ''}. You're all set with CJB Comfort!`;

  const body = `
    <p style="font-size:18px;font-weight:700;color:#111827;margin:0 0 4px;">Hi ${customerName},</p>
    <p style="font-size:15px;color:#6b7280;margin:0 0 24px;">We&rsquo;ve received your deposit${invoiceRef} &mdash; thank you! Your appointment is confirmed and we look forward to seeing you.</p>

    ${amountStr ? `
    <div style="background:#eff6ff;border-left:4px solid #2563eb;border-radius:0 10px 10px 0;padding:20px 22px;margin-bottom:24px;">
      <div style="font-size:10px;font-weight:700;letter-spacing:1.5px;text-transform:uppercase;color:#2563eb;margin-bottom:10px;">Deposit Received</div>
      <div style="font-size:28px;font-weight:800;color:#111827;">${amountStr}</div>
    </div>` : ''}

    <div style="background:#f9fafb;border-radius:10px;padding:20px 22px;margin-bottom:24px;">
      <p style="font-size:13px;font-weight:700;text-transform:uppercase;letter-spacing:1px;color:#6b7280;margin:0 0 10px;">What happens next</p>
      <p style="font-size:14px;color:#374151;line-height:1.65;margin:0 0 8px;">&#10003;&nbsp; Your deposit is applied to the total cost of your service.</p>
      <p style="font-size:14px;color:#374151;line-height:1.65;margin:0 0 8px;">&#10003;&nbsp; After the work is complete, we&rsquo;ll send a final balance invoice for the remaining amount.</p>
      <p style="font-size:14px;color:#374151;line-height:1.65;margin:0;">&#10003;&nbsp; You&rsquo;ll get a reminder before your appointment.</p>
    </div>

    <p style="font-size:13px;color:#6b7280;text-align:center;margin:0;">Questions? Call or text us anytime at <a href="${OFFICE_PHONE_URL}" style="color:#c81f25;font-weight:600;">${OFFICE_PHONE}</a>.</p>`;

  return emailBase({ preheader, body });
}

// ── Service complete, no invoice (warranty / no-charge / billed elsewhere) ────
function emailServiceCompleteHtml({ customerName, woType, address, summary }) {
  const preheader = 'Your service call is complete — no charge.';
  const body = `
    <p style="font-size:18px;font-weight:700;color:#111827;margin:0 0 4px;">Hi ${customerName},</p>
    <p style="font-size:15px;color:#6b7280;margin:0 0 24px;">Just letting you know your ${woType || 'service'} visit${address ? ` at ${address}` : ''} is complete &mdash; no charge for this one.</p>

    ${summary ? `
    <div style="background:#f9fafb;border-radius:10px;padding:20px 22px;margin-bottom:24px;">
      <p style="font-size:13px;font-weight:700;text-transform:uppercase;letter-spacing:1px;color:#6b7280;margin:0 0 10px;">What we did</p>
      <p style="font-size:14px;color:#374151;line-height:1.65;margin:0;white-space:pre-line;">${summary}</p>
    </div>` : ''}

    <p style="font-size:13px;color:#6b7280;text-align:center;margin:0;">Questions? Call or text us anytime at <a href="${OFFICE_PHONE_URL}" style="color:#c81f25;font-weight:600;">${OFFICE_PHONE}</a>.</p>`;

  return emailBase({ preheader, body });
}

// ── Overdue invoice reminder (7 days past due) ────────────────────────────────
function emailOverdueHtml({ customerName, invoiceNumber, amountDue, hostedUrl, dueDate, daysOverdue, bodyText, isWarning }) {
  const amountStr  = amountDue > 0 ? `$${amountDue.toFixed(2)}` : '';
  const invoiceRef = invoiceNumber ? `Invoice ${invoiceNumber}` : 'Your Invoice';
  const dueFmt     = dueDate ? new Date(dueDate + 'T12:00:00').toLocaleDateString('en-US', { month:'long', day:'numeric', year:'numeric' }) : '';
  const accentColor = isWarning ? '#c81f25' : '#d97706';
  const bgColor     = isWarning ? '#fef2f2' : '#fef3c7';
  const statusLabel = daysOverdue < 0 ? 'Due Soon' : daysOverdue === 0 ? 'Due Today' : 'Past Due';
  const preheader   = bodyText || `Your CJB Comfort invoice${amountStr ? ` for ${amountStr}` : ''} requires your attention.`;

  const body = `
    <p style="font-size:18px;font-weight:700;color:#111827;margin:0 0 4px;">Hi ${customerName},</p>
    <p style="font-size:15px;color:#6b7280;margin:0 0 24px;">${bodyText || 'Just a friendly heads-up &mdash; we have an invoice that requires your attention. If you&rsquo;ve already taken care of it, please disregard this message!'}</p>

    <div style="background:${bgColor};border-left:4px solid ${accentColor};border-radius:0 10px 10px 0;padding:20px 22px;margin-bottom:24px;">
      <div style="font-size:10px;font-weight:700;letter-spacing:1.5px;text-transform:uppercase;color:${accentColor};margin-bottom:10px;">${invoiceRef} &mdash; ${statusLabel}</div>
      ${amountStr ? `<div style="font-size:28px;font-weight:800;color:#111827;margin-bottom:4px;">${amountStr}</div>` : ''}
      ${dueFmt && daysOverdue >= 0 ? `<div style="font-size:13px;color:#6b7280;">Was due: ${dueFmt} (${daysOverdue} day${daysOverdue === 1 ? '' : 's'} ago)</div>` : ''}
      ${dueFmt && daysOverdue < 0  ? `<div style="font-size:13px;color:#6b7280;">Due: ${dueFmt}</div>` : ''}
    </div>

    ${hostedUrl ? `
    <div style="text-align:center;margin:0 0 28px;">
      <a href="${hostedUrl}" style="display:inline-block;background:#c81f25;color:white;font-size:17px;font-weight:700;padding:16px 36px;border-radius:10px;text-decoration:none;">Pay Now &rarr;</a>
    </div>` : ''}

    <p style="font-size:14px;color:#374151;line-height:1.65;margin:0 0 12px;">If you have any questions or need to make other arrangements, don&rsquo;t hesitate to reach out &mdash; we&rsquo;re happy to help.</p>
    <p style="font-size:13px;color:#6b7280;text-align:center;margin:0;">Call or text us at <a href="${OFFICE_PHONE_URL}" style="color:#c81f25;font-weight:600;">${OFFICE_PHONE}</a>.</p>`;

  return emailBase({ preheader, body });
}

// ── Late fee notification (30 days past due) ──────────────────────────────────
// ── Renewal invoice email (sent 30 days before expiry) ───────────────────────
function emailRenewalInvoiceHtml({ customerName, planName, annualValue, hostedUrl, expiresDate }) {
  const amountStr = typeof annualValue === 'number' && annualValue > 0 ? `$${annualValue.toFixed(2)}` : '';
  const preheader = `Your CJB Comfort maintenance agreement is coming up for renewal${amountStr ? ` — ${amountStr}` : ''}. Pay to keep your coverage active.`;

  const body = `
    <p style="font-size:18px;font-weight:700;color:#111827;margin:0 0 4px;">Hi ${customerName},</p>
    <p style="font-size:15px;color:#6b7280;margin:0 0 24px;">Your maintenance agreement with CJB Comfort is coming up for renewal. Pay your renewal invoice below to keep your coverage active without any interruption.</p>

    <div style="background:#fef2f2;border-left:4px solid #c81f25;border-radius:0 10px 10px 0;padding:20px 22px;margin-bottom:24px;">
      <div style="font-size:10px;font-weight:700;letter-spacing:1.5px;text-transform:uppercase;color:#c81f25;margin-bottom:10px;">Renewal Invoice — ${planName}</div>
      ${amountStr ? `<div style="font-size:28px;font-weight:800;color:#111827;margin-bottom:4px;">${amountStr} / year</div>` : ''}
      ${expiresDate ? `<div style="font-size:13px;color:#6b7280;margin-top:4px;">Current coverage expires: ${expiresDate}</div>` : ''}
    </div>

    <div style="text-align:center;margin:0 0 28px;">
      <a href="${hostedUrl}" style="display:inline-block;background:#c81f25;color:white;font-size:17px;font-weight:700;padding:16px 36px;border-radius:10px;text-decoration:none;">Pay Renewal Invoice &rarr;</a>
    </div>

    <div style="background:#f9fafb;border-radius:10px;padding:20px 22px;margin-bottom:24px;">
      <p style="font-size:13px;font-weight:700;text-transform:uppercase;letter-spacing:1px;color:#6b7280;margin:0 0 10px;">What your agreement includes</p>
      <p style="font-size:14px;color:#374151;line-height:1.65;margin:0 0 6px;">&#10003;&nbsp; Scheduled maintenance visits to keep your system running efficiently</p>
      <p style="font-size:14px;color:#374151;line-height:1.65;margin:0 0 6px;">&#10003;&nbsp; Priority scheduling as a maintenance agreement customer</p>
      <p style="font-size:14px;color:#374151;line-height:1.65;margin:0;">&#10003;&nbsp; Discounted rates on any repairs needed throughout the year</p>
    </div>

    <p style="font-size:13px;color:#6b7280;text-align:center;margin:0;">Questions? Call or text us at <a href="${OFFICE_PHONE_URL}" style="color:#c81f25;font-weight:600;">${OFFICE_PHONE}</a>.</p>`;

  return emailBase({ preheader, body });
}

// ── Renewal proposal email: two-option Stripe Quote links ────────────────────
function emailRenewalProposalHtml({ contactFirst, planName, propertyName, endDateFmt, optionA, optionB, portalLink, customNote }) {
  const optCard = (opt, letter, color) => `
    <div style="border:2px solid ${color};border-radius:10px;padding:20px 24px;margin-bottom:20px;">
      <div style="font-size:11px;font-weight:700;text-transform:uppercase;letter-spacing:0.8px;color:${color};margin-bottom:8px;">Option ${letter}</div>
      <div style="font-size:26px;font-weight:700;color:#111;line-height:1;">
        $${Number(opt.price).toLocaleString('en-US', {minimumFractionDigits:2})}
        <span style="font-size:14px;font-weight:400;color:#6b7280;"> / year</span>
      </div>
      <div style="font-size:14px;color:#374151;margin:8px 0 18px;white-space:pre-line;">${opt.description}</div>
      <a href="${opt.url}" style="display:inline-block;background:${color};color:#fff;text-decoration:none;font-weight:600;font-size:14px;padding:11px 28px;border-radius:7px;">Accept Option ${letter} →</a>
    </div>`;

  const propLine   = propertyName ? ` for <strong>${propertyName}</strong>` : '';
  const noteSection = customNote ? `
    <div style="background:#f8fafc;border-left:3px solid #94a3b8;border-radius:0 8px 8px 0;padding:14px 18px;margin-bottom:20px;font-size:14px;color:#374151;line-height:1.6;">${customNote.replace(/\n/g,'<br>')}</div>` : '';

  const portalSection = portalLink ? `
    <div style="border-top:1px solid #e5e7eb;margin-top:28px;padding-top:20px;text-align:center;">
      <p style="font-size:13px;color:#6b7280;margin:0 0 12px;">View your service history, equipment records, and invoices anytime in your customer portal:</p>
      <a href="${portalLink}" style="display:inline-block;background:#1e40af;color:#fff;text-decoration:none;font-weight:600;font-size:14px;padding:11px 28px;border-radius:7px;">View Your Customer Portal →</a>
    </div>` : '';

  // ── DISCLAIMER ─────────────────────────────────────────────────────────────
  // Note: "alteration or deviation from above specifications" (clause 2) is
  // project-estimate language — consider softening to "changes to services
  // described above" if this ever feels out of place for a maintenance renewal.
  const disclaimer = `
    <div style="border-top:1px solid #e5e7eb;margin-top:28px;padding-top:16px;font-size:11px;color:#9ca3af;line-height:1.7;">
      Due to the instability of equipment, supply chain and commodity, raw material costs, none of which are controlled by us or our suppliers, CJB Comfort reserves the right to pass on these increases during contractual agreement. Any alteration or deviation from above specifications involving extra costs, will be executed only upon written orders, and will become an extra charge over and above the proposal. All agreements contingent upon strikes, accidents, or delays beyond our control. Owner to carry fire, tornado, and other necessary insurance at time of above work.
    </div>`;

  const preheader = `Your ${planName} is up for renewal — review your options and accept online.`;
  const body = `
    <p>Hi ${contactFirst},</p>
    ${noteSection}
    <p>Your <strong>${planName}</strong>${propLine} is coming up for renewal${endDateFmt ? ` (current term ends ${endDateFmt})` : ''}. We've prepared the option${optionB ? 's' : ''} below for your review.</p>
    <p>Click the button on your preferred option to review and accept it securely online.</p>
    ${optCard(optionA, 'A', '#1a6b35')}
    ${optionB ? optCard(optionB, 'B', '#0369a1') : ''}
    <p>Thank you for trusting CJB Comfort with your HVAC systems. We look forward to another great year of service.</p>
    ${portalSection}
    ${disclaimer}`;
  return emailBase({ preheader, body });
}

// ── Renewal confirmed email (sent when renewal invoice is paid) ───────────────
function emailRenewalConfirmedHtml({ customerName, planName, amountPaid, newStartDate, newEndDate }) {
  const amountStr = typeof amountPaid === 'number' && amountPaid > 0 ? `$${amountPaid.toFixed(2)}` : '';
  const preheader = `Your CJB Comfort maintenance agreement has been renewed through ${newEndDate}. Thank you!`;

  const body = `
    <p style="font-size:18px;font-weight:700;color:#111827;margin:0 0 4px;">Hi ${customerName},</p>
    <p style="font-size:15px;color:#6b7280;margin:0 0 24px;">Your maintenance agreement has been renewed &mdash; thank you! You&rsquo;re all set for another year of worry-free comfort.</p>

    <div style="background:#f0fdf4;border-left:4px solid #16a34a;border-radius:0 10px 10px 0;padding:20px 22px;margin-bottom:24px;">
      <div style="font-size:10px;font-weight:700;letter-spacing:1.5px;text-transform:uppercase;color:#16a34a;margin-bottom:10px;">Agreement Renewed — ${planName}</div>
      ${amountStr ? `<div style="font-size:28px;font-weight:800;color:#111827;margin-bottom:8px;">${amountStr}</div>` : ''}
      <div style="font-size:14px;color:#374151;">Coverage period: <strong>${newStartDate}</strong> &ndash; <strong>${newEndDate}</strong></div>
    </div>

    <p style="font-size:15px;color:#374151;line-height:1.65;margin:0 0 24px;">We&rsquo;ll be in touch to schedule your first maintenance visit of the new agreement year. As always, if you notice anything with your system before then, just give us a call or text &mdash; you&rsquo;re a priority customer.</p>

    <p style="font-size:13px;color:#6b7280;text-align:center;margin:0;">Questions? Call or text us at <a href="${OFFICE_PHONE_URL}" style="color:#c81f25;font-weight:600;">${OFFICE_PHONE}</a>.</p>`;

  return emailBase({ preheader, body });
}

function emailRenewalProposalAcceptedHtml({ customerName, planName, acceptedPrice, option, newStartDate, newEndDate }) {
  const amountStr = typeof acceptedPrice === 'number' && acceptedPrice > 0 ? `$${acceptedPrice.toFixed(2)}` : '';
  const preheader = `Great news — you've accepted your ${planName} renewal. Your invoice will arrive shortly.`;

  const body = `
    <p style="font-size:18px;font-weight:700;color:#111827;margin:0 0 4px;">Hi ${customerName},</p>
    <p style="font-size:15px;color:#6b7280;margin:0 0 24px;">We&rsquo;ve received your acceptance for the ${planName} renewal &mdash; thank you! Your invoice will arrive in your inbox shortly.</p>

    <div style="background:#eff6ff;border-left:4px solid #1e40af;border-radius:0 10px 10px 0;padding:20px 22px;margin-bottom:24px;">
      <div style="font-size:10px;font-weight:700;letter-spacing:1.5px;text-transform:uppercase;color:#1e40af;margin-bottom:10px;">Renewal Accepted &mdash; ${planName}</div>
      ${amountStr ? `<div style="font-size:28px;font-weight:800;color:#111827;margin-bottom:8px;">${amountStr}/yr</div>` : ''}
      ${newStartDate && newEndDate ? `<div style="font-size:14px;color:#374151;">Coverage period: <strong>${newStartDate}</strong> &ndash; <strong>${newEndDate}</strong></div>` : ''}
    </div>

    <p style="font-size:15px;color:#374151;line-height:1.65;margin:0 0 24px;">Once your invoice is paid your agreement will be fully renewed and we&rsquo;ll be in touch to schedule your visits for the new year. As always, if anything comes up with your system before then, just reach out &mdash; you&rsquo;re a priority customer.</p>

    <p style="font-size:13px;color:#6b7280;text-align:center;margin:0;">Questions? Call or text us at <a href="${OFFICE_PHONE_URL}" style="color:#c81f25;font-weight:600;">${OFFICE_PHONE}</a>.</p>`;

  return emailBase({ preheader, body });
}

// ── Resend domain health check — runs hourly, alerts at 8 AM AZ if failed ────
async function checkResendDomain(env) {
  if (!env.RESEND_API_KEY || !env.QUO_API_KEY || !env.OWNER_PHONE) return;
  try {
    // Only alert once per day — at 8 AM Arizona time
    const nowAZ = new Date(new Date().toLocaleString('en-US', { timeZone: 'America/Phoenix' }));
    if (nowAZ.getHours() !== 8) return;

    const res = await fetch('https://api.resend.com/domains', {
      headers: { 'Authorization': 'Bearer ' + env.RESEND_API_KEY }
    });
    if (!res.ok) return;
    const data = await res.json();
    const failed = (data.data || []).filter(d => d.status !== 'verified');
    if (failed.length === 0) return;

    const names = failed.map(d => d.name).join(', ');
    await sendSms(env.QUO_API_KEY, env.OWNER_PHONE,
      `CJB Comfort alert: Resend email domain FAILED for ${names}. Emails are NOT sending. Log in to resend.com/domains to fix.`
    );
  } catch(e) { /* non-fatal */ }
}

// ── Customer portal HTML template ────────────────────────────────────────────
function buildPortalHtml(token) {
  return `<!doctype html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>CJB Comfort — Service Portal</title>
<style>
*{box-sizing:border-box;margin:0;padding:0}
body{font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif;background:#f0f0f0;color:#2e2e2e;min-height:100vh}
/* ── Header ── */
header{background:#fff;border-bottom:1px solid #ddd;padding:0 24px;height:52px;display:flex;align-items:center;gap:14px;position:sticky;top:0;z-index:10}
.logo{height:32px;width:auto}
.portal-tag{margin-left:auto;font-size:11px;font-weight:700;color:#888;text-transform:uppercase;letter-spacing:1px}
/* ── Layout ── */
#loading{display:flex;flex-direction:column;align-items:center;justify-content:center;min-height:60vh;gap:14px;padding:40px 20px;text-align:center}
#error-state{display:none;flex-direction:column;align-items:center;justify-content:center;min-height:60vh;gap:14px;padding:40px 20px;text-align:center}
#portal-content{display:none}
.portal-wrap{max-width:1140px;margin:0 auto;padding:28px 20px 60px}
.portal-grid{display:grid;grid-template-columns:1fr;gap:24px}
@media(min-width:780px){
  .portal-grid{grid-template-columns:360px 1fr;align-items:start}
}
/* ── Greeting ── */
.greeting{font-size:22px;font-weight:700;color:#111;margin-bottom:2px}
.greeting-sub{font-size:14px;color:#777;margin-bottom:16px}
.pp-badge{display:none;align-items:center;gap:6px;background:#fef3c7;border:1px solid #fbbf24;color:#92400e;border-radius:8px;padding:8px 14px;font-size:13px;font-weight:700;margin-bottom:16px}
/* ── Sections ── */
.sec-block{margin-bottom:24px}
.sec-label{font-size:11px;font-weight:700;color:#aaa;letter-spacing:1.2px;text-transform:uppercase;margin-bottom:10px}
.prop-group{margin-bottom:8px}
.prop-header{font-size:12px;font-weight:700;color:#555;padding:6px 10px;background:#e4e4e4;border-radius:6px;display:flex;align-items:center;gap:6px;cursor:pointer;user-select:none}
.prop-header:hover{background:#d8d8d8}
.prop-count{font-size:11px;font-weight:400;color:#888;margin-left:4px;flex:1}
.toggle-chev{font-size:9px;color:#888;transition:transform .18s;flex-shrink:0}
.toggle-chev.open{transform:rotate(90deg)}
.prop-cards{padding-top:8px}
.sec-label-toggle{cursor:pointer;user-select:none;display:flex;align-items:center;gap:6px}
.sec-label-toggle:hover{opacity:.75}
/* ── Cards ── */
.card{background:#fff;border-radius:10px;border:1px solid #e0e0e0;padding:16px;margin-bottom:8px;transition:box-shadow .15s,border-color .15s}
.card:last-child{margin-bottom:0}
.card-click{cursor:pointer}
.card-click:hover{box-shadow:0 2px 10px rgba(0,0,0,.09);border-color:#c81f25}
.card-eyebrow{font-size:11px;font-weight:700;color:#aaa;text-transform:uppercase;letter-spacing:.6px;margin-bottom:5px}
.card-primary{font-size:16px;font-weight:700;color:#111;margin-bottom:2px}
.card-sub{font-size:13px;color:#666;margin-top:2px}
.card-problem{font-size:13px;color:#555;margin-top:8px;padding-top:8px;border-top:1px solid #f0f0f0;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.card-hint{font-size:11px;color:#bbb;margin-top:8px}
/* ── Status chips ── */
.chip{display:inline-block;font-size:11px;font-weight:700;padding:3px 9px;border-radius:99px;margin-top:10px}
.chip-blue{background:#e3f0ff;color:#1a4f8a}
.chip-green{background:#c3e6cb;color:#0d4a1f}
.chip-gray{background:#f0f0f0;color:#888}
.chip-orange{background:#fef3c7;color:#7a5500}
.chip-purple{background:#e2d9f3;color:#4a235a}
.chip-red{background:#fee2e2;color:#991b1b}
/* ── Invoice card ── */
.amount{font-size:26px;font-weight:800;color:#111;margin-bottom:2px}
.amount-sub{font-size:12px;color:#aaa;margin-bottom:4px}
/* ── Buttons ── */
.btn-row{display:flex;gap:8px;margin-top:14px;flex-wrap:wrap}
.pay-btn{display:inline-flex;align-items:center;background:#c81f25;color:#fff;border-radius:7px;padding:10px 20px;font-size:14px;font-weight:700;text-decoration:none;white-space:nowrap}
.pay-btn:hover{background:#a81920}
.view-btn{display:inline-flex;align-items:center;background:#fff;color:#2e2e2e;border-radius:7px;padding:10px 20px;font-size:14px;font-weight:700;text-decoration:none;border:1.5px solid #d1d5db;white-space:nowrap;cursor:pointer}
.view-btn:hover{background:#f5f5f5}
.est-actions{display:flex;gap:10px;margin-top:14px;flex-wrap:wrap}
/* ── Empty states ── */
.empty{padding:18px 12px;color:#bbb;font-size:13px;background:#fff;border-radius:10px;border:1px solid #e0e0e0;text-align:center}
/* ── Loading / Error ── */
.spinner{width:32px;height:32px;border:3px solid #e0e0e0;border-top-color:#c81f25;border-radius:50%;animation:spin .8s linear infinite}
@keyframes spin{to{transform:rotate(360deg)}}
.error-title{font-size:20px;font-weight:700;color:#111;margin-bottom:8px}
.error-body{font-size:14px;color:#777;line-height:1.6;margin-bottom:20px;max-width:380px}
/* ── Footer ── */
footer{text-align:center;padding:20px 16px 28px;color:#aaa;font-size:13px;border-top:1px solid #e0e0e0;background:#fff}
footer a{color:#c81f25;text-decoration:none}
footer a:hover{text-decoration:underline}
/* ── Detail panel (modal) ── */
#dr-bg{display:none;position:fixed;inset:0;background:rgba(0,0,0,.45);z-index:200;overflow-y:auto;padding:24px 16px 48px}
#dr-box{background:#fff;border-radius:14px;max-width:640px;margin:0 auto;padding:28px;position:relative}
@media(min-width:780px){#dr-bg{display:none;align-items:flex-start;justify-content:center;padding:48px 24px}}
.dr-close{position:absolute;top:16px;right:18px;background:none;border:none;font-size:22px;color:#bbb;cursor:pointer;line-height:1}
.dr-close:hover{color:#2e2e2e}
.dr-header{margin-bottom:18px;padding-right:32px}
.dr-eyebrow{font-size:11px;font-weight:700;color:#aaa;text-transform:uppercase;letter-spacing:.7px;margin-bottom:4px}
.dr-title{font-size:22px;font-weight:700;color:#111;margin-bottom:2px}
.dr-addr{font-size:13px;color:#777}
.dr-sec{margin-bottom:16px}
.dr-sec-label{font-size:11px;font-weight:700;color:#aaa;text-transform:uppercase;letter-spacing:.8px;margin-bottom:6px}
.dr-sec-text{font-size:14px;color:#374151;line-height:1.7;white-space:pre-wrap}
.dr-eq{font-size:12px;font-weight:700;color:#c81f25;margin-bottom:4px}
.dr-divider{border:none;border-top:1px solid #f0f0f0;margin:16px 0}
.dr-photos{display:flex;flex-wrap:wrap;gap:8px;margin-top:8px}
.dr-photo{display:block;width:96px;height:72px;border-radius:6px;border:1px solid #e0e0e0;overflow:hidden}
.dr-photo img{width:100%;height:100%;object-fit:cover}
#dr-spinner{text-align:center;padding:32px;color:#aaa;font-size:14px}
#dr-body{display:none}
#dr-act{margin-top:20px}
/* ── Equipment cards ── */
.eq-card{background:#fff;border-radius:10px;border:1px solid #e5e7eb;padding:16px;cursor:pointer;transition:box-shadow .15s}
.eq-card:hover{box-shadow:0 2px 10px rgba(0,0,0,.08)}
.eq-card+.eq-card{margin-top:10px}
.eq-name{font-size:15px;font-weight:700;color:#111;margin-bottom:2px}
.eq-meta{font-size:13px;color:#6b7280;margin-bottom:8px}
.eq-dates{font-size:12px;color:#9ca3af;margin-top:6px}
/* Condition chips */
.cond-chip{display:inline-block;border-radius:5px;padding:2px 9px;font-size:11px;font-weight:700;text-transform:uppercase;letter-spacing:.04em}
.cond-Excellent{background:#d1fae5;color:#065f46}
.cond-Good{background:#dbeafe;color:#1e40af}
.cond-Fair{background:#fef3c7;color:#92400e}
.cond-Poor{background:#ffedd5;color:#9a3412}
.cond-End-of-Life{background:#fee2e2;color:#991b1b}
/* Equipment spec grid in drawer */
.spec-grid{display:grid;grid-template-columns:1fr 1fr;gap:4px 20px;margin:12px 0 20px;background:#f9fafb;border-radius:8px;padding:14px}
.spec-label{font-size:11px;color:#9ca3af;text-transform:uppercase;letter-spacing:.04em;margin-bottom:1px}
.spec-value{font-size:14px;color:#111;font-weight:500;margin-bottom:8px}
.job-block{border-left:3px solid #e5e7eb;padding-left:14px;margin-bottom:18px}
.job-block-header{font-size:12px;font-weight:700;color:#6b7280;text-transform:uppercase;letter-spacing:.04em;margin-bottom:8px}
/* ── Maintenance contract card ── */
.contract-card{background:#fff;border-radius:10px;border:1px solid #e0e0e0;overflow:hidden;margin-bottom:8px}
.contract-header{background:#f0fdf4;border-bottom:1px solid #d1fae5;padding:14px 16px;display:flex;align-items:center;justify-content:space-between;gap:10px}
.contract-plan{font-size:15px;font-weight:700;color:#111}
.contract-body{padding:14px 16px}
.contract-row{display:flex;justify-content:space-between;align-items:baseline;margin-bottom:6px;gap:8px}
.contract-label{font-size:12px;color:#9ca3af;text-transform:uppercase;letter-spacing:.04em;flex-shrink:0}
.contract-val{font-size:13px;color:#374151;font-weight:600;text-align:right}
.contract-services{font-size:13px;color:#6b7280;line-height:1.55;margin-top:10px;padding-top:10px;border-top:1px solid #f0f0f0;white-space:pre-wrap}
.visits-bar{height:6px;background:#e5e7eb;border-radius:3px;margin:6px 0 2px;overflow:hidden}
.visits-fill{height:100%;background:#16a34a;border-radius:3px;transition:width .3s}
.renewal-banner{background:#fffbeb;border:1.5px solid #fcd34d;border-radius:8px;padding:14px 16px;margin-top:12px}
.renewal-banner-title{font-size:13px;font-weight:700;color:#92400e;margin-bottom:8px}
.renewal-btns{display:flex;gap:8px;flex-wrap:wrap}
.renewal-opt-btn{display:inline-flex;align-items:center;background:#1e40af;color:#fff;border-radius:7px;padding:8px 16px;font-size:13px;font-weight:700;text-decoration:none;white-space:nowrap}
.renewal-opt-btn:hover{background:#1e3a8a}
</style>
</head>
<body>
<header>
  <img src="https://pub-53ca3c753a32459a8ecc3f361afc4ab2.r2.dev/CJBComfort_2026_logo_blk.svg" class="logo" alt="CJB Comfort">
  <span class="portal-tag">Service Portal</span>
</header>

<div id="loading">
  <div class="spinner"></div>
  <div style="color:#777;font-size:14px">Loading your account…</div>
</div>

<div id="error-state">
  <div class="error-title">Link Expired or Invalid</div>
  <div class="error-body">This portal link is no longer valid. Contact CJB Comfort and we'll send you a fresh one.</div>
  <a href="tel:+14806048622" style="color:#c81f25;font-weight:700;font-size:16px">(480) 604-8622</a>
</div>

<div id="portal-content">
  <div class="portal-wrap">
    <div class="portal-grid">

      <!-- Left column: greeting + action items -->
      <div class="col-left">
        <div id="c-name" class="greeting"></div>
        <div class="greeting-sub">Your CJB Comfort account</div>
        <div id="pp-badge" class="pp-badge">⭐ Protection Plus Member</div>

        <div class="sec-block" id="sec-active">
          <div class="sec-label">Upcoming Visits</div>
          <div id="list-active"></div>
        </div>

        <div class="sec-block" id="sec-invoices">
          <div class="sec-label">Invoices Due</div>
          <div id="list-invoices"></div>
        </div>

        <div class="sec-block" id="sec-inv-history" style="display:none">
          <div class="sec-label sec-label-toggle" onclick="toggleSection('list-inv-history',this.querySelector('.toggle-chev'))">
            Payment History <span class="toggle-chev">▶</span>
          </div>
          <div id="list-inv-history" style="display:none"></div>
        </div>

        <div class="sec-block" id="sec-contracts" style="display:none">
          <div class="sec-label">Your Maintenance Agreement</div>
          <div id="list-contracts"></div>
        </div>

        <div class="sec-block" id="sec-estimates" style="display:none">
          <div class="sec-label">Estimates &amp; Recommendations</div>
          <div id="list-estimates"></div>
        </div>

        <div class="sec-block" id="sec-approved-estimates" style="display:none">
          <div class="sec-label sec-label-toggle" onclick="toggleSection('list-approved-estimates',this.querySelector('.toggle-chev'))">
            Past Estimates <span class="toggle-chev">▶</span>
          </div>
          <div id="list-approved-estimates" style="display:none"></div>
        </div>

        <div class="sec-block" id="sec-equipment" style="display:none">
          <div class="sec-label sec-label-toggle" onclick="toggleSection('list-equipment',this.querySelector('.toggle-chev'))">
            Your Equipment <span class="toggle-chev">▶</span>
          </div>
          <div id="list-equipment" style="display:none"></div>
        </div>
      </div>

      <!-- Right column: service history -->
      <div class="col-right">
        <div class="sec-block" id="sec-history">
          <div class="sec-label">Service History</div>
          <div id="list-history"></div>
        </div>
      </div>

    </div>
  </div>
</div>

<!-- Detail panel -->
<div id="dr-bg" onclick="if(event.target===this)closeDrawer()">
  <div id="dr-box">
    <button class="dr-close" onclick="closeDrawer()">✕</button>
    <div id="dr-spinner">Loading details…</div>
    <div id="dr-body">
      <div class="dr-header">
        <div class="dr-eyebrow" id="dr-eyebrow"></div>
        <div class="dr-title" id="dr-title"></div>
        <div class="dr-addr" id="dr-addr"></div>
      </div>
      <div id="dr-sections"></div>
      <div id="dr-act" class="btn-row"></div>
    </div>
  </div>
</div>

<footer>
  Questions? <a href="tel:+14806048622">(480) 604-8622</a> &nbsp;·&nbsp; <a href="mailto:service@cjbcomfort.com">service@cjbcomfort.com</a>
</footer>

<script>
const TOKEN = ${JSON.stringify(token)};

function fmtDate(d) {
  if (!d) return '—';
  try { return new Date(d).toLocaleDateString('en-US',{month:'long',day:'numeric',year:'numeric',timeZone:'America/Phoenix'}); }
  catch { return d; }
}
function money(n) { return Number(n||0).toLocaleString('en-US',{style:'currency',currency:'USD'}); }
function esc(s) { return String(s||'').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;'); }
function trunc(s,n){ return s&&s.length>n ? s.slice(0,n-1)+'…' : (s||''); }

function statusChip(st) {
  const map={'Scheduled':'chip-blue','In Progress':'chip-blue','Complete':'chip-green','Paid':'chip-green',
             'Paid in Full':'chip-green','Invoiced':'chip-purple','Overdue':'chip-orange','Cancelled':'chip-gray'};
  return \`<span class="chip \${map[st]||'chip-gray'}">\${esc(st)}</span>\`;
}
function urgencyChip(p) {
  if (!p) return '';
  const map={'Emergency':'chip-red','Urgent':'chip-orange','Routine':'chip-gray'};
  return \`<span class="chip \${map[p]||'chip-gray'}">\${esc(p)}</span>\`;
}
function payUrl(id)    { return '/api/portal/pay-invoice?id='+encodeURIComponent(id)+'&token='+encodeURIComponent(TOKEN); }
function reportUrl(id) { return '/api/portal/service-report?id='+encodeURIComponent(id)+'&token='+encodeURIComponent(TOKEN); }

let _allWOs = [];
let _invMap  = {}; // id → invoice object (unpaid + paid), used by openWO for button labels

function woCard(w) {
  const prob = w.problem ? \`<div class="card-problem" title="\${esc(w.problem)}">\${esc(trunc(w.problem,110))}</div>\` : '';
  return \`<div class="card card-click" onclick="openWO('\${esc(w.id)}')">
    <div class="card-eyebrow">\${esc(w.type||'Service Call')}</div>
    <div class="card-primary">\${fmtDate(w.date)}</div>
    \${prob}
    \${statusChip(w.status)}
    <div class="card-hint">Click for full details →</div>
  </div>\`;
}

function invCard(i) {
  const url    = payUrl(i.id);
  const hasBal = Number(i.balanceDue) > 0;
  const linked = _allWOs.find(w=>(i.woIds||[]).includes(w.id));
  const ctx    = linked
    ? \`<div class="card-sub" style="margin-bottom:10px">\${esc(linked.type||'Service')} · \${fmtDate(linked.date)}\${linked.address?' · '+esc(linked.address):''}</div>\`
    : (i.invoiceType ? \`<div class="card-sub" style="margin-bottom:10px">\${esc(i.invoiceType)}</div>\` : '');
  if (hasBal) {
    const total = (i.total && i.total!==i.balanceDue) ? \`<div class="amount-sub">Total: \${money(i.total)}</div>\` : '';
    return \`<div class="card">
      <div class="card-eyebrow">\${esc(i.status||'Invoice')} · \${fmtDate(i.date)}</div>
      \${ctx}
      <div class="amount">\${money(i.balanceDue)}</div>
      <div class="amount-sub">Balance due</div>
      \${total}
      <div class="btn-row">
        <a href="\${esc(url)}" target="_blank" rel="noopener" class="pay-btn">Pay Now — \${money(i.balanceDue)}</a>
        <a href="\${esc(url)}" target="_blank" rel="noopener" class="view-btn">View Invoice</a>
      </div>
    </div>\`;
  }
  const amtDisplay = i.amountPaid > 0 ? i.amountPaid : i.total;
  return \`<div class="card">
    <div class="card-eyebrow">\${esc(i.status||'Paid')} · \${fmtDate(i.paidDate||i.date)}</div>
    \${ctx}
    <div class="amount" style="color:#16a34a">\${money(amtDisplay)}</div>
    <div class="amount-sub">Amount paid</div>
    <div class="btn-row"><a href="\${esc(url)}" target="_blank" rel="noopener" class="view-btn" style="border-color:#16a34a;color:#16a34a;">View Receipt &rarr;</a></div>
  </div>\`;
}

function estCard(e) {
  const hasAmount  = e.totalAmount > 0;
  const amtLine    = hasAmount ? \`<div class="amount" style="font-size:20px">\${money(e.totalAmount)}</div><div class="amount-sub">Estimated cost</div>\` : '';
  const prob       = e.problem ? \`<div class="card-problem" title="\${esc(e.problem)}">\${esc(trunc(e.problem,110))}</div>\` : '';
  const dateLabel  = e.expiresDate ? 'Expires ' + fmtDate(e.expiresDate) : (e.date ? fmtDate(e.date) : '');
  const approveUrl = e.id ? 'https://app.cjbcomfort.com/approve.html?wo=' + encodeURIComponent(e.id) : '';
  const btns = approveUrl ? \`<div class="est-actions">
    <a href="\${approveUrl}" target="_blank" class="pay-btn" style="text-decoration:none">Review &amp; Approve →</a>
    <button class="view-btn" onclick="event.stopPropagation();declineEst('\${esc(e.id)}',this)">Decline</button>
  </div>\` : '';
  return \`<div class="card">
    <div class="card-eyebrow">Estimate\${dateLabel ? ' · ' + dateLabel : ''}</div>
    \${prob}
    \${amtLine}
    \${urgencyChip(e.priority)}
    \${btns}
  </div>\`;
}

function approvedEstCard(e) {
  const hasAmount = e.totalAmount > 0;
  const amtLine   = hasAmount ? \`<div class="amount" style="font-size:20px">\${money(e.totalAmount)}</div><div class="amount-sub">Approved amount</div>\` : '';
  const prob      = e.problem ? \`<div class="card-problem" title="\${esc(e.problem)}">\${esc(trunc(e.problem,110))}</div>\` : '';
  const dateLabel = e.date ? fmtDate(e.date) : '';
  const viewBtn   = e.stripeUrl
    ? \`<div class="btn-row"><a href="\${esc(e.stripeUrl)}" target="_blank" rel="noopener" class="view-btn">View Estimate →</a></div>\`
    : '';
  return \`<div class="card">
    <div class="card-eyebrow" style="color:#059669;">✓ Approved\${dateLabel ? ' · ' + dateLabel : ''}</div>
    \${prob}
    \${amtLine}
    \${viewBtn}
  </div>\`;
}

function groupByAddress(items) {
  const map=new Map();
  items.forEach(w=>{ const k=w.address||'Unknown Address'; if(!map.has(k))map.set(k,[]); map.get(k).push(w); });
  return [...map.entries()].map(([address,list])=>({address,list}));
}

function renderList(items,multi) {
  if(!multi) return items.map(woCard).join('');
  return groupByAddress(items).map(g=>{
    const n=g.list.length;
    const uid='pg-'+Math.random().toString(36).slice(2);
    return \`<div class="prop-group">
      <div class="prop-header" onclick="togglePropGroup(this)">
        📍 \${esc(g.address)}<span class="prop-count">\${n} visit\${n!==1?'s':''}</span>
        <span class="toggle-chev">▶</span>
      </div>
      <div class="prop-cards" style="display:none">\${g.list.map(woCard).join('')}</div>
    </div>\`;
  }).join('');
}

function togglePropGroup(hdr) {
  const cards = hdr.nextElementSibling;
  const chev  = hdr.querySelector('.toggle-chev');
  const open  = cards.style.display !== 'none';
  cards.style.display = open ? 'none' : 'block';
  if (chev) chev.classList.toggle('open', !open);
}

function toggleSection(listId, chev) {
  const el   = document.getElementById(listId);
  const open = el.style.display !== 'none';
  el.style.display = open ? 'none' : 'block';
  if (chev) chev.classList.toggle('open', !open);
}

// ── Detail panel ──────────────────────────────────────────────────────────
function openWO(woId) {
  document.getElementById('dr-spinner').style.display='block';
  document.getElementById('dr-body').style.display='none';
  const bg=document.getElementById('dr-bg');
  bg.style.display='block';
  document.body.style.overflow='hidden';

  fetch('/api/portal/wo-detail?id='+encodeURIComponent(woId)+'&token='+encodeURIComponent(TOKEN))
    .then(r=>r.json())
    .then(d=>{
      document.getElementById('dr-eyebrow').textContent = d.type||'Service Call';
      document.getElementById('dr-title').textContent   = fmtDate(d.date);
      document.getElementById('dr-addr').textContent    = d.address||'';

      let html='';
      if(d.problem) html+=\`<div class="dr-sec"><div class="dr-sec-label">What You Reported</div><div class="dr-sec-text">\${esc(d.problem)}</div></div>\`;

      (d.jobs||[]).forEach((j,i)=>{
        if(i>0||d.problem) html+='<hr class="dr-divider">';
        if(j.equipment) html+=\`<div class="dr-eq">🔧 \${esc(j.equipment)}</div>\`;
        if(j.diagnosis)       html+=\`<div class="dr-sec"><div class="dr-sec-label">What We Found</div><div class="dr-sec-text">\${esc(j.diagnosis)}</div></div>\`;
        if(j.workPerformed)   html+=\`<div class="dr-sec" style="margin-top:12px"><div class="dr-sec-label">Work Performed</div><div class="dr-sec-text">\${esc(j.workPerformed)}</div></div>\`;
        if(j.recommendations) html+=\`<div class="dr-sec" style="margin-top:12px"><div class="dr-sec-label">Recommendations</div><div class="dr-sec-text">\${esc(j.recommendations)}</div></div>\`;
        if(j.photos&&j.photos.length) {
          html+=\`<div class="dr-sec" style="margin-top:12px"><div class="dr-sec-label">Photos (\${j.photos.length})</div>
            <div class="dr-photos">\${j.photos.map(u=>\`<a href="\${esc(u)}" target="_blank" rel="noopener" class="dr-photo"><img src="\${esc(u)}" alt="Job photo" loading="lazy" onerror="this.parentNode.style.display='none'"></a>\`).join('')}</div></div>\`;
        }
      });

      document.getElementById('dr-sections').innerHTML=html;

      const act=document.getElementById('dr-act');
      // Cross-reference invoices by woId from client-side _invMap (more reliable than
      // the WO's Invoices linked field, which isn't always back-populated in Airtable)
      const linkedInvIds = new Set([
        ...(d.invoiceIds||[]),
        ...Object.values(_invMap).filter(i=>(i.woIds||[]).includes(d.id)).map(i=>i.id)
      ]);
      const woPaid = (d.status==='Paid'||d.status==='Paid in Full');
      const invBtns=[...linkedInvIds].map(id=>{
        const inv    = _invMap[id];
        const isVoid = inv && inv.status==='Void';
        const paid   = woPaid || (inv && (inv.status==='Paid in Full'||inv.status==='Void'||(Number(inv.balanceDue||0)===0&&Number(inv.amountPaid||0)>0)));
        const hasBal = !paid && inv && Number(inv.balanceDue||0)>0;
        if (isVoid) return '';
        if (hasBal) {
          return \`<a href="\${esc(payUrl(id))}" target="_blank" rel="noopener" class="pay-btn">Pay Invoice — \${money(inv.balanceDue)}</a>\`;
        }
        const amt = inv ? (inv.amountPaid>0?inv.amountPaid:inv.total) : 0;
        return \`<a href="\${esc(payUrl(id))}" target="_blank" rel="noopener" class="view-btn" style="\${paid?'border-color:#16a34a;color:#16a34a;':''}">\${paid?(amt?'Paid ✓ — '+money(amt)+' · View Receipt':'View &amp; Print Receipt'):'View Invoice'}</a>\`;
      }).join('');
      const rptBtn=\`<a href="\${esc(reportUrl(d.id))}" target="_blank" rel="noopener" class="view-btn">Service Report</a>\`;
      act.innerHTML = invBtns + rptBtn;

      document.getElementById('dr-spinner').style.display='none';
      document.getElementById('dr-body').style.display='block';
    })
    .catch(()=>{ document.getElementById('dr-spinner').textContent='Could not load details. Please call (480) 604-8622.'; });
}

function closeDrawer(){
  document.getElementById('dr-bg').style.display='none';
  document.body.style.overflow='';
}
document.addEventListener('keydown',e=>{ if(e.key==='Escape')closeDrawer(); });

async function declineEst(woId, btn) {
  if (!confirm('Decline this estimate? This cannot be undone.')) return;
  btn.disabled = true;
  btn.textContent = 'Declining…';
  try {
    const r = await fetch('/api/approve', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ woId, decision: 'declined' })
    });
    if (!r.ok) throw new Error('server error');
    btn.closest('.card').innerHTML = '<div style="padding:8px 0;color:#6b7280;font-size:14px">Estimate declined. We’ll be in touch if you have questions.</div>';
  } catch(err) {
    btn.disabled = false;
    btn.textContent = 'Decline';
    alert('Something went wrong. Please call us at (480) 604-8622.');
  }
}

// ── Maintenance contracts ─────────────────────────────────────────────────
function contractStatusChip(st) {
  const map = { 'Active': 'chip-green', 'Pending': 'chip-blue', 'Expired': 'chip-red' };
  return \`<span class="chip \${map[st]||'chip-gray'}" style="margin-top:0">\${esc(st)}</span>\`;
}

function contractCard(c) {
  const used   = Math.min(c.visitsUsed, c.visitsPerYear);
  const pct    = c.visitsPerYear > 0 ? Math.round((used / c.visitsPerYear) * 100) : 0;
  const visitLabel = c.visitsPerYear > 0
    ? \`\${used} of \${c.visitsPerYear} visits used this year\`
    : '';
  const visitBar = c.visitsPerYear > 0 ? \`
    <div class="visits-bar"><div class="visits-fill" style="width:\${pct}%"></div></div>
    <div style="font-size:11px;color:#9ca3af">\${visitLabel}</div>\` : '';

  const dateRange = (c.startDate || c.endDate)
    ? \`\${fmtDate(c.startDate)} &ndash; \${fmtDate(c.endDate)}\`
    : '&mdash;';

  const svcBlock = c.services
    ? \`<div class="contract-services">\${esc(c.services)}</div>\`
    : '';

  // Pending renewal proposal
  let renewalBanner = '';
  if (c.renewalSent && (c.renewalQuoteAUrl || c.renewalQuoteBUrl)) {
    const optA = c.renewalQuoteAUrl
      ? \`<a href="\${esc(c.renewalQuoteAUrl)}" target="_blank" rel="noopener" class="renewal-opt-btn">Option A\${c.optionAPrice ? ' &mdash; ' + money(c.optionAPrice) + '/yr' : ''} &rarr;</a>\`
      : '';
    const optB = c.renewalQuoteBUrl
      ? \`<a href="\${esc(c.renewalQuoteBUrl)}" target="_blank" rel="noopener" class="renewal-opt-btn" style="background:#0369a1">Option B\${c.optionBPrice ? ' &mdash; ' + money(c.optionBPrice) + '/yr' : ''} &rarr;</a>\`
      : '';
    renewalBanner = \`<div class="renewal-banner">
      <div class="renewal-banner-title">🔄 Your renewal proposal is ready — choose your option to continue coverage</div>
      <div class="renewal-btns">\${optA}\${optB}</div>
    </div>\`;
  }

  return \`<div class="contract-card">
    <div class="contract-header">
      <div>
        <div class="contract-plan">\${esc(c.planName)}</div>
        \${c.propertyName ? \`<div style="font-size:12px;color:#374151;margin-top:2px;">\${esc(c.propertyName)}</div>\` : ''}
      </div>
      \${contractStatusChip(c.status)}
    </div>
    <div class="contract-body">
      <div class="contract-row">
        <span class="contract-label">Coverage Period</span>
        <span class="contract-val">\${dateRange}</span>
      </div>
      \${visitBar}
      \${svcBlock}
      \${renewalBanner}
    </div>
  </div>\`;
}

// ── Equipment ─────────────────────────────────────────────────────────────
function renderEqList(items) {
  const groups = groupByAddress(items);
  if (groups.length <= 1) return items.map(eqCard).join('');
  return groups.map(g => {
    const n = g.list.length;
    return \`<div class="prop-group">
      <div class="prop-header" onclick="togglePropGroup(this)">
        📍 \${esc(g.address||'Unknown Location')}<span class="prop-count">\${n} unit\${n!==1?'s':''}</span>
        <span class="toggle-chev">▶</span>
      </div>
      <div class="prop-cards" style="display:none">\${g.list.map(eqCard).join('')}</div>
    </div>\`;
  }).join('');
}

function conditionChip(c) {
  if(!c) return '';
  const cls = 'cond-' + c.replace(/\s+/g,'-');
  return \`<span class="cond-chip \${esc(cls)}">\${esc(c)}</span>\`;
}

function eqCard(e) {
  const meta = [e.type, e.location].filter(Boolean).join(' · ');
  const svc  = e.lastService ? 'Last service: ' + fmtDate(e.lastService) : '';
  const nxt  = e.nextService ? 'Next due: '     + fmtDate(e.nextService) : '';
  const dates= [svc,nxt].filter(Boolean).join('&nbsp;&nbsp;·&nbsp;&nbsp;');
  return \`<div class="eq-card" onclick="openEquipment('\${esc(e.id)}')">
    <div style="display:flex;justify-content:space-between;align-items:flex-start;gap:8px">
      <div class="eq-name">\${esc(e.name)}</div>
      \${conditionChip(e.condition)}
    </div>
    \${meta?'<div class="eq-meta">'+esc(meta)+'</div>':''}
    \${dates?'<div class="eq-dates">'+dates+'</div>':''}
  </div>\`;
}

function openEquipment(eqId) {
  document.getElementById('dr-spinner').style.display='block';
  document.getElementById('dr-body').style.display='none';
  const bg=document.getElementById('dr-bg');
  bg.style.display='block';
  document.body.style.overflow='hidden';

  fetch('/api/portal/equipment-detail?id='+encodeURIComponent(eqId)+'&token='+encodeURIComponent(TOKEN))
    .then(r=>r.json())
    .then(d=>{
      document.getElementById('dr-eyebrow').textContent = d.type||'Equipment';
      document.getElementById('dr-title').textContent   = d.name||'Unit';
      const addrParts = [d.location, d.propertyName].filter(Boolean);
      document.getElementById('dr-addr').textContent    = addrParts.join(' · ');

      // Spec grid
      const specRows = [
        ['Brand',        d.brand],
        ['Model',        d.model],
        ['Serial #',     d.serial],
        ['Install Date', fmtDate(d.installDate)],
        ['Age',          d.age ? d.age+' yrs' : ''],
        ['Condition',    d.condition],
        ['Refrigerant',  d.refrigerant],
        ['Capacity',     d.capacity ? d.capacity+' Tons' : ''],
      ].filter(([,v])=>v);

      let html = '';
      if (specRows.length) {
        html += '<div class="spec-grid">' +
          specRows.map(([l,v]) => \`<div><div class="spec-label">\${esc(l)}</div><div class="spec-value">\${esc(String(v))}</div></div>\`).join('') +
        '</div>';
      }

      // Unit photos from tag scanner
      if (d.unitPhotos && d.unitPhotos.length) {
        html += \`<div class="dr-sec" style="margin-bottom:18px"><div class="dr-sec-label">Unit Photos</div>
          <div class="dr-photos">\${d.unitPhotos.map(u=>\`<a href="\${esc(u)}" target="_blank" rel="noopener" class="dr-photo"><img src="\${esc(u)}" alt="Equipment photo" loading="lazy" onerror="this.parentNode.style.display='none'"></a>\`).join('')}</div></div>\`;
      }

      // Key dates
      const svcDates = [
        d.lastService ? 'Last service: ' + fmtDate(d.lastService) : '',
        d.nextService ? 'Next due: '     + fmtDate(d.nextService) : '',
      ].filter(Boolean).join('&nbsp;&nbsp;·&nbsp;&nbsp;');
      if (svcDates) html += \`<div style="font-size:13px;color:#6b7280;margin-bottom:18px">\${svcDates}</div>\`;

      // Job history
      if (d.jobs && d.jobs.length) {
        html += '<div class="dr-sec-label" style="margin-bottom:10px">Service History for This Unit</div>';
        d.jobs.forEach((j,i) => {
          if (i > 0) html += '<hr class="dr-divider">';
          html += \`<div class="job-block">
            <div class="job-block-header">\${esc(j.type||'Service')} · \${fmtDate(j.date)}</div>\`;
          if (j.diagnosis)       html += \`<div class="dr-sec"><div class="dr-sec-label">What We Found</div><div class="dr-sec-text">\${esc(j.diagnosis)}</div></div>\`;
          if (j.workPerformed)   html += \`<div class="dr-sec" style="margin-top:10px"><div class="dr-sec-label">Work Performed</div><div class="dr-sec-text">\${esc(j.workPerformed)}</div></div>\`;
          if (j.recommendations) html += \`<div class="dr-sec" style="margin-top:10px"><div class="dr-sec-label">Recommendations</div><div class="dr-sec-text">\${esc(j.recommendations)}</div></div>\`;
          if (j.photos && j.photos.length) {
            html += \`<div class="dr-sec" style="margin-top:10px"><div class="dr-sec-label">Photos (\${j.photos.length})</div>
              <div class="dr-photos">\${j.photos.map(u=>\`<a href="\${esc(u)}" target="_blank" rel="noopener" class="dr-photo"><img src="\${esc(u)}" alt="Job photo" loading="lazy" onerror="this.parentNode.style.display='none'"></a>\`).join('')}</div></div>\`;
          }
          if (j.woId) html += \`<div style="margin-top:10px"><a href="\${esc(reportUrl(j.woId))}" target="_blank" rel="noopener" class="view-btn" style="font-size:12px;padding:7px 14px">Service Report</a></div>\`;
          html += '</div>';
        });
      } else {
        html += '<div class="empty" style="margin-top:8px">No service history recorded for this unit yet</div>';
      }

      document.getElementById('dr-sections').innerHTML=html;
      document.getElementById('dr-act').innerHTML='';
      document.getElementById('dr-spinner').style.display='none';
      document.getElementById('dr-body').style.display='block';
    })
    .catch(()=>{ document.getElementById('dr-spinner').textContent='Could not load details. Please call (480) 604-8622.'; });
}

// ── Main load ──────────────────────────────────────────────────────────────
async function load() {
  try {
    const [res, eqRes] = await Promise.all([
      fetch('/api/portal/data?token='+encodeURIComponent(TOKEN)),
      fetch('/api/portal/equipment-list?token='+encodeURIComponent(TOKEN)),
    ]);
    if(res.status===401){
      document.getElementById('loading').style.display='none';
      document.getElementById('error-state').style.display='flex';
      return;
    }
    if(!res.ok) throw new Error('Server error '+res.status);
    const d=await res.json();
    if(d.error) throw new Error(d.error);

    document.getElementById('c-name').textContent='Hello, '+(d.customer.firstName||d.customer.name||'there')+'.';
    if(d.isProtectionPlus) document.getElementById('pp-badge').style.display='flex';

    _allWOs=[...(d.activeWOs||[]),...(d.estimates||[]),...(d.history||[])];
    const allAddrs=new Set(_allWOs.map(w=>w.address).filter(Boolean));
    const multi=allAddrs.size>1;

    document.getElementById('list-active').innerHTML=d.activeWOs&&d.activeWOs.length
      ? renderList(d.activeWOs,multi)
      : '<div class="empty">No upcoming visits scheduled</div>';

    document.getElementById('list-invoices').innerHTML=d.unpaidInvoices&&d.unpaidInvoices.length
      ? d.unpaidInvoices.map(invCard).join('')
      : '<div class="empty">No outstanding invoices — you\\'re all caught up!</div>';

    if (d.invoiceHistory&&d.invoiceHistory.length) {
      document.getElementById('sec-inv-history').style.display='block';
      document.getElementById('list-inv-history').innerHTML=d.invoiceHistory.map(invCard).join('');
    }

    if (d.contracts&&d.contracts.length) {
      document.getElementById('sec-contracts').style.display='block';
      document.getElementById('list-contracts').innerHTML=d.contracts.map(contractCard).join('');
    }

    if (d.estimates&&d.estimates.length) {
      document.getElementById('sec-estimates').style.display='block';
      document.getElementById('list-estimates').innerHTML=d.estimates.map(estCard).join('');
    }
    if (d.approvedEstimates&&d.approvedEstimates.length) {
      document.getElementById('sec-approved-estimates').style.display='block';
      document.getElementById('list-approved-estimates').innerHTML=d.approvedEstimates.map(approvedEstCard).join('');
    }

    // Build in-memory invoice map for drawer button labels (paid vs unpaid)
    _invMap={};
    [...(d.unpaidInvoices||[]),...(d.invoiceHistory||[])].forEach(i=>{ _invMap[i.id]=i; });

    document.getElementById('list-history').innerHTML=d.history&&d.history.length
      ? renderList(d.history,multi)
      : '<div class="empty">No service history on record yet</div>';

    // Equipment
    if (eqRes.ok) {
      const eqData = await eqRes.json();
      if (eqData.equipment && eqData.equipment.length) {
        document.getElementById('sec-equipment').style.display='block';
        document.getElementById('list-equipment').innerHTML=renderEqList(eqData.equipment);
      }
    }

    document.getElementById('loading').style.display='none';
    document.getElementById('portal-content').style.display='block';

  } catch(e) {
    document.getElementById('loading').innerHTML=
      '<div style="color:#c81f25;font-weight:700;font-size:15px;">Could not load your account.</div>'+
      '<div style="color:#777;font-size:13px;margin-top:8px">Please call <a href="tel:+14806048622" style="color:#c81f25">(480) 604-8622</a></div>';
  }
}
load();
</script>
</body>
</html>`;
}

// ── Customer portal — magic link email ────────────────────────────────────────
function portalLinkEmailHtml({ firstName, name, portalLink }) {
  return emailBase({
    preheader: `Your CJB Comfort service portal is ready — see your account, pay invoices, and track visits.`,
    body: `
      <p style="font-size:17px;font-weight:700;color:#111827;margin:0 0 12px;">Hi ${firstName},</p>
      <p style="font-size:15px;color:#374151;margin:0 0 20px;line-height:1.6;">
        Your CJB Comfort service portal is ready. Use the button below to view your account — upcoming visits, invoices, and service history are all in one place.
      </p>
      <div style="text-align:center;margin:28px 0;">
        <a href="${portalLink}" style="display:inline-block;background:#1e40af;color:#fff;font-size:16px;font-weight:700;text-decoration:none;padding:14px 32px;border-radius:8px;">
          View My Portal
        </a>
      </div>
      <p style="font-size:13px;color:#6b7280;margin:0 0 8px;">
        This link is personal to your account — save it or bookmark it for easy access anytime. It's valid for one year.
      </p>
      <p style="font-size:13px;color:#6b7280;margin:0;">
        If you have questions, call us at <a href="tel:+14806048622" style="color:#1e40af;">(480) 604-8622</a> or reply to this email.
      </p>
    `
  });
}

// ── Utility: ArrayBuffer → base64 (chunked to avoid stack overflow) ──────────
function arrayBufferToBase64(buffer) {
  const bytes     = new Uint8Array(buffer);
  const chunkSize = 8192;
  let binary      = '';
  for (let i = 0; i < bytes.length; i += chunkSize) {
    binary += String.fromCharCode(...bytes.subarray(i, i + chunkSize));
  }
  return btoa(binary);
}
