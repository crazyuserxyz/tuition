const http = require('http');
const { initializeApp, cert } = require('firebase-admin/app');
const { getDatabase } = require('firebase-admin/database');
const { getMessaging } = require('firebase-admin/messaging');

const databaseURL = process.env.FIREBASE_DATABASE_URL;
if (!databaseURL) {
  throw new Error('Missing FIREBASE_DATABASE_URL environment variable.');
}

function getServiceAccount() {
  if (process.env.FIREBASE_SERVICE_ACCOUNT_JSON) {
    return JSON.parse(process.env.FIREBASE_SERVICE_ACCOUNT_JSON);
  }
  if (process.env.FIREBASE_SERVICE_ACCOUNT_BASE64) {
    const decoded = Buffer.from(process.env.FIREBASE_SERVICE_ACCOUNT_BASE64, 'base64').toString('utf8');
    return JSON.parse(decoded);
  }
  return null;
}

const serviceAccount = getServiceAccount();
if (serviceAccount) {
  initializeApp({
    credential: cert(serviceAccount),
    databaseURL,
  });
} else {
  initializeApp({ databaseURL });
}

const db = getDatabase();
const messaging = getMessaging();
const queueRef = db.ref('fcm_queue');

function isLikelyFcmToken(value) {
  if (typeof value !== 'string') return false;
  const trimmed = value.trim();
  // Basic sanity check; avoids treating boolean/status strings as tokens
  return trimmed.length >= 20 && !trimmed.includes(' ');
}

function collectTokensFromValue(val, outSet) {
  if (!val) return;
  if (typeof val === 'string') {
    if (isLikelyFcmToken(val)) outSet.add(val.trim());
    return;
  }
  if (Array.isArray(val)) {
    for (const entry of val) collectTokensFromValue(entry, outSet);
    return;
  }
  if (typeof val === 'object') {
    for (const [k, v] of Object.entries(val)) {
      if (typeof v === 'string' && isLikelyFcmToken(v)) {
        outSet.add(v.trim());
      } else if (v === true && isLikelyFcmToken(k)) {
        // Supports map shape: { "<fcm_token>": true }
        outSet.add(k.trim());
      } else if (v && typeof v === 'object') {
        collectTokensFromValue(v, outSet);
      }
    }
  }
}

function extractDirectTokens(item) {
  const tokens = new Set();
  collectTokensFromValue(item.token, tokens);
  collectTokensFromValue(item.tokens, tokens);
  return Array.from(tokens);
}

function encodeRtdbKey(str) {
  return String(str).replace(/[.#$[\]/]/g, '_');
}

async function resolveTokensFromDb(item) {
  const tokens = new Set();
  const tokenSources = new Map(); // token -> array of db paths

  const recordSource = (token, path) => {
    tokens.add(token);
    const existing = tokenSources.get(token) || [];
    if (!existing.includes(path)) existing.push(path);
    tokenSources.set(token, existing);
  };

  const studentIds = [];
  const teacherIds = [];
  const genericIds = [];

  if (item.studentId != null && String(item.studentId).trim()) {
    studentIds.push(String(item.studentId).trim());
  }
  if (Array.isArray(item.studentIds)) {
    for (const id of item.studentIds) {
      if (id != null && String(id).trim()) studentIds.push(String(id).trim());
    }
  }

  if (item.teacherId != null && String(item.teacherId).trim()) {
    teacherIds.push(String(item.teacherId).trim());
  }
  if (Array.isArray(item.teacherIds)) {
    for (const id of item.teacherIds) {
      if (id != null && String(id).trim()) teacherIds.push(String(id).trim());
    }
  }

  const role = String(item.targetRole || item.recipientType || item.role || '').toLowerCase();
  const rawUserId = item.userId ?? item.recipientId ?? item.targetId;
  if (rawUserId != null && String(rawUserId).trim()) {
    const id = String(rawUserId).trim();
    if (role === 'teacher' || role === 'teachers') teacherIds.push(id);
    else if (role === 'student' || role === 'students') studentIds.push(id);
    else genericIds.push(id);
  }

  const candidatePaths = [];
  for (const id of studentIds) {
    candidatePaths.push(`fcm_tokens/students/${id}`);
  }
  for (const id of teacherIds) {
    candidatePaths.push(`fcm_tokens/teachers/${id}`);
  }
  for (const id of genericIds) {
    candidatePaths.push(`fcm_tokens/students/${id}`);
    candidatePaths.push(`fcm_tokens/teachers/${id}`);
    candidatePaths.push(`fcm_tokens/${id}`);
  }

  // Optional broadcast flags (if your app explicitly sets them)
  if (item.broadcastTo === 'all_students' || item.audience === 'students') {
    candidatePaths.push('fcm_tokens/students');
  }
  if (item.broadcastTo === 'all_teachers' || item.audience === 'teachers') {
    candidatePaths.push('fcm_tokens/teachers');
  }

  const uniquePaths = Array.from(new Set(candidatePaths));

  for (const path of uniquePaths) {
    const snap = await db.ref(path).once('value');
    if (!snap.exists()) continue;

    const found = new Set();
    collectTokensFromValue(snap.val(), found);
    for (const t of found) {
      recordSource(t, path);
    }
  }

  return {
    tokens: Array.from(tokens),
    tokenSources,
  };
}

async function claimItem(ref) {
  const result = await ref.transaction((current) => {
    if (!current || current.status !== 'pending') {
      return current;
    }
    return {
      ...current,
      status: 'processing',
      processingStartedAt: Date.now(),
    };
  });
  return result.committed && result.snapshot.val()?.status === 'processing';
}

function normalizeDataPayload(rawData) {
  if (!rawData || typeof rawData !== 'object') return {};
  const normalized = {};
  for (const [k, v] of Object.entries(rawData)) {
    if (v !== undefined && v !== null) {
      normalized[String(k)] = typeof v === 'string' ? v : JSON.stringify(v);
    }
  }
  return normalized;
}

async function processQueueItem(snapshot) {
  const item = snapshot.val();
  if (!item || item.status !== 'pending') return;

  const claimed = await claimItem(snapshot.ref);
  if (!claimed) return;

  const directTokens = extractDirectTokens(item);
  const { tokens: dbTokens, tokenSources } = await resolveTokensFromDb(item);

  const tokens = Array.from(new Set([...directTokens, ...dbTokens]));

  if (tokens.length === 0) {
    await snapshot.ref.update({
      status: 'failed',
      error: 'No valid FCM token(s) found on queue item or /fcm_tokens',
      failedAt: Date.now(),
    });
    return;
  }

  const notifObj = item.notification && typeof item.notification === 'object' ? item.notification : {};
  const title = String(item.title || notifObj.title || 'Notification');
  const body = String(item.body || notifObj.body || '');

  const data = {
    ...normalizeDataPayload(item.data),
    queueId: String(snapshot.key),
    ...(item.studentId != null ? { studentId: String(item.studentId) } : {}),
    ...(item.teacherId != null ? { teacherId: String(item.teacherId) } : {}),
  };

  const message = {
    notification: { title, body },
    data,
    android: {
      priority: 'high',
      notification: {
        sound: 'default',
        channelId: item.channelId ? String(item.channelId) : 'default',
      },
    },
  };

  try {
    const response = await messaging.sendEachForMulticast({
      tokens,
      ...message,
    });

    const invalidTokens = [];
    const errors = [];

    response.responses.forEach((res, idx) => {
      if (!res.success) {
        const code = res.error?.code || 'unknown';
        errors.push({ tokenIndex: idx, code, message: res.error?.message || '' });
        if (
          code === 'messaging/registration-token-not-registered' ||
          code === 'messaging/invalid-registration-token'
        ) {
          invalidTokens.push(tokens[idx]);
        }
      }
    });

    // Clean up dead tokens from resolved /fcm_tokens paths or explicit studentTokensPath
    if (invalidTokens.length > 0) {
      const updates = {};
      for (const badToken of invalidTokens) {
        const paths = tokenSources.get(badToken) || [];
        for (const basePath of paths) {
          // If basePath points directly to a user's token string, remove it; if map, remove matching child
          const snap = await db.ref(basePath).once('value');
          const val = snap.val();
          if (typeof val === 'string' && val.trim() === badToken) {
            updates[basePath] = null;
          } else if (val && typeof val === 'object') {
            for (const [childKey, childVal] of Object.entries(val)) {
              if (childVal === badToken || (childVal === true && childKey === badToken)) {
                updates[`${basePath}/${childKey}`] = null;
              }
            }
          }
        }
        if (typeof item.studentTokensPath === 'string' && item.studentTokensPath.trim()) {
          updates[`${item.studentTokensPath.replace(/\/+$/, '')}/${encodeRtdbKey(badToken)}`] = null;
        }
      }
      if (Object.keys(updates).length > 0) {
        await db.ref().update(updates);
      }
    }

    const finalStatus = response.successCount > 0 ? 'sent' : 'failed';

    await snapshot.ref.update({
      status: finalStatus,
      resolvedTokenCount: tokens.length,
      successCount: response.successCount,
      failureCount: response.failureCount,
      errors: errors.length ? errors : null,
      processedAt: Date.now(),
    });

    console.log(
      `[${snapshot.key}] ${finalStatus} (tokens=${tokens.length}, ok=${response.successCount}, fail=${response.failureCount})`
    );
  } catch (err) {
    console.error(`[${snapshot.key}] Dispatch error:`, err);
    await snapshot.ref.update({
      status: 'failed',
      error: err?.message || String(err),
      failedAt: Date.now(),
    });
  }
}

queueRef
  .orderByChild('status')
  .equalTo('pending')
  .on('child_added', (snapshot) => {
    processQueueItem(snapshot).catch((err) => {
      console.error('Unhandled queue processing error:', err);
    });
  });

console.log('FCM queue worker listening on /fcm_queue (status == pending)...');

const port = process.env.PORT;
if (port) {
  http
    .createServer((req, res) => {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ status: 'ok', queue: 'fcm_queue' }));
    })
    .listen(port, () => {
      console.log(`Health server listening on port ${port}`);
    });
}
