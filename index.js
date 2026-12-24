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
  // Uses GOOGLE_APPLICATION_CREDENTIALS if set
  initializeApp({ databaseURL });
}

const db = getDatabase();
const messaging = getMessaging();
const queueRef = db.ref('fcm_queue');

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

function extractTokens(item) {
  const tokens = new Set();

  if (typeof item.token === 'string' && item.token.trim()) {
    tokens.add(item.token.trim());
  }
  if (Array.isArray(item.tokens)) {
    for (const t of item.tokens) {
      if (typeof t === 'string' && t.trim()) tokens.add(t.trim());
    }
  }
  if (item.tokens && typeof item.tokens === 'object') {
    for (const t of Object.values(item.tokens)) {
      if (typeof t === 'string' && t.trim()) tokens.add(t.trim());
    }
  }

  return Array.from(tokens);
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

  const tokens = extractTokens(item);
  if (tokens.length === 0) {
    await snapshot.ref.update({
      status: 'failed',
      error: 'No valid FCM token(s) found on queue item',
      failedAt: Date.now(),
    });
    return;
  }

  const notification = {
    title: String(item.title || 'Notification'),
    body: String(item.body || ''),
  };

  const data = {
    ...normalizeDataPayload(item.data),
    queueId: String(snapshot.key),
  };

  const message = {
    notification,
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

    // Optional: remove dead tokens if a per-student token path is provided
    if (invalidTokens.length > 0 && typeof item.studentTokensPath === 'string') {
      const updates = {};
      for (const badToken of invalidTokens) {
        updates[`${item.studentTokensPath}/${badToken}`] = null;
      }
      await db.ref().update(updates);
    }

    const finalStatus =
      response.successCount > 0
        ? 'sent'
        : 'failed';

    await snapshot.ref.update({
      status: finalStatus,
      successCount: response.successCount,
      failureCount: response.failureCount,
      errors: errors.length ? errors : null,
      processedAt: Date.now(),
    });

    console.log(
      `[${snapshot.key}] ${finalStatus} (ok=${response.successCount}, fail=${response.failureCount})`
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

// Optional lightweight HTTP listener for Render Web Service health checks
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
