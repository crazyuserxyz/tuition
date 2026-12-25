const http = require('http');
const { initializeApp, cert } = require('firebase-admin/app');
const { getDatabase } = require('firebase-admin/database');
const { getMessaging } = require('firebase-admin/messaging');

const NOTIFICATION_IMAGE_URL =
  'https://raw.githubusercontent.com/crazyuserxyz/tuition/refs/heads/main/notif.jpg';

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
  return trimmed.length >= 20 && !/\s/.test(trimmed);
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

function normalizeTargetType(item) {
  return String(
    item.targetType ??
      item.broadcastTargetType ??
      item.broadcastTo ??
      item.audience ??
      item.target ??
      '',
  )
    .trim()
    .toLowerCase()
    .replace(/[ _-]+/g, '');
}

function addIds(target, value) {
  if (!Array.isArray(value)) return;
  for (const id of value) {
    if (id != null && String(id).trim()) target.add(String(id).trim());
  }
}

async function resolveTokensFromDb(item) {
  const tokens = new Set();
  const tokenSources = new Map();

  const recordSource = (token, path) => {
    tokens.add(token);
    const existing = tokenSources.get(token) || [];
    if (!existing.includes(path)) existing.push(path);
    tokenSources.set(token, existing);
  };

  const collectAtPath = async (path) => {
    const snap = await db.ref(path).once('value');
    if (!snap.exists()) return;
    const found = new Set();
    collectTokensFromValue(snap.val(), found);
    for (const token of found) recordSource(token, path);
  };

  const type = normalizeTargetType(item);
  const teacherIds = new Set();
  const studentIds = new Set();
  const genericIds = new Set();
  const studentTargets = Array.isArray(item.studentTargets) ? item.studentTargets : [];

  addIds(teacherIds, item.teacherIds);
  addIds(teacherIds, item.teacherUids);
  addIds(studentIds, item.studentIds);
  if (item.teacherId != null && String(item.teacherId).trim()) {
    teacherIds.add(String(item.teacherId).trim());
  }
  if (item.studentId != null && String(item.studentId).trim()) {
    studentIds.add(String(item.studentId).trim());
  }

  const role = String(item.targetRole || item.recipientType || item.role || '').toLowerCase();
  const rawUserId = item.userId ?? item.recipientId ?? item.targetId;
  if (rawUserId != null && String(rawUserId).trim()) {
    const id = String(rawUserId).trim();
    if (role === 'teacher' || role === 'teachers') teacherIds.add(id);
    else if (role === 'student' || role === 'students') studentIds.add(id);
    else genericIds.add(id);
  }

  const isAll = type === 'all' || type === 'allteachers' || type === 'alltcr' || type === 'teachers';
  const isUnpaid = type === 'unpaid';
  const isChoose = type === 'choose' || type === 'specific' || type === 'selected';
  const isNotify = type === 'notify' || type === 'allusers' || type === 'allteachersandstudents';

  // Current Admin Dashboard tasks include teacherUids for ALL, UNPAID,
  // SPECIFIC, and NOTIFY. Resolve those IDs individually so each stored
  // token's source can also be cleaned up if FCM reports it as invalid.
  for (const id of teacherIds) {
    await Promise.all([
      collectAtPath(`fcm_tokens/teachers/${id}`),
      collectAtPath(`users/${id}/profile/fcmToken`),
    ]);
  }

  // Notify tasks carry studentTargets as { teacherUid, studentId } pairs.
  // Check both the global student token node and the teacher-owned student
  // record used by the app.
  for (const target of studentTargets) {
    if (!target || typeof target !== 'object') continue;
    const teacherUid = String(target.teacherUid ?? '').trim();
    const studentId = String(target.studentId ?? target.id ?? '').trim();
    if (!studentId) continue;
    const paths = [
      `fcm_tokens/students/${studentId}`,
      `users/${studentId}/profile/fcmToken`,
    ];
    if (teacherUid) {
      paths.push(`users/${teacherUid}/students/${studentId}/fcmToken`);
    }
    await Promise.all(paths.map(collectAtPath));
  }

  for (const id of studentIds) {
    await Promise.all([
      collectAtPath(`fcm_tokens/students/${id}`),
      collectAtPath(`users/${id}/profile/fcmToken`),
    ]);
  }

  for (const id of genericIds) {
    await Promise.all([
      collectAtPath(`fcm_tokens/students/${id}`),
      collectAtPath(`fcm_tokens/teachers/${id}`),
      collectAtPath(`fcm_tokens/${id}`),
      collectAtPath(`users/${id}/profile/fcmToken`),
    ]);
  }

  // For legacy ALL/NOTIFY queue items without explicit ID arrays, use the
  // aggregate token nodes. UNPAID and CHOOSE never fall back to all users.
  if ((isAll || isNotify) && teacherIds.size === 0) {
    await collectAtPath('fcm_tokens/teachers');
  }
  if (isNotify && studentTargets.length === 0 && studentIds.size === 0) {
    await collectAtPath('fcm_tokens/students');
  }

  // Backward compatibility with older audience fields.
  if (
    (item.broadcastTo === 'all_teachers' || item.audience === 'teachers') &&
    teacherIds.size === 0
  ) {
    await collectAtPath('fcm_tokens/teachers');
  }
  if (
    (item.broadcastTo === 'all_students' || item.audience === 'students') &&
    studentTargets.length === 0 &&
    studentIds.size === 0
  ) {
    await collectAtPath('fcm_tokens/students');
  }

  // Keep these explicit checks so target intent is clear and prevents a
  // malformed UNPAID/CHOOSE item from accidentally expanding to all users.
  if ((isUnpaid || isChoose) && teacherIds.size === 0 && studentIds.size === 0 && studentTargets.length === 0) {
    console.warn(`Queue item has targetType "${type}" but contains no recipient IDs.`);
  }

  return { tokens: Array.from(tokens), tokenSources };
}

async function writeAdminBroadcastNotifications(item) {
  if (item.source !== 'admin_broadcast') return;

  const notifData = {
    title: String(item.title || item.notification?.title || 'Tuition Notification'),
    body: String(item.body || item.notification?.body || ''),
    timestamp: Number(item.timestamp || Date.now()),
    source: 'admin_broadcast',
  };
  const replacePrevious = normalizeTargetType(item) === 'notify';

  const writeNotification = async (path) => {
    const ref = db.ref(path);
    if (!replacePrevious) {
      await ref.push().set(notifData);
      return;
    }

    const snapshot = await ref.once('value');
    const updates = {};
    snapshot.forEach((child) => {
      if (child.child('source').val() === 'admin_broadcast') {
        updates[child.key] = null;
      }
    });
    const key = ref.push().key;
    if (key) {
      updates[key] = notifData;
      await ref.update(updates);
    }
  };

  const writes = [];
  for (const teacherUid of uniqueIds(item.teacherUids)) {
    writes.push(writeNotification(`users/${teacherUid}/notifications`));
  }

  if (Array.isArray(item.studentTargets)) {
    for (const target of item.studentTargets) {
      if (!target || typeof target !== 'object') continue;
      const teacherUid = String(target.teacherUid || '').trim();
      const studentId = String(target.studentId || '').trim();
      if (teacherUid && studentId) {
        writes.push(
          writeNotification(`users/${teacherUid}/students/${studentId}/notifications`),
        );
      }
    }
  }

  await Promise.all(writes);
}

function uniqueIds(value) {
  if (!Array.isArray(value)) return [];
  return [...new Set(value.map((id) => String(id || '').trim()).filter(Boolean))];
}

async function claimItem(ref) {
  const result = await ref.transaction((current) => {
    if (!current || current.status !== 'pending') return current;
    return { ...current, status: 'processing' };
  });
  return result.committed && result.snapshot.val()?.status === 'processing';
}

async function processQueueItem(snapshot) {
  let item = snapshot.val();
  if (!item || item.status !== 'pending') return;

  const scheduledAt = Number(item.scheduledAt || 0);
  const waitMs = scheduledAt - Date.now();
  if (waitMs > 0) {
    await new Promise((resolve) => setTimeout(resolve, waitMs));
    const latest = await snapshot.ref.once('value');
    item = latest.val();
    if (!item || item.status !== 'pending') return;
  }

  const claimed = await claimItem(snapshot.ref);
  if (!claimed) return;

  try {
    // Persist this batch's in-app entries only when its scheduled hour arrives.
    await writeAdminBroadcastNotifications(item);

    const directTokens = extractDirectTokens(item);
    const { tokens: dbTokens, tokenSources } = await resolveTokensFromDb(item);
    const tokens = Array.from(new Set([...directTokens, ...dbTokens]));

    if (tokens.length === 0) {
      await snapshot.ref.update({ status: 'failed' });
      console.warn(`[${snapshot.key}] failed: no FCM tokens resolved`);
      return;
    }

    const notifObj = item.notification && typeof item.notification === 'object' ? item.notification : {};
    const title = String(item.title || notifObj.title || 'Tuition Fee Reminder');
    const body = String(item.body || notifObj.body || '');

    const message = {
      notification: {
        title,
        body,
        image: NOTIFICATION_IMAGE_URL,
      },
      android: {
        priority: 'high',
        notification: {
          sound: 'default',
          imageUrl: NOTIFICATION_IMAGE_URL,
        },
      },
    };

    // FCM multicast requests accept at most 500 registration tokens.
    // Send larger broadcast audiences in batches while keeping one queue task.
    const sendResults = [];
    let successCount = 0;
    let failureCount = 0;
    for (let offset = 0; offset < tokens.length; offset += 500) {
      const batchTokens = tokens.slice(offset, offset + 500);
      const batchResponse = await messaging.sendEachForMulticast({
        tokens: batchTokens,
        ...message,
      });
      successCount += batchResponse.successCount;
      failureCount += batchResponse.failureCount;
      batchResponse.responses.forEach((res, index) => {
        sendResults.push({ res, token: batchTokens[index] });
      });
    }

    const invalidTokens = [];
    for (const { res, token } of sendResults) {
      if (!res.success) {
        const code = res.error?.code || 'unknown';
        if (
          code === 'messaging/registration-token-not-registered' ||
          code === 'messaging/invalid-registration-token'
        ) {
          invalidTokens.push(token);
        }
      }
    }

    if (invalidTokens.length > 0) {
      const updates = {};
      for (const badToken of invalidTokens) {
        const paths = tokenSources.get(badToken) || [];
        for (const basePath of paths) {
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

    const finalStatus = successCount > 0 ? 'sent' : 'failed';
    await snapshot.ref.update({ status: finalStatus });

    console.log(`[${snapshot.key}] ${finalStatus} (ok=${successCount}, fail=${failureCount})`);
  } catch (err) {
    console.error(`[${snapshot.key}] Dispatch error:`, err);
    await snapshot.ref.update({ status: 'failed' });
  }
}

queueRef
  .orderByChild('status')
  .equalTo('pending')
  .on('child_added', (snapshot) => {
    processQueueItem(snapshot).catch((err) => {
      console.error('Unhandled queue processing error:', err);
      snapshot.ref.update({ status: 'failed' }).catch((updateErr) => {
        console.error(`[${snapshot.key}] Failed to update queue status:`, updateErr);
      });
    });
  });

console.log('FCM queue worker listening on /fcm_queue (status == pending)...');

const port = process.env.PORT;
if (port) {
  http
    .createServer((req, res) => {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ status: 'ok' }));
    })
    .listen(port, () => {
      console.log(`Health server listening on port ${port}`);
    });
}
