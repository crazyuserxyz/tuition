const http = require('http');
const { initializeApp, cert } = require('firebase-admin/app');
const { getDatabase } = require('firebase-admin/database');
const { getMessaging } = require('firebase-admin/messaging');
const { getAuth } = require('firebase-admin/auth');

const NOTIFICATION_IMAGE_URL =
'https://raw.githubusercontent.com/crazyuserxyz/tuition/refs/heads/main/a.webp';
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
const googlePlayServiceAccount = process.env.GOOGLE_PLAY_SERVICE_ACCOUNT_JSON
  ? JSON.parse(process.env.GOOGLE_PLAY_SERVICE_ACCOUNT_JSON)
  : serviceAccount;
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
const authAdminQueueRef = db.ref('auth_admin_queue');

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

  const recipientRole = String(item.targetRole || item.recipientType || item.role || '').trim().toLowerCase();
  if (recipientRole === 'student' || recipientRole === 'students') {
    const teacherUid = String(item.teacherId || item.teacherUid || '').trim();
    const studentIds = new Set();
    addIds(studentIds, item.studentIds);
    if (item.studentId != null && String(item.studentId).trim()) {
      studentIds.add(String(item.studentId).trim());
    }
    if (teacherUid) {
      for (const studentId of studentIds) {
        await Promise.all([
          collectAtPath(`fcm_tokens/students/${teacherUid}/${studentId}`),
          collectAtPath(`users/${teacherUid}/students/${studentId}/fcmToken`),
        ]);
      }
    } else {
      console.warn('Student-targeted FCM queue item is missing its teacher UID.');
    }
    return { tokens: Array.from(tokens), tokenSources };
  }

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
      paths.push(`fcm_tokens/students/${teacherUid}/${studentId}`);
      paths.push(`users/${teacherUid}/students/${studentId}/fcmToken`);
    }
    await Promise.all(paths.map(collectAtPath));
  }

  for (const id of studentIds) {
    const teacherUid = String(item.teacherId || item.teacherUid || '').trim();
    const paths = [
      `fcm_tokens/students/${id}`,
      `users/${id}/profile/fcmToken`,
    ];
    if (teacherUid) paths.push(`fcm_tokens/students/${teacherUid}/${id}`);
    await Promise.all(paths.map(collectAtPath));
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

async function processAuthAdminQueueItem(snapshot) {
  const item = snapshot.val();
  if (!item || item.status !== 'pending') return;

  const claimed = await claimItem(snapshot.ref);
  if (!claimed) return;

  const uid = String(item.uid || '').trim();
  if (!uid) {
    await snapshot.ref.update({ status: 'failed', error: 'Missing uid.' });
    return;
  }

  try {
    if (item.action === 'sync_registration_date') {
      const userRecord = await getAuth().getUser(uid);
      const registeredAt = Date.parse(userRecord.metadata.creationTime);
      if (!Number.isFinite(registeredAt)) {
        throw new Error('Firebase Auth creation time is unavailable.');
      }
      const registrationRef = db.ref(`users/${uid}/profile/registeredAt`);
      const registrationResult = await registrationRef.transaction((current) => {
        if (Number(current) > 0) return;
        return registeredAt;
      });
      await snapshot.ref.update({
        status: 'complete',
        processedAt: Date.now(),
        registeredAt: Number(registrationResult.snapshot.val()) || registeredAt,
      });
      console.log(`[${snapshot.key}] Registration date synchronized for ${uid}`);
      return;
    }

    if (typeof item.disabled !== 'boolean') {
      await snapshot.ref.update({ status: 'failed', error: 'Missing disabled flag.' });
      return;
    }
    await getAuth().updateUser(uid, { disabled: item.disabled });
    await snapshot.ref.update({
      status: 'complete',
      processedAt: Date.now(),
    });
    console.log(`[${snapshot.key}] Firebase Auth ${item.disabled ? 'disabled' : 'enabled'} for ${uid}`);
  } catch (error) {
    console.error(`[${snapshot.key}] Firebase Auth status update failed:`, error);
    await snapshot.ref.update({
      status: 'failed',
      processedAt: Date.now(),
      error: String(error?.message || error),
    });
  }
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

    const isStudentOnlyTarget = ['student', 'students'].includes(
      String(item.targetRole || item.recipientType || item.role || '').trim().toLowerCase(),
    );
    const directTokens = isStudentOnlyTarget ? [] : extractDirectTokens(item);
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

async function enqueueAdminBroadcast(snapshot) {
  const item = snapshot.val();
  const category = String(snapshot.key || '').trim();
  const requestId = String(item?.requestId || item?.timestamp || '').trim();
  if (!item || !category || !requestId) return;

  const jobKey = encodeRtdbKey(category + '_' + requestId);
  const jobRef = db.ref('system_jobs/admin_broadcasts/' + jobKey);
  const now = Date.now();
  const claim = await jobRef.transaction((current) => {
    if (current?.requestId === requestId && current.status === 'complete') return;
    if (
      current?.requestId === requestId &&
      current.status === 'processing' &&
      now - Number(current.startedAt || 0) < 15 * 60 * 1000
    ) return;
    return { requestId, status: 'processing', startedAt: now };
  });
  if (!claim.committed) return;

  try {
    const recipients = [];
    for (const teacherUid of uniqueIds(item.teacherUids)) {
      recipients.push({ kind: 'teacher', teacherUid });
    }
    if (Array.isArray(item.studentTargets)) {
      for (const target of item.studentTargets) {
        if (!target || typeof target !== 'object') continue;
        const teacherUid = String(target.teacherUid || '').trim();
        const studentId = String(target.studentId || '').trim();
        if (teacherUid && studentId) recipients.push({ kind: 'student', teacherUid, studentId });
      }
    }

    const batches = [];
    for (let offset = 0; offset < recipients.length; offset += 10) {
      batches.push(recipients.slice(offset, offset + 10));
    }
    const title = String(item.title || '');
    const body = String(item.body || '');
    const timestamp = Number(item.timestamp || now);
    const writes = batches.map((batch, batchIndex) => {
      const taskKey = jobKey + '_batch_' + batchIndex;
      const task = {
        title,
        body,
        timestamp,
        scheduledAt: timestamp + batchIndex * 60 * 60 * 1000,
        batchIndex,
        batchCount: batches.length,
        source: 'admin_broadcast',
        status: 'pending',
        targetType: category,
        teacherUids: batch.filter((r) => r.kind === 'teacher').map((r) => r.teacherUid),
        studentTargets: batch
          .filter((r) => r.kind === 'student')
          .map((r) => ({ teacherUid: r.teacherUid, studentId: r.studentId })),
        priority: 'high',
        notification: { title, body, sound: 'default', priority: 'high' },
      };
      return queueRef.child(taskKey).set(task);
    });

    await Promise.all(writes);
    await jobRef.update({
      status: 'complete',
      processedAt: Date.now(),
      recipientCount: recipients.length,
      batchCount: batches.length,
    });
    console.log('[AdminBroadcast:' + category + ':' + requestId + '] queued ' + batches.length + ' batch(es)');
  } catch (error) {
    await jobRef.update({
      status: 'failed',
      processedAt: Date.now(),
      error: String(error?.message || error),
    });
    console.error('[AdminBroadcast:' + category + ':' + requestId + '] enqueue failed:', error);
  }
}

const adminBroadcastRef = db.ref('admin_broadcasts');
for (const eventName of ['child_added', 'child_changed']) {
  adminBroadcastRef.on(eventName, (snapshot) => {
    enqueueAdminBroadcast(snapshot).catch((error) => {
      console.error('Unhandled admin broadcast enqueue error:', error);
    });
  });
}

function attachInAppFcmDispatch(notificationRef, teacherUid, studentId = null) {
  notificationRef.on('child_added', (snapshot) => {
    const item = snapshot.val();
    if (!item || item.sendFcm !== true) return;

    const notificationKey = String(snapshot.key || '');
    const taskKey = 'inapp_' + encodeRtdbKey(
      teacherUid + '_' + (studentId == null ? 'teacher' : String(studentId)) + '_' + notificationKey,
    );
    const title = String(item.title || '');
    const body = String(item.body || '');
    const task = {
      title,
      body,
      timestamp: Number(item.timestamp || Date.now()),
      status: 'pending',
      source: String(item.source || 'in_app_notification'),
      notification: { title, body, sound: 'default', priority: 'high' },
    };
    if (studentId == null) {
      task.targetRole = 'teacher';
      task.userId = teacherUid;
    } else {
      task.targetRole = 'student';
      task.teacherId = teacherUid;
      task.studentId = String(studentId);
    }

    queueRef.child(taskKey).transaction((current) => current || task)
      .catch((error) => {
        console.error('[InAppFcm:' + taskKey + '] queue task creation failed:', error);
      });
  });
}

const classTopperRefreshTimers = new Map();

function scheduleClassTopperRefresh(teacherUid, classId) {
  const key = teacherUid + ':' + classId;
  const existing = classTopperRefreshTimers.get(key);
  if (existing) clearTimeout(existing);
  classTopperRefreshTimers.set(key, setTimeout(() => {
    classTopperRefreshTimers.delete(key);
    recomputeClassTopperSummary(teacherUid, classId).catch((error) => {
      console.error('[ClassTopper:' + key + '] summary refresh failed:', error);
    });
  }, 300));
}

const attendanceTopperRefreshTimers = new Map();
function scheduleAttendanceTopperRefresh(teacherUid, classId) {
  const key = teacherUid + ':' + classId;
  const existing = attendanceTopperRefreshTimers.get(key);
  if (existing) clearTimeout(existing);
  attendanceTopperRefreshTimers.set(key, setTimeout(() => {
    attendanceTopperRefreshTimers.delete(key);
    recomputeAttendanceTopperSummary(teacherUid, classId).catch((error) => {
      console.error('[AttendanceTopper:' + key + '] summary refresh failed:', error);
    });
  }, 300));
}

db.ref('users').on('child_added', (userSnapshot) => {
  const teacherUid = String(userSnapshot.key || '').trim();
  if (!teacherUid) return;

  attachInAppFcmDispatch(
    db.ref('users/' + teacherUid + '/notifications'),
    teacherUid,
  );

  const mockResultsRef = db.ref('users/' + teacherUid + '/mock_test_results');
  for (const eventName of ['child_added', 'child_changed', 'child_removed']) {
    mockResultsRef.on(eventName, (resultSnapshot) => {
      const classId = Number(resultSnapshot.val()?.classId);
      if (Number.isFinite(classId) && classId > 0) {
        scheduleClassTopperRefresh(teacherUid, classId);
      }
    });
  }

  const smsLogsRef = db.ref('users/' + teacherUid + '/sms_logs');
  for (const eventName of ['child_added', 'child_changed', 'child_removed']) {
    smsLogsRef.on(eventName, async (logSnapshot) => {
      const log = logSnapshot.val();
      const studentId = String(log?.studentId ?? '').trim();
      if (!log || !/^[0-9]+$/.test(studentId)) return;
      const studentLogRef = db.ref(
        'users/' + teacherUid + '/students/' + studentId + '/sms_logs/' + logSnapshot.key,
      );
      try {
        if (eventName === 'child_removed') await studentLogRef.remove();
        else await studentLogRef.set(log);
      } catch (error) {
        console.error('[StudentSmsMirror:' + teacherUid + ':' + studentId + '] sync failed:', error);
      }
    });
  }

  const attendanceRef = db.ref('users/' + teacherUid + '/attendance_ratings');
  for (const eventName of ['child_added', 'child_changed', 'child_removed']) {
    attendanceRef.on(eventName, async (ratingSnapshot) => {
      const rating = ratingSnapshot.val();
      if (!rating) return;
      const studentId = String(rating.studentId ?? '').trim();
      const classId = Number(rating.classId);
      if (Number.isFinite(classId) && classId > 0) {
        scheduleAttendanceTopperRefresh(teacherUid, classId);
      }
      if (!/^[0-9]+$/.test(studentId)) return;
      if (eventName === 'child_removed') {
        try {
          await db.ref('users/' + teacherUid + '/students/' + studentId + '/attendance_ratings/' + ratingSnapshot.key).remove();
        } catch (error) {
          console.error('[StudentAttendanceMirror:' + teacherUid + ':' + studentId + '] delete failed:', error);
        }
        return;
      }
      try {
        await db.ref('users/' + teacherUid + '/students/' + studentId + '/attendance_ratings/' + ratingSnapshot.key)
          .set(rating);
      } catch (error) {
        console.error('[StudentAttendanceMirror:' + teacherUid + ':' + studentId + '] failed:', error);
      }
    });
  }

  db.ref('users/' + teacherUid + '/students').on('child_added', (studentSnapshot) => {
    const studentId = String(studentSnapshot.key || '').trim();
    if (!studentId) return;
    attachInAppFcmDispatch(
      db.ref('users/' + teacherUid + '/students/' + studentId + '/notifications'),
      teacherUid,
      studentId,
    );
  });
});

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

authAdminQueueRef
  .orderByChild('status')
  .equalTo('pending')
  .on('child_added', (snapshot) => {
    processAuthAdminQueueItem(snapshot).catch((err) => {
      console.error('Unhandled auth admin queue error:', err);
      snapshot.ref.update({ status: 'failed', error: String(err?.message || err) }).catch((updateErr) => {
        console.error(`[${snapshot.key}] Failed to update auth queue status:`, updateErr);
      });
    });
  });

const PLAN_REMINDER_TIME_ZONE = 'Asia/Kolkata';
const PLAN_REMINDER_LIMIT_WINDOW_MS = 24 * 60 * 60 * 1000;
const PLAN_REMINDER_MAX_PER_WINDOW = 2;
function currentPlanReminderSlot(now = new Date()) {
  const parts = new Intl.DateTimeFormat('en-GB', {
    timeZone: PLAN_REMINDER_TIME_ZONE,
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    hourCycle: 'h23',
  }).formatToParts(now);
  const values = Object.fromEntries(parts.map(({ type, value }) => [type, value]));
  if (values.minute !== '00' || !['10', '18'].includes(values.hour)) return null;
  return `${values.year}${values.month}${values.day}_${values.hour}00`;
}

function isFreeOrExpiredProfile(profile) {
  const status = String(profile?.planStatus || '').trim().toLowerCase();
  const name = String(profile?.planName || '').trim().toLowerCase();
  if (status === 'expired' || name.includes('expired')) return 'expired';
  if (status === 'free' || name.includes('free') || status === '' || status === 'trial') return 'free';
  return null;
}

async function reservePlanReminder(uid, timestamp, slotKey) {
  const ref = db.ref(`users/${uid}/free_plan_reminder_schedule`);
  const result = await ref.transaction((current) => {
    const storedEvents = current?.events && typeof current.events === 'object'
      ? current.events
      : {};
    const recentEvents = Object.fromEntries(
      Object.entries(storedEvents).filter(([, sentAt]) =>
        Number(sentAt) > timestamp - PLAN_REMINDER_LIMIT_WINDOW_MS,
      ),
    );
    if (recentEvents[slotKey] || Object.keys(recentEvents).length >= PLAN_REMINDER_MAX_PER_WINDOW) {
      return;
    }
    recentEvents[slotKey] = timestamp;
    return { events: recentEvents, lastSentAt: timestamp };
  });
  return result.committed;
}

async function releasePlanReminder(uid, slotKey) {
  const ref = db.ref(`users/${uid}/free_plan_reminder_schedule`);
  await ref.transaction((current) => {
    if (!current?.events || !Object.prototype.hasOwnProperty.call(current.events, slotKey)) return current;
    const events = { ...current.events };
    delete events[slotKey];
    return { events, lastSentAt: Object.values(events).reduce((latest, value) => Math.max(latest, Number(value) || 0), 0) };
  });
}

async function queuePlanReminderForUser(uid, profile, slotKey, timestamp) {
  const reminderType = isFreeOrExpiredProfile(profile);
  if (!reminderType) return false;

  const reserved = await reservePlanReminder(uid, timestamp, slotKey);
  if (!reserved) return false;

  const title = reminderType === 'expired' ? 'Subscription Plan Expired' : 'Free Plan Reminder';
  const body = reminderType === 'expired'
    ? 'Your subscription plan has expired. Renew your plan to continue using all features.'
    : 'You are currently using the Free Plan. Upgrade to unlock more features.';
  const eventKey = `plan_reminder_${slotKey}_${encodeRtdbKey(uid)}`;
  const notification = {
    title,
    body,
    timestamp,
    status: 'unread',
    source: 'scheduled_plan_reminder',
  };
  const updates = {
    [`users/${uid}/notifications/${eventKey}`]: notification,
    [`fcm_queue/${eventKey}`]: {
      title,
      body,
      timestamp,
      status: 'pending',
      source: 'scheduled_plan_reminder',
      targetRole: 'teacher',
      userId: uid,
      notification: {
        title,
        body,
        sound: 'default',
        priority: 'high',
      },
    },
  };

  try {
    await db.ref().update(updates);
    return true;
  } catch (error) {
    await releasePlanReminder(uid, slotKey).catch((releaseError) => {
      console.error(`[${uid}] Failed to release plan reminder reservation:`, releaseError);
    });
    throw error;
  }
}

async function claimPlanReminderRun(slotKey) {
  const ref = db.ref(`system_jobs/free_plan_reminders/${slotKey}`);
  const now = Date.now();
  const result = await ref.transaction((current) => {
    if (current?.status === 'complete') return;
    if (current?.status === 'processing' && now - Number(current.startedAt || 0) < 15 * 60 * 1000) {
      return;
    }
    return { status: 'processing', startedAt: now };
  });
  return result.committed;
}

async function runFreePlanReminderSchedule(slotKey) {
  if (!(await claimPlanReminderRun(slotKey))) return;
  const timestamp = Date.now();
  try {
    const usersSnapshot = await db.ref('users').once('value');
    const userNodes = usersSnapshot.val() || {};
    const users = Object.entries(userNodes).filter(([uid, node]) =>
      uid && node && typeof node === 'object' && node.profile && typeof node.profile === 'object',
    );

    const results = [];
    for (let offset = 0; offset < users.length; offset += 25) {
      const batch = users.slice(offset, offset + 25);
      results.push(
        ...await Promise.allSettled(
          batch.map(([uid, node]) => queuePlanReminderForUser(uid, node.profile, slotKey, timestamp)),
        ),
      );
    }
    const failedCount = results.filter((result) => result.status === 'rejected').length;
    for (const result of results) {
      if (result.status === 'rejected') {
        console.error(`[FreePlanReminder:${slotKey}] User reminder failed:`, result.reason);
      }
    }
    await db.ref(`system_jobs/free_plan_reminders/${slotKey}`).update({
      status: failedCount === 0 ? 'complete' : 'failed',
      completedAt: Date.now(),
      eligibleCount: results.filter((result) => result.status === 'fulfilled' && result.value).length,
      failedCount,
    });
    console.log(`[FreePlanReminder:${slotKey}] done (failed=${failedCount})`);
  } catch (error) {
    console.error(`[FreePlanReminder:${slotKey}] run failed:`, error);
    await db.ref(`system_jobs/free_plan_reminders/${slotKey}`).update({
      status: 'failed',
      completedAt: Date.now(),
      error: String(error?.message || error),
    });
  }
}

setInterval(() => {
  const slotKey = currentPlanReminderSlot();
  if (!slotKey) return;
  runFreePlanReminderSchedule(slotKey).catch((error) => {
    console.error(`[FreePlanReminder:${slotKey}] unhandled scheduler error:`, error);
  });
}, 15_000);

console.log('FCM queue worker listening on /fcm_queue (status == pending)...');
console.log('Free/Expired plan reminders scheduled daily at 10:00 and 18:00 Asia/Kolkata.');

const PAID_PLAN_DAYS = 30;
const PAID_PLAN_GRACE_DAYS = 7;
const MILLIS_PER_DAY = 24 * 60 * 60 * 1000;

function currentPaidPlanExpiryDay(now = new Date()) {
  const parts = new Intl.DateTimeFormat('en-GB', {
    timeZone: 'Asia/Kolkata',
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
  }).formatToParts(now);
  const values = Object.fromEntries(parts.map(({ type, value }) => [type, value]));
  return `${values.year}${values.month}${values.day}`;
}

function latestSuccessfulPlanEndAt(userNode) {
  const requests = userNode?.plan_requests || userNode?.planRequests || {};
  const endTimes = Object.values(requests)
    .filter((request) => {
      const status = String(request?.status || '').trim().toLowerCase();
      const source = String(request?.source || '').trim().toLowerCase();
      return source === 'google_play' && status === 'success';
    })
    .map((request) => {
      const expiryAt = Number(request?.expiresAt || 0);
      const paidAt = Number(request?.paidAt || request?.timestamp || 0);
      return expiryAt > 0 ? expiryAt : (paidAt > 0 ? paidAt + PAID_PLAN_DAYS * MILLIS_PER_DAY : 0);
    })
    .filter((timestamp) => Number.isFinite(timestamp) && timestamp > 0);

  const profile = userNode?.profile || {};
  const profileExpiry = String(profile.paidPlanSource || '').toLowerCase() === 'google_play'
    ? Number(profile.paidPlanExpiredAt || 0)
    : 0;
  const profilePaidAt = String(profile.paidPlanSource || '').toLowerCase() === 'google_play'
    ? Number(profile.paidPlanStartedAt || 0) + PAID_PLAN_DAYS * MILLIS_PER_DAY
    : 0;
  return Math.max(profileExpiry, profilePaidAt, ...endTimes);
}

async function claimPaidPlanExpiryRun(dayKey) {
  const runRef = db.ref(`system_jobs/paid_plan_expiry/${dayKey}`);
  const now = Date.now();
  const result = await runRef.transaction((current) => {
    if (current?.status === 'complete') return;
    if (current?.status === 'processing' && now - Number(current.startedAt || 0) < 30 * 60 * 1000) {
      return;
    }
    return { status: 'processing', startedAt: now };
  });
  return result.committed;
}

async function downgradePaidPlanIfExpired(uid, userNode, now) {
  const profile = userNode?.profile;
  if (!profile || String(profile.planStatus || '').toLowerCase() !== 'active') return false;

  const subscriptionEndsAt = latestSuccessfulPlanEndAt(userNode);
  if (subscriptionEndsAt <= 0) {
    console.warn(`[PaidPlanExpiry] Skipping ${uid}: no successful subscription expiry timestamp found.`);
    return false;
  }

  const graceEndsAt = subscriptionEndsAt + PAID_PLAN_GRACE_DAYS * MILLIS_PER_DAY;
  if (now < graceEndsAt) return false;

  const profileRef = db.ref(`users/${uid}/profile`);
  const result = await profileRef.transaction((current) => {
    if (!current || String(current.planStatus || '').toLowerCase() !== 'active') return;
    if (Number(current.paidPlanStartedAt || 0) > paidAt) return;

    return {
      ...current,
      planStatus: 'Free',
      planCode: 0,
      planName: 'Free Plan',
      paidPlanExpiredAt: now,
      planGraceEndsAt: graceEndsAt,
      expiredPaidPlanName: String(current.planName || profile.planName || 'Paid Plan'),
    };
  });

  if (result.committed) {
    console.log(`[PaidPlanExpiry] Downgraded ${uid} to Free Plan after the 7-day grace period.`);
    return true;
  }
  return false;
}

async function runPaidPlanExpirySweep(dayKey) {
  if (!(await claimPaidPlanExpiryRun(dayKey))) return;

  const now = Date.now();
  const runRef = db.ref(`system_jobs/paid_plan_expiry/${dayKey}`);
  try {
    const usersSnapshot = await db.ref('users').once('value');
    const users = Object.entries(usersSnapshot.val() || {}).filter(([, node]) =>
      node && typeof node === 'object' && node.profile && typeof node.profile === 'object',
    );

    const results = [];
    for (let offset = 0; offset < users.length; offset += 25) {
      const batch = users.slice(offset, offset + 25);
      results.push(
        ...await Promise.allSettled(
          batch.map(([uid, node]) => downgradePaidPlanIfExpired(uid, node, now)),
        ),
      );
    }

    const failedCount = results.filter((result) => result.status === 'rejected').length;
    for (const result of results) {
      if (result.status === 'rejected') {
        console.error(`[PaidPlanExpiry:${dayKey}] User check failed:`, result.reason);
      }
    }
    await runRef.update({
      status: failedCount === 0 ? 'complete' : 'failed',
      completedAt: Date.now(),
      checkedUsers: users.length,
      downgradedUsers: results.filter((result) => result.status === 'fulfilled' && result.value).length,
      failedCount,
    });
    console.log(`[PaidPlanExpiry:${dayKey}] complete (failed=${failedCount})`);
  } catch (error) {
    console.error(`[PaidPlanExpiry:${dayKey}] sweep failed:`, error);
    await runRef.update({
      status: 'failed',
      completedAt: Date.now(),
      error: String(error?.message || error),
    });
  }
}

setInterval(() => {
  const dayKey = currentPaidPlanExpiryDay();
  runPaidPlanExpirySweep(dayKey).catch((error) => {
    console.error(`[PaidPlanExpiry:${dayKey}] unhandled sweep error:`, error);
  });
}, 15_000);

console.log('Paid subscription expiry sweep checks for 30 days plus 7 days grace daily.');

const firebaseAuth = getAuth();
const requestBuckets = new Map();
const PLAY_PACKAGE_NAME = process.env.PLAY_PACKAGE_NAME || 'com.isubha.tuitionmint';

function sendJson(res, statusCode, value) {
  res.writeHead(statusCode, {
    'Content-Type': 'application/json; charset=utf-8',
    'Cache-Control': 'no-store',
    'Access-Control-Allow-Origin': '*',
    'Access-Control-Allow-Headers': 'Authorization, Content-Type',
    'Access-Control-Allow-Methods': 'POST, OPTIONS, GET',
  });
  res.end(JSON.stringify(value));
}

function readJsonBody(req, maxBytes = 64 * 1024) {
  return new Promise((resolve, reject) => {
    let raw = '';
    req.on('data', (chunk) => {
      raw += chunk;
      if (Buffer.byteLength(raw, 'utf8') > maxBytes) {
        reject(Object.assign(new Error('Request body is too large.'), { statusCode: 413 }));
        req.destroy();
      }
    });
    req.on('end', () => {
      try {
        resolve(raw ? JSON.parse(raw) : {});
      } catch {
        reject(Object.assign(new Error('Invalid JSON request body.'), { statusCode: 400 }));
      }
    });
    req.on('error', reject);
  });
}

function allowRateLimit(key, limit = 8, windowMs = 60_000) {
  const now = Date.now();
  const recent = (requestBuckets.get(key) || []).filter((at) => now - at < windowMs);
  if (recent.length >= limit) {
    requestBuckets.set(key, recent);
    return false;
  }
  recent.push(now);
  requestBuckets.set(key, recent);
  return true;
}

async function requireFirebaseUser(req) {
  const match = String(req.headers.authorization || '').match(/^Bearer (.+)$/i);
  if (!match) throw Object.assign(new Error('Sign-in required.'), { statusCode: 401 });
  try {
    return await firebaseAuth.verifyIdToken(match[1], true);
  } catch {
    throw Object.assign(new Error('Firebase session is invalid or expired.'), { statusCode: 401 });
  }
}

async function requireTeacher(decoded) {
  if (!decoded || decoded.role === 'student') {
    throw Object.assign(new Error('Teacher account required.'), { statusCode: 403 });
  }
  const uid = String(decoded.uid || '');
  if (!uid) throw Object.assign(new Error('Teacher account required.'), { statusCode: 403 });
  const roleSnapshot = await db.ref('users/' + uid + '/role').once('value');
  if (String(roleSnapshot.val() || '').toLowerCase() !== 'teacher') {
    throw Object.assign(new Error('Teacher account required.'), { statusCode: 403 });
  }
  return uid;
}

function studentAuthUid(teacherUid, studentId) {
  return 'student-' + teacherUid + '-' + studentId;
}

async function apiStudentLogin(body, req) {
  const ip = String(req.socket.remoteAddress || 'unknown');
  if (!allowRateLimit('student-login:' + ip)) {
    throw Object.assign(new Error('Too many login attempts. Try again in one minute.'), { statusCode: 429 });
  }
  const code = String(body.teacherCode || '').trim().toUpperCase();
  const username = String(body.username || '').trim().toUpperCase();
  const password = String(body.password || '').trim();
  if (!/^T\d{4}$/.test(code) || !/^S\d{4}$/.test(username) || password.length < 4 || password.length > 10) {
    throw Object.assign(new Error('Invalid student credentials.'), { statusCode: 400 });
  }

  const codeSnap = await db.ref('tuition_codes/' + code).once('value');
  const teacherUid = String(codeSnap.val() || '').trim();
  if (!teacherUid) throw Object.assign(new Error('Invalid tuition code or student credentials.'), { statusCode: 401 });

  const studentsSnap = await db.ref('users/' + teacherUid + '/students').once('value');
  let found = null;
  studentsSnap.forEach((child) => {
    const student = child.val() || {};
    if (String(student.username || '').trim().toUpperCase() === username &&
        String(student.password || '').trim() === password) {
      found = { id: String(child.key) };
      return true;
    }
    return false;
  });
  if (!found) throw Object.assign(new Error('Invalid tuition code or student credentials.'), { statusCode: 401 });

  const uid = studentAuthUid(teacherUid, found.id);
  await db.ref('users/' + teacherUid + '/students/' + found.id + '/authUid').set(uid);
  const customToken = await firebaseAuth.createCustomToken(uid, {
    role: 'student',
    teacherUid,
    studentId: Number(found.id),
    studentKey: found.id,
  });
  return { customToken, teacherUid, studentId: Number(found.id) };
}

async function apiReserveStudentUsername(decoded) {
  const uid = await requireTeacher(decoded);
  if (!allowRateLimit('student-username:' + uid, 30, 60_000)) {
    throw Object.assign(new Error('Too many username requests. Try again in one minute.'), { statusCode: 429 });
  }

  const usersSnapshot = await db.ref('users').once('value');
  const existingUsernames = new Set();
  usersSnapshot.forEach((userSnapshot) => {
    userSnapshot.child('students').forEach((studentSnapshot) => {
      const username = String(studentSnapshot.child('username').val() || '').trim().toUpperCase();
      if (/^S\d{4}$/.test(username)) existingUsernames.add(username);
      return false;
    });
    return false;
  });

  for (let attempt = 0; attempt < 100; attempt += 1) {
    const username = 'S' + String(Math.floor(1000 + Math.random() * 9000));
    if (existingUsernames.has(username)) continue;

    const reservationRef = db.ref('system_jobs/student_username_reservations/' + encodeRtdbKey(username));
    const now = Date.now();
    const reservation = await reservationRef.transaction((current) => {
      const reservedAt = Number(current?.reservedAt || 0);
      if (current && now - reservedAt < 15 * 60 * 1000) return;
      return { teacherUid: uid, reservedAt: now };
    });
    if (reservation.committed) return { username };
  }
  throw Object.assign(new Error('Could not reserve a unique student username. Try again.'), { statusCode: 503 });
}

async function apiRegisterTuitionCode(decoded, body) {
  const uid = await requireTeacher(decoded);
  const code = String(body.code || '').trim().toUpperCase();
  if (!/^T\d{4}$/.test(code)) throw Object.assign(new Error('Invalid tuition code.'), { statusCode: 400 });
  const profile = await db.ref('users/' + uid + '/profile').once('value');
  if (!profile.exists()) throw Object.assign(new Error('Create the teacher profile before registering its code.'), { statusCode: 409 });
  let assignedCode = code;
  let assigned = false;
  for (let attempt = 0; attempt < 12; attempt += 1) {
    if (attempt > 0) assignedCode = 'T' + String(Math.floor(1000 + Math.random() * 9000));
    const ref = db.ref('tuition_codes/' + assignedCode);
    const result = await ref.transaction((current) => current == null || current === uid ? uid : undefined);
    if (result.committed) {
      assigned = true;
      break;
    }
  }
  if (!assigned) throw Object.assign(new Error('Could not allocate a unique tuition code. Try again.'), { statusCode: 503 });
  await db.ref('users/' + uid + '/profile/tuitionCode').set(assignedCode);
  return { code: assignedCode };
}

async function apiRecordFeePayment(decoded, body) {
  const uid = await requireTeacher(decoded);
  const studentId = String(body.studentId || '').trim();
  const amount = Number(body.amount);
  const paymentDate = Number(body.paymentDate) || Date.now();
  const monthYear = String(body.monthYear || '').trim();
  if (!/^\d+$/.test(studentId) || !Number.isFinite(amount) || amount <= 0 || !monthYear) {
    throw Object.assign(new Error('Invalid fee payment details.'), { statusCode: 400 });
  }
  const studentSnap = await db.ref('users/' + uid + '/students/' + studentId).once('value');
  if (!studentSnap.exists()) throw Object.assign(new Error('Student does not belong to this teacher.'), { statusCode: 404 });
  const student = studentSnap.val() || {};
  if (amount < Number(student.feesAmount || 0)) {
    throw Object.assign(new Error('Payment must cover at least one full monthly fee.'), { statusCode: 400 });
  }
  const ref = db.ref('users/' + uid + '/payments').push();
  const payment = { studentId: Number(studentId), amount, paymentDate, monthYear, status: 'success', source: 'teacher_recorded' };
  const updates = {};
  updates['users/' + uid + '/payments/' + ref.key] = payment;
  updates['users/' + uid + '/students/' + studentId + '/payments/' + ref.key] = payment;
  await db.ref().update(updates);
  return { paymentId: ref.key, payment };
}

async function apiRecordAnsweredQuestions(decoded, body) {
  if (decoded.role !== 'student') throw Object.assign(new Error('Student session required.'), { statusCode: 403 });
  const teacherUid = String(decoded.teacherUid || '');
  const studentId = String(decoded.studentId || '');
  const subjectId = String(body.subjectId || '').trim();
  const questionIds = Array.isArray(body.questionIds)
    ? [...new Set(body.questionIds.map((id) => String(id || '').trim()).filter(Boolean))]
    : [];
  if (!teacherUid || !/^\d+$/.test(studentId) || String(body.studentId) !== studentId ||
      !/^\d+$/.test(subjectId) || questionIds.length > 100 ||
      decoded.uid !== studentAuthUid(teacherUid, studentId)) {
    throw Object.assign(new Error('Invalid student answer history request.'), { statusCode: 400 });
  }
  const studentSnap = await db.ref('users/' + teacherUid + '/students/' + studentId).once('value');
  if (!studentSnap.exists()) throw Object.assign(new Error('Student account no longer exists.'), { statusCode: 404 });
  const answeredAt = Number(body.answeredAt) || Date.now();
  const updates = {};
  for (const id of questionIds) updates[encodeRtdbKey(id)] = answeredAt;
  await db.ref('users/' + teacherUid + '/students/' + studentId + '/answered_questions/' + subjectId).update(updates);
  return { saved: questionIds.length };
}

async function recomputeClassTopperSummary(teacherUid, classId) {
  const resultsSnapshot = await db.ref('users/' + teacherUid + '/mock_test_results').once('value');
  const results = [];
  resultsSnapshot.forEach((child) => {
    const result = child.val();
    if (result && Number(result.classId) === Number(classId) && Number(result.totalQuestions) > 0) {
      results.push(result);
    }
  });
  const summaryRef = db.ref('users/' + teacherUid + '/public_class_toppers/' + classId);
  if (results.length === 0) {
    await summaryRef.remove();
    return null;
  }

  const percentagesByStudent = new Map();
  for (const result of results) {
    const studentId = String(result.studentId);
    const percent = (Number(result.score) / Number(result.totalQuestions)) * 100;
    const current = percentagesByStudent.get(studentId) || [];
    current.push(percent);
    percentagesByStudent.set(studentId, current);
  }
  let topperId = null;
  let topperAverage = -1;
  for (const [studentId, percentages] of percentagesByStudent.entries()) {
    const average = percentages.reduce((sum, value) => sum + value, 0) / percentages.length;
    if (average > topperAverage) {
      topperId = studentId;
      topperAverage = average;
    }
  }
  const topperResults = results
    .filter((result) => String(result.studentId) === topperId)
    .sort((left, right) =>
      (Number(right.score) / Number(right.totalQuestions)) -
      (Number(left.score) / Number(left.totalQuestions)),
    );
  const topper = topperResults[0] || null;
  if (!topper) {
    await summaryRef.remove();
    return null;
  }
  await summaryRef.set(topper);
  return topper;
}

async function recomputeAttendanceTopperSummary(teacherUid, classId) {
  const [ratingsSnapshot, studentsSnapshot] = await Promise.all([
    db.ref('users/' + teacherUid + '/attendance_ratings').once('value'),
    db.ref('users/' + teacherUid + '/students').once('value'),
  ]);
  const ratings = [];
  ratingsSnapshot.forEach((child) => {
    const rating = child.val();
    if (rating && Number(rating.classId) === Number(classId) && rating.present === true) {
      ratings.push(rating);
    }
  });

  const summaryRef = db.ref('users/' + teacherUid + '/public_attendance_toppers/' + classId);
  if (ratings.length === 0) {
    await summaryRef.remove();
    return null;
  }

  const byStudent = new Map();
  for (const rating of ratings) {
    const studentId = String(rating.studentId || '');
    if (!/^[0-9]+$/.test(studentId)) continue;
    const subjectId = String(rating.subjectId || '');
    if (!byStudent.has(studentId)) byStudent.set(studentId, new Map());
    const bySubject = byStudent.get(studentId);
    if (!bySubject.has(subjectId)) bySubject.set(subjectId, []);
    bySubject.get(subjectId).push(Number(rating.rating) || 0);
  }

  let topperId = '';
  let topperAverage = -1;
  let topperSubjects = {};
  for (const [studentId, bySubject] of byStudent.entries()) {
    const subjectAverages = {};
    for (const [subjectId, values] of bySubject.entries()) {
      if (values.length > 0) {
        subjectAverages[subjectId] = Math.trunc(values.reduce((sum, value) => sum + value, 0) / values.length);
      }
    }
    const averages = Object.values(subjectAverages);
    const overallAverage = averages.length
      ? averages.reduce((sum, value) => sum + value, 0) / averages.length
      : 0;
    if (averages.length && overallAverage > topperAverage) {
      topperId = studentId;
      topperAverage = overallAverage;
      topperSubjects = subjectAverages;
    }
  }

  const student = topperId ? studentsSnapshot.child(topperId).val() : null;
  if (!student) {
    await summaryRef.remove();
    return null;
  }
  const summary = {
    studentId: Number(topperId),
    studentName: String(student.studentName || ''),
    overallAvg: Math.trunc(topperAverage),
    subjectAverages: topperSubjects,
  };
  await summaryRef.set(summary);
  return summary;
}

async function apiSaveStudentTestResult(decoded, body) {
  if (decoded.role !== 'student') throw Object.assign(new Error('Student session required.'), { statusCode: 403 });
  const teacherUid = String(decoded.teacherUid || '');
  const studentId = String(decoded.studentId || '');
  if (!teacherUid || !studentId || String(body.studentId) !== studentId ||
      decoded.uid !== studentAuthUid(teacherUid, studentId)) {
    throw Object.assign(new Error('Student session does not match this result.'), { statusCode: 403 });
  }
  const totalQuestions = Number(body.totalQuestions);
  const score = Number(body.score);
  const classId = Number(body.classId);
  const subjectId = Number(body.subjectId);
  if (!Number.isInteger(totalQuestions) || totalQuestions <= 0 || !Number.isInteger(score) ||
      score < 0 || score > totalQuestions || !Number.isFinite(classId) || !Number.isFinite(subjectId)) {
    throw Object.assign(new Error('Invalid test result.'), { statusCode: 400 });
  }
  const studentSnap = await db.ref('users/' + teacherUid + '/students/' + studentId).once('value');
  if (!studentSnap.exists()) throw Object.assign(new Error('Student account no longer exists.'), { statusCode: 404 });
  const student = studentSnap.val() || {};
  const ref = db.ref('users/' + teacherUid + '/mock_test_results').push();
  const result = {
    id: ref.key,
    studentId: Number(studentId),
    studentName: String(student.studentName || body.studentName || ''),
    classId,
    subjectId,
    subjectName: String(body.subjectName || ''),
    score,
    totalQuestions,
    timeTaken: String(body.timeTaken || ''),
    timestamp: Number(body.timestamp) || Date.now(),
  };
  const updates = {};
  updates['users/' + teacherUid + '/mock_test_results/' + ref.key] = result;
  updates['users/' + teacherUid + '/students/' + studentId + '/mock_test_results/' + ref.key] = result;
  await db.ref().update(updates);
  await recomputeClassTopperSummary(teacherUid, classId);
  return { saved: true, resultId: ref.key };
}

async function apiRegisterStudentToken(decoded, body) {
  if (decoded.role !== 'student') throw Object.assign(new Error('Student session required.'), { statusCode: 403 });
  const teacherUid = String(decoded.teacherUid || '');
  const studentId = String(decoded.studentId || '');
  const token = String(body.token || '').trim();
  if (!teacherUid || !studentId || body.teacherUid !== teacherUid || String(body.studentId) !== studentId ||
      !isLikelyFcmToken(token) || decoded.uid !== studentAuthUid(teacherUid, studentId)) {
    throw Object.assign(new Error('Invalid student token registration.'), { statusCode: 400 });
  }
  const updates = {};
  updates['users/' + teacherUid + '/students/' + studentId + '/authUid'] = decoded.uid;
  updates['users/' + teacherUid + '/students/' + studentId + '/fcmToken'] = token;
  updates['fcm_tokens/students/' + teacherUid + '/' + studentId] = token;
  await db.ref().update(updates);
  return { registered: true };
}

function planMeta(productId) {
  const plans = {
    plan_starter: ['Starter Plan', 1],
    plan_pro: ['Pro Plan', 2],
    plan_advance: ['Advance Plan', 3],
    plan_advance_pro: ['Advance Pro Plan', 4],
    plan_premium: ['Premium Plan', 5],
    plan_premium_pro: ['Premium Pro Plan', 6],
    plan_maximum: ['Maximum Plan', 7],
  };
  return plans[productId] || null;
}

async function apiRecordPlayPurchaseFailure(decoded, body) {
  const uid = await requireTeacher(decoded);
  const productId = String(body.productId || '').trim();
  const meta = planMeta(productId);
  if (!meta) throw Object.assign(new Error('Unknown Play product.'), { statusCode: 400 });
  const planName = String(body.planName || meta[0]).slice(0, 100);
  const detail = String(body.detail || 'Purchase could not be completed.').slice(0, 300);
  const requestKey = 'failed_' + Date.now() + '_' + require('crypto').randomBytes(4).toString('hex');
  const timestamp = Date.now();
  const updates = {};
  updates['users/' + uid + '/plan_requests/' + requestKey] = {
    status: 'failed',
    source: 'google_play',
    productId,
    planName,
    timestamp,
    error: detail,
  };
  updates['users/' + uid + '/notifications/' + requestKey] = {
    title: 'Subscription Purchase Failed',
    body: 'Your purchase of ' + planName + ' could not be completed.',
    timestamp,
    status: 'unread',
    source: 'subscription_purchase',
    sendFcm: true,
  };
  await db.ref().update(updates);
  return { recorded: true };
}

async function apiVerifyPlayPurchase(decoded, body) {
  const uid = await requireTeacher(decoded);
  const productId = String(body.productId || '');
  const purchaseToken = String(body.purchaseToken || '');
  if (!planMeta(productId) || purchaseToken.length < 20) {
    throw Object.assign(new Error('Invalid Play purchase details.'), { statusCode: 400 });
  }
  const purchaseKey = require('crypto').createHash('sha256').update(purchaseToken).digest('hex');
  const timestamp = Date.now();
  try {
    if (!googlePlayServiceAccount || !googlePlayServiceAccount.client_email || !googlePlayServiceAccount.private_key) {
      throw new Error('Google Play Developer API service account is not configured on the backend.');
    }
    const authClient = new google.auth.JWT({
      email: googlePlayServiceAccount.client_email,
      key: googlePlayServiceAccount.private_key,
      scopes: ['https://www.googleapis.com/auth/androidpublisher'],
    });
    const publisher = google.androidpublisher({ version: 'v3', auth: authClient });
    const response = await publisher.purchases.subscriptionsv2.get({
      packageName: PLAY_PACKAGE_NAME,
      token: purchaseToken,
    });
    const purchase = response.data;
    const expectedAccountId = require('crypto').createHash('sha256').update(uid).digest('hex');
    const linkedAccountId = String(purchase.externalAccountIdentifiers?.obfuscatedExternalAccountId || '');
    if (linkedAccountId !== expectedAccountId) {
      throw Object.assign(new Error('This Play purchase is not linked to the signed-in teacher account.'), { statusCode: 403 });
    }
    const lineItem = (purchase.lineItems || []).find((entry) => entry.productId === productId);
    const expiryAt = lineItem && lineItem.expiryTime ? Date.parse(lineItem.expiryTime) : 0;
    const state = String(purchase.subscriptionState || '');
    if (!lineItem || !Number.isFinite(expiryAt) || expiryAt <= timestamp ||
        !['SUBSCRIPTION_STATE_ACTIVE', 'SUBSCRIPTION_STATE_IN_GRACE_PERIOD', 'SUBSCRIPTION_STATE_CANCELED'].includes(state)) {
      throw Object.assign(new Error('Google Play reports this subscription as inactive or expired.'), { statusCode: 402 });
    }

    const meta = planMeta(productId);
    const basePlanId = String((lineItem.offerDetails || {}).basePlanId || '').toLowerCase();
    const planName = /annual|year/.test(basePlanId) ? meta[0] + ' (Annual 10% OFF)' : meta[0];
    const planRecord = {
      status: 'success',
      source: 'google_play',
      productId,
      planName,
      planCode: meta[1],
      paidAt: timestamp,
      expiresAt: expiryAt,
      orderId: String(purchase.latestOrderId || ''),
      purchaseTokenHash: purchaseKey,
    };
    const updates = {};
    updates['users/' + uid + '/plan_requests/' + purchaseKey] = planRecord;
    updates['users/' + uid + '/profile/planStatus'] = 'Active';
    updates['users/' + uid + '/profile/planCode'] = meta[1];
    updates['users/' + uid + '/profile/planName'] = planName;
    updates['users/' + uid + '/profile/paidPlanStartedAt'] = timestamp;
    updates['users/' + uid + '/profile/paidPlanSource'] = 'google_play';
    updates['users/' + uid + '/profile/paidPlanExpiredAt'] = expiryAt;
    updates['users/' + uid + '/profile/planGraceEndsAt'] = expiryAt + 7 * MILLIS_PER_DAY;
    updates['users/' + uid + '/notifications/play_' + purchaseKey] = {
      title: 'Subscription Purchase Successful 🎉',
      body: 'Your purchase of ' + planName + ' was successful.',
      timestamp,
      status: 'unread',
      source: 'subscription_purchase',
      sendFcm: true,
    };
    await db.ref().update(updates);
    return { verified: true, planName, planCode: meta[1], expiresAt: expiryAt };
  } catch (error) {
    const failureKey = 'failed_' + purchaseKey;
    const detail = String(error.message || error).slice(0, 300);
    const failedUpdates = {};
    failedUpdates['users/' + uid + '/plan_requests/' + failureKey] = {
      status: 'failed',
      source: 'google_play',
      productId,
      timestamp,
      purchaseTokenHash: purchaseKey,
      error: detail,
    };
    failedUpdates['users/' + uid + '/notifications/' + failureKey] = {
      title: 'Subscription Purchase Failed',
      body: 'Your purchase could not be verified with Google Play. Please try again or contact support.',
      timestamp,
      status: 'unread',
      source: 'subscription_purchase',
      sendFcm: true,
    };
    await db.ref().update(failedUpdates).catch((writeError) => {
      console.error('[PlayVerificationFailure:' + uid + '] could not log failure:', writeError);
    });
    if (error.statusCode) throw error;
    throw Object.assign(new Error('Google Play purchase verification failed.'), { statusCode: 402 });
  }
}

async function routeApi(req, res) {
  if (req.method === 'OPTIONS') return sendJson(res, 204, {});
  if (req.method === 'GET' && req.url === '/') return sendJson(res, 200, { status: 'ok' });
  if (req.method !== 'POST') return sendJson(res, 404, { error: 'Not found.' });

  try {
    const body = await readJsonBody(req);
    let result;
    if (req.url === '/api/student/login') {
      result = await apiStudentLogin(body, req);
    } else if (req.url === '/api/teacher/student-username-reserve') {
      result = await apiReserveStudentUsername(await requireFirebaseUser(req));
    } else if (req.url === '/api/teacher/tuition-code') {
      result = await apiRegisterTuitionCode(await requireFirebaseUser(req), body);
    } else if (req.url === '/api/teacher/payments') {
      result = await apiRecordFeePayment(await requireFirebaseUser(req), body);
    } else if (req.url === '/api/student/fcm-token') {
      result = await apiRegisterStudentToken(await requireFirebaseUser(req), body);
    } else if (req.url === '/api/student/test-result') {
      result = await apiSaveStudentTestResult(await requireFirebaseUser(req), body);
    } else if (req.url === '/api/student/answered-questions') {
      result = await apiRecordAnsweredQuestions(await requireFirebaseUser(req), body);
    } else if (req.url === '/api/billing/verify') {
      result = await apiVerifyPlayPurchase(await requireFirebaseUser(req), body);
    } else if (req.url === '/api/billing/failure') {
      result = await apiRecordPlayPurchaseFailure(await requireFirebaseUser(req), body);
    } else {
      return sendJson(res, 404, { error: 'Not found.' });
    }
    return sendJson(res, 200, result);
  } catch (error) {
    console.error('[API]', req.url, error);
    return sendJson(res, error.statusCode || 500, { error: error.message || 'Request failed.' });
  }
}

const port = process.env.PORT;
if (port) {
  http.createServer(routeApi).listen(port, () => {
    console.log('Trusted Tuition API and FCM worker listening on port ' + port);
  });
}

