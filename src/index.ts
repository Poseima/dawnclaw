import { exec, execSync } from 'child_process';
import fs from 'fs';
import path from 'path';
import { HttpsProxyAgent } from 'https-proxy-agent';
import { ProxyAgent as UndiciProxyAgent } from 'undici';

import makeWASocket, {
  DisconnectReason,
  WASocket,
  downloadMediaMessage,
  extractMessageContent,
  jidNormalizedUser,
  makeCacheableSignalKeyStore,
  proto,
  useMultiFileAuthState,
} from '@whiskeysockets/baileys';

import {
  ASSISTANT_NAME,
  DATA_DIR,
  IPC_POLL_INTERVAL,
  MAIN_GROUP_FOLDER,
  POLL_INTERVAL,
  STORE_DIR,
  TIMEZONE,
  TRIGGER_PATTERN,
} from './config.js';
import {
  AvailableGroup,
  runContainerAgent,
  writeGroupsSnapshot,
  writeTasksSnapshot,
} from './container-runner.js';
import {
  getAllChats,
  getAllTasks,
  getLastGroupSync,
  getMessagesSince,
  getNewMessages,
  getTaskById,
  initDatabase,
  setLastGroupSync,
  storeChatMetadata,
  storeMessage,
  updateChatName,
} from './db.js';
import { startSchedulerLoop } from './task-scheduler.js';
import { NewMessage, RegisteredGroup, Session } from './types.js';
import { loadJson, saveJson } from './utils.js';
import { logger } from './logger.js';
import {
  handleApprovalTextReply,
  handlePollVote,
  shouldIgnoreApprovalMessage,
  startApprovalHandler,
} from './approval-handler.js';
import {
  cleanupStaleFiles,
  saveWhatsAppMedia,
  sendMediaMessage,
  startLateResponseHandler,
  writeAvatarRequest,
  waitForAvatarResponse,
} from './avatar-bridge.js';

const GROUP_SYNC_INTERVAL_MS = 24 * 60 * 60 * 1000; // 24 hours

const MEDIA_DOWNLOAD_RETRY_DELAYS_MS = [0, 1000, 3000, 7000];
const MEDIA_DOWNLOAD_CONNECT_TIMEOUT_MS = 60_000;
const OUTBOUND_ECHO_TTL_MS = 10 * 60 * 1000;
const MAX_BOUNDARY_MESSAGE_KEYS = 2000;

function isRetryableMediaDownloadError(err: unknown): boolean {
  let msg = '';
  if (err instanceof Error) msg = err.message;
  else if (typeof err === 'string') msg = err;
  else {
    try {
      msg = JSON.stringify(err);
    } catch {
      msg = String(err);
    }
  }

  return (
    msg.includes('Connect Timeout Error') ||
    msg.includes('UND_ERR_CONNECT_TIMEOUT') ||
    msg.includes('fetch failed') ||
    msg.includes('ETIMEDOUT') ||
    msg.includes('ECONNRESET')
  );
}

function getMediaInfo(msg: proto.IWebMessageInfo): { type: string; filename: string } | null {
  const m = extractMessageContent(msg.message);
  if (!m) return null;
  if (m.imageMessage) return { type: 'image', filename: 'image.jpg' };
  if (m.videoMessage) return { type: 'video', filename: 'video.mp4' };
  if (m.audioMessage) return { type: 'audio', filename: 'audio.ogg' };
  if (m.documentMessage) return { type: 'document', filename: m.documentMessage.fileName || 'document' };
  if (m.stickerMessage) return { type: 'sticker', filename: 'sticker.webp' };
  return null;
}

type IncomingMessageClass = 'approval_control' | 'noise_empty' | 'conversation';

function getMessageTextForRouting(content: proto.IMessage | undefined): string {
  if (!content) return '';
  return (
    content.conversation ||
    content.extendedTextMessage?.text ||
    content.imageMessage?.caption ||
    content.videoMessage?.caption ||
    content.documentMessage?.caption ||
    ''
  ).trim();
}

function classifyIncomingMessage(msg: proto.IWebMessageInfo): IncomingMessageClass {
  const content = extractMessageContent(msg.message);
  if (!content) return 'noise_empty';

  if (content.pollCreationMessage || content.pollUpdateMessage) {
    return 'approval_control';
  }

  const hasMedia = Boolean(
    content.imageMessage ||
    content.videoMessage ||
    content.audioMessage ||
    content.documentMessage ||
    content.stickerMessage,
  );

  const text = getMessageTextForRouting(content);
  if (!text && !hasMedia) return 'noise_empty';

  return 'conversation';
}

let sock: WASocket;
let lastTimestamp = '';
let sessions: Session = {};
let registeredGroups: Record<string, RegisteredGroup> = {};
let lastAgentTimestamp: Record<string, string> = {};
let boundaryMessageKeys = new Set<string>();
// LID to phone number mapping (WhatsApp now sends LID JIDs for self-chats)
let lidToPhoneMap: Record<string, string> = {};
// Track outbound message IDs so their WhatsApp echoes are not re-processed as inbound user input.
const outboundMessageIds = new Map<string, number>(); // msgId -> expiresAt
// Guards to prevent duplicate loops on WhatsApp reconnect
let messageLoopRunning = false;
let ipcWatcherRunning = false;
let groupSyncTimerStarted = false;

function rememberOutboundMessageId(messageId: string | null | undefined): void {
  if (!messageId) return;
  outboundMessageIds.set(messageId, Date.now() + OUTBOUND_ECHO_TTL_MS);
}

function pruneOutboundEchoIds(now = Date.now()): void {
  for (const [id, expiresAt] of outboundMessageIds) {
    if (expiresAt <= now) outboundMessageIds.delete(id);
  }
}

/**
 * Translate a JID from LID format to phone format if we have a mapping.
 * Returns the original JID if no mapping exists.
 */
function translateJid(jid: string): string {
  if (!jid.endsWith('@lid')) return jid;
  const lidUser = jid.split('@')[0].split(':')[0];
  const phoneJid = lidToPhoneMap[lidUser];
  if (phoneJid) {
    logger.debug({ lidJid: jid, phoneJid }, 'Translated LID to phone JID');
    return phoneJid;
  }
  return jid;
}

function shouldIgnoreOutboundEcho(msg: proto.IWebMessageInfo): boolean {
  const msgId = msg.key?.id;
  if (!msgId) return false;

  const expiresAt = outboundMessageIds.get(msgId);
  if (!expiresAt) return false;

  const now = Date.now();
  if (expiresAt <= now) {
    outboundMessageIds.delete(msgId);
    return false;
  }

  const chatJid = translateJid(msg.key?.remoteJid || '');
  logger.info({ msgId, chatJid }, 'Ignoring known outbound message echo by id');
  return true;
}

async function setTyping(jid: string, isTyping: boolean): Promise<void> {
  try {
    await sock.sendPresenceUpdate(isTyping ? 'composing' : 'paused', jid);
  } catch (err) {
    logger.debug({ jid, err }, 'Failed to update typing status');
  }
}

function buildMessageBoundaryKey(msg: Pick<NewMessage, 'chat_jid' | 'id'>): string {
  return `${msg.chat_jid}:${msg.id || ''}`;
}

function addBoundaryMessageKey(messageKey: string): void {
  if (boundaryMessageKeys.has(messageKey)) {
    boundaryMessageKeys.delete(messageKey);
  }
  boundaryMessageKeys.add(messageKey);

  while (boundaryMessageKeys.size > MAX_BOUNDARY_MESSAGE_KEYS) {
    const oldest = boundaryMessageKeys.values().next().value;
    if (!oldest) break;
    boundaryMessageKeys.delete(oldest);
  }
}

function loadState(): void {
  const statePath = path.join(DATA_DIR, 'router_state.json');
  const state = loadJson<{
    last_timestamp?: string;
    last_agent_timestamp?: Record<string, string>;
    boundary_message_keys?: string[];
  }>(statePath, {});
  lastTimestamp = state.last_timestamp || '';
  lastAgentTimestamp = state.last_agent_timestamp || {};
  const rawBoundaryKeys = Array.isArray(state.boundary_message_keys)
    ? state.boundary_message_keys.filter(
      (key): key is string => typeof key === 'string' && key.length > 0,
    )
    : [];
  if (rawBoundaryKeys.length > MAX_BOUNDARY_MESSAGE_KEYS) {
    logger.warn(
      {
        configuredCap: MAX_BOUNDARY_MESSAGE_KEYS,
        storedCount: rawBoundaryKeys.length,
      },
      'Boundary message cursor exceeded cap, truncating oldest entries',
    );
  }
  boundaryMessageKeys = new Set(
    rawBoundaryKeys.slice(-MAX_BOUNDARY_MESSAGE_KEYS),
  );
  sessions = loadJson(path.join(DATA_DIR, 'sessions.json'), {});
  registeredGroups = loadJson(
    path.join(DATA_DIR, 'registered_groups.json'),
    {},
  );
  logger.info(
    {
      groupCount: Object.keys(registeredGroups).length,
      boundaryCursorSize: boundaryMessageKeys.size,
    },
    'State loaded',
  );
}

function saveState(): void {
  saveJson(path.join(DATA_DIR, 'router_state.json'), {
    last_timestamp: lastTimestamp,
    last_agent_timestamp: lastAgentTimestamp,
    boundary_message_keys: Array.from(boundaryMessageKeys),
  });
  saveJson(path.join(DATA_DIR, 'sessions.json'), sessions);
}

function registerGroup(jid: string, group: RegisteredGroup): void {
  registeredGroups[jid] = group;
  saveJson(path.join(DATA_DIR, 'registered_groups.json'), registeredGroups);

  // Create group folder
  const groupDir = path.join(DATA_DIR, '..', 'groups', group.folder);
  fs.mkdirSync(path.join(groupDir, 'logs'), { recursive: true });

  logger.info(
    { jid, name: group.name, folder: group.folder },
    'Group registered',
  );
}

/**
 * Sync group metadata from WhatsApp.
 * Fetches all participating groups and stores their names in the database.
 * Called on startup, daily, and on-demand via IPC.
 */
async function syncGroupMetadata(force = false): Promise<void> {
  // Check if we need to sync (skip if synced recently, unless forced)
  if (!force) {
    const lastSync = getLastGroupSync();
    if (lastSync) {
      const lastSyncTime = new Date(lastSync).getTime();
      const now = Date.now();
      if (now - lastSyncTime < GROUP_SYNC_INTERVAL_MS) {
        logger.debug({ lastSync }, 'Skipping group sync - synced recently');
        return;
      }
    }
  }

  try {
    logger.info('Syncing group metadata from WhatsApp...');
    const groups = await sock.groupFetchAllParticipating();

    let count = 0;
    for (const [jid, metadata] of Object.entries(groups)) {
      if (metadata.subject) {
        updateChatName(jid, metadata.subject);
        count++;
      }
    }

    setLastGroupSync();
    logger.info({ count }, 'Group metadata synced');
  } catch (err) {
    logger.error({ err }, 'Failed to sync group metadata');
  }
}

/**
 * Get available groups list for the agent.
 * Returns groups ordered by most recent activity.
 */
function getAvailableGroups(): AvailableGroup[] {
  const chats = getAllChats();
  const registeredJids = new Set(Object.keys(registeredGroups));

  return chats
    .filter((c) => c.jid !== '__group_sync__' && c.jid.endsWith('@g.us'))
    .map((c) => ({
      jid: c.jid,
      name: c.name,
      lastActivity: c.last_message_time,
      isRegistered: registeredJids.has(c.jid),
    }));
}

async function forwardToAvatar(
  msg: NewMessage,
  group: RegisteredGroup,
  contextMessages: NewMessage[] = [],
): Promise<void> {
  const requestId = `req_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`;

  // Build context from missed messages (exclude the trigger message itself)
  let contextText = '';
  if (contextMessages.length > 1) {
    const prior = contextMessages.slice(0, -1);
    const lines = prior
      .map((m) => {
        const t = (m.content || '').trim();
        if (!t) return null;
        return `[${m.sender_name}]: ${t}`;
      })
      .filter((l): l is string => Boolean(l));

    if (lines.length > 0)
      contextText = `<conversation_context>\n${lines.join('\n')}\n</conversation_context>\n\n`;
  }

  const request = {
    id: requestId,
    type: 'whatsapp_message' as const,
    groupFolder: group.folder,
    chatJid: msg.chat_jid,
    senderName: msg.sender_name || 'Unknown',
    text: contextText + msg.content.trim(),
    mediaPath: msg.media_path || null,
    mediaType: msg.media_type || null,
    timestamp: new Date().toISOString(),
  };

  writeAvatarRequest(request);
  logger.info({ requestId, chatJid: msg.chat_jid, group: group.name, contextCount: contextMessages.length - 1 }, 'Forwarded message to avatar');

  await setTyping(msg.chat_jid, true);
  const response = await waitForAvatarResponse(requestId);
  await setTyping(msg.chat_jid, false);

  if (response) {
    if (response.text) {
      await sendMessage(msg.chat_jid, `${ASSISTANT_NAME}: ${response.text}`);
    }
    for (const filePath of response.attachments) {
      try {
        const sentMediaMsgId = await sendMediaMessage(sock, msg.chat_jid, filePath);
        rememberOutboundMessageId(sentMediaMsgId);
      } catch (err) {
        logger.error({ requestId, filePath, err }, 'Failed to send media attachment');
      }
    }
    lastAgentTimestamp[msg.chat_jid] = msg.timestamp;
    logger.info({ requestId, attachments: response.attachments.length }, 'Avatar response sent to WhatsApp');
  } else {
    logger.warn({ requestId }, 'No avatar response received');
  }
}

async function processMessage(msg: NewMessage): Promise<void> {
  const group = registeredGroups[msg.chat_jid];
  if (!group) return;

  const content = msg.content.trim();
  if (!content && !msg.media_path) {
    logger.debug({ msgId: msg.id, chatJid: msg.chat_jid }, 'Skipping non-conversational message');
    return;
  }
  const isMainGroup = group.folder === MAIN_GROUP_FOLDER;

  // Forward to avatar if configured
  if (group.avatarForward) {
    const isTriggered = isMainGroup || TRIGGER_PATTERN.test(content);
    if (!isTriggered) return; // Not triggered — message is already in DB for later context

    // Build context from missed messages since last agent response
    const sinceTimestamp = lastAgentTimestamp[msg.chat_jid] || '';
    const missedMessages = getMessagesSince(msg.chat_jid, sinceTimestamp, ASSISTANT_NAME);

    forwardToAvatar(msg, group, missedMessages).catch((err) =>
      logger.error({ err, chatJid: msg.chat_jid }, 'Avatar forward error'),
    );
    return;
  }

  // Main group responds to all messages; other groups require trigger prefix
  if (!isMainGroup && !TRIGGER_PATTERN.test(content)) return;

  if (!containerSystemAvailable) {
    logger.warn({ group: group.name }, 'Container system unavailable, skipping non-avatar message');
    return;
  }

  // Get all messages since last agent interaction so the session has full context
  const sinceTimestamp = lastAgentTimestamp[msg.chat_jid] || '';
  const missedMessages = getMessagesSince(
    msg.chat_jid,
    sinceTimestamp,
    ASSISTANT_NAME,
  );

  const lines = missedMessages.map((m) => {
    // Escape XML special characters in content
    const escapeXml = (s: string) =>
      s
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;');
    return `<message sender="${escapeXml(m.sender_name)}" time="${m.timestamp}">${escapeXml(m.content)}</message>`;
  });
  const prompt = `<messages>\n${lines.join('\n')}\n</messages>`;

  if (!prompt) return;

  logger.info(
    { group: group.name, messageCount: missedMessages.length },
    'Processing message',
  );

  await setTyping(msg.chat_jid, true);
  const response = await runAgent(group, prompt, msg.chat_jid);
  await setTyping(msg.chat_jid, false);

  if (response) {
    lastAgentTimestamp[msg.chat_jid] = msg.timestamp;
    await sendMessage(msg.chat_jid, `${ASSISTANT_NAME}: ${response}`);
  }
}

async function runAgent(
  group: RegisteredGroup,
  prompt: string,
  chatJid: string,
): Promise<string | null> {
  const isMain = group.folder === MAIN_GROUP_FOLDER;
  const sessionId = sessions[group.folder];

  // Update tasks snapshot for container to read (filtered by group)
  const tasks = getAllTasks();
  writeTasksSnapshot(
    group.folder,
    isMain,
    tasks.map((t) => ({
      id: t.id,
      groupFolder: t.group_folder,
      prompt: t.prompt,
      schedule_type: t.schedule_type,
      schedule_value: t.schedule_value,
      status: t.status,
      next_run: t.next_run,
    })),
  );

  // Update available groups snapshot (main group only can see all groups)
  const availableGroups = getAvailableGroups();
  writeGroupsSnapshot(
    group.folder,
    isMain,
    availableGroups,
    new Set(Object.keys(registeredGroups)),
  );

  try {
    const output = await runContainerAgent(group, {
      prompt,
      sessionId,
      groupFolder: group.folder,
      chatJid,
      isMain,
    });

    if (output.newSessionId) {
      sessions[group.folder] = output.newSessionId;
      saveJson(path.join(DATA_DIR, 'sessions.json'), sessions);
    }

    if (output.status === 'error') {
      logger.error(
        { group: group.name, error: output.error },
        'Container agent error',
      );
      return null;
    }

    return output.result;
  } catch (err) {
    logger.error({ group: group.name, err }, 'Agent error');
    return null;
  }
}

async function sendMessage(jid: string, text: string): Promise<void> {
  try {
    const sent = await sock.sendMessage(jid, { text });
    rememberOutboundMessageId(sent?.key?.id);
    logger.info({ jid, length: text.length }, 'Message sent');
  } catch (err) {
    logger.error({ jid, err }, 'Failed to send message');
  }
}

function startIpcWatcher(): void {
  if (ipcWatcherRunning) {
    logger.debug('IPC watcher already running, skipping duplicate start');
    return;
  }
  ipcWatcherRunning = true;

  const ipcBaseDir = path.join(DATA_DIR, 'ipc');
  fs.mkdirSync(ipcBaseDir, { recursive: true });

  const processIpcFiles = async () => {
    // Scan all group IPC directories (identity determined by directory)
    let groupFolders: string[];
    try {
      groupFolders = fs.readdirSync(ipcBaseDir).filter((f) => {
        const stat = fs.statSync(path.join(ipcBaseDir, f));
        return stat.isDirectory() && f !== 'errors';
      });
    } catch (err) {
      logger.error({ err }, 'Error reading IPC base directory');
      setTimeout(processIpcFiles, IPC_POLL_INTERVAL);
      return;
    }

    for (const sourceGroup of groupFolders) {
      const isMain = sourceGroup === MAIN_GROUP_FOLDER;
      const messagesDir = path.join(ipcBaseDir, sourceGroup, 'messages');
      const tasksDir = path.join(ipcBaseDir, sourceGroup, 'tasks');

      // Process messages from this group's IPC directory
      try {
        if (fs.existsSync(messagesDir)) {
          const messageFiles = fs
            .readdirSync(messagesDir)
            .filter((f) => f.endsWith('.json'));
          for (const file of messageFiles) {
            const filePath = path.join(messagesDir, file);
            try {
              const data = JSON.parse(fs.readFileSync(filePath, 'utf-8'));
              if (data.type === 'message' && data.chatJid && data.text) {
                // Authorization: verify this group can send to this chatJid
                const targetGroup = registeredGroups[data.chatJid];
                if (
                  isMain ||
                  (targetGroup && targetGroup.folder === sourceGroup)
                ) {
                  await sendMessage(
                    data.chatJid,
                    `${ASSISTANT_NAME}: ${data.text}`,
                  );
                  logger.info(
                    { chatJid: data.chatJid, sourceGroup },
                    'IPC message sent',
                  );
                } else {
                  logger.warn(
                    { chatJid: data.chatJid, sourceGroup },
                    'Unauthorized IPC message attempt blocked',
                  );
                }
              }
              fs.unlinkSync(filePath);
            } catch (err) {
              logger.error(
                { file, sourceGroup, err },
                'Error processing IPC message',
              );
              const errorDir = path.join(ipcBaseDir, 'errors');
              fs.mkdirSync(errorDir, { recursive: true });
              fs.renameSync(
                filePath,
                path.join(errorDir, `${sourceGroup}-${file}`),
              );
            }
          }
        }
      } catch (err) {
        logger.error(
          { err, sourceGroup },
          'Error reading IPC messages directory',
        );
      }

      // Process tasks from this group's IPC directory
      try {
        if (fs.existsSync(tasksDir)) {
          const taskFiles = fs
            .readdirSync(tasksDir)
            .filter((f) => f.endsWith('.json'));
          for (const file of taskFiles) {
            const filePath = path.join(tasksDir, file);
            try {
              const data = JSON.parse(fs.readFileSync(filePath, 'utf-8'));
              // Pass source group identity to processTaskIpc for authorization
              await processTaskIpc(data, sourceGroup, isMain);
              fs.unlinkSync(filePath);
            } catch (err) {
              logger.error(
                { file, sourceGroup, err },
                'Error processing IPC task',
              );
              const errorDir = path.join(ipcBaseDir, 'errors');
              fs.mkdirSync(errorDir, { recursive: true });
              fs.renameSync(
                filePath,
                path.join(errorDir, `${sourceGroup}-${file}`),
              );
            }
          }
        }
      } catch (err) {
        logger.error({ err, sourceGroup }, 'Error reading IPC tasks directory');
      }
    }

    setTimeout(processIpcFiles, IPC_POLL_INTERVAL);
  };

  processIpcFiles();
  logger.info('IPC watcher started (per-group namespaces)');
}

async function processTaskIpc(
  data: {
    type: string;
    taskId?: string;
    prompt?: string;
    schedule_type?: string;
    schedule_value?: string;
    context_mode?: string;
    groupFolder?: string;
    chatJid?: string;
    // For register_group
    jid?: string;
    name?: string;
    folder?: string;
    trigger?: string;
    containerConfig?: RegisteredGroup['containerConfig'];
  },
  sourceGroup: string, // Verified identity from IPC directory
  isMain: boolean, // Verified from directory path
): Promise<void> {
  // Import db functions dynamically to avoid circular deps
  const {
    createTask,
    updateTask,
    deleteTask,
    getTaskById: getTask,
  } = await import('./db.js');
  const { CronExpressionParser } = await import('cron-parser');

  switch (data.type) {
    case 'schedule_task':
      if (
        data.prompt &&
        data.schedule_type &&
        data.schedule_value &&
        data.groupFolder
      ) {
        // Authorization: non-main groups can only schedule for themselves
        const targetGroup = data.groupFolder;
        if (!isMain && targetGroup !== sourceGroup) {
          logger.warn(
            { sourceGroup, targetGroup },
            'Unauthorized schedule_task attempt blocked',
          );
          break;
        }

        // Resolve the correct JID for the target group (don't trust IPC payload)
        const targetJid = Object.entries(registeredGroups).find(
          ([, group]) => group.folder === targetGroup,
        )?.[0];

        if (!targetJid) {
          logger.warn(
            { targetGroup },
            'Cannot schedule task: target group not registered',
          );
          break;
        }

        const scheduleType = data.schedule_type as 'cron' | 'interval' | 'once';

        let nextRun: string | null = null;
        if (scheduleType === 'cron') {
          try {
            const interval = CronExpressionParser.parse(data.schedule_value, {
              tz: TIMEZONE,
            });
            nextRun = interval.next().toISOString();
          } catch {
            logger.warn(
              { scheduleValue: data.schedule_value },
              'Invalid cron expression',
            );
            break;
          }
        } else if (scheduleType === 'interval') {
          const ms = parseInt(data.schedule_value, 10);
          if (isNaN(ms) || ms <= 0) {
            logger.warn(
              { scheduleValue: data.schedule_value },
              'Invalid interval',
            );
            break;
          }
          nextRun = new Date(Date.now() + ms).toISOString();
        } else if (scheduleType === 'once') {
          const scheduled = new Date(data.schedule_value);
          if (isNaN(scheduled.getTime())) {
            logger.warn(
              { scheduleValue: data.schedule_value },
              'Invalid timestamp',
            );
            break;
          }
          nextRun = scheduled.toISOString();
        }

        const taskId = `task-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
        const contextMode =
          data.context_mode === 'group' || data.context_mode === 'isolated'
            ? data.context_mode
            : 'isolated';
        createTask({
          id: taskId,
          group_folder: targetGroup,
          chat_jid: targetJid,
          prompt: data.prompt,
          schedule_type: scheduleType,
          schedule_value: data.schedule_value,
          context_mode: contextMode,
          next_run: nextRun,
          status: 'active',
          created_at: new Date().toISOString(),
        });
        logger.info(
          { taskId, sourceGroup, targetGroup, contextMode },
          'Task created via IPC',
        );
      }
      break;

    case 'pause_task':
      if (data.taskId) {
        const task = getTask(data.taskId);
        if (task && (isMain || task.group_folder === sourceGroup)) {
          updateTask(data.taskId, { status: 'paused' });
          logger.info(
            { taskId: data.taskId, sourceGroup },
            'Task paused via IPC',
          );
        } else {
          logger.warn(
            { taskId: data.taskId, sourceGroup },
            'Unauthorized task pause attempt',
          );
        }
      }
      break;

    case 'resume_task':
      if (data.taskId) {
        const task = getTask(data.taskId);
        if (task && (isMain || task.group_folder === sourceGroup)) {
          updateTask(data.taskId, { status: 'active' });
          logger.info(
            { taskId: data.taskId, sourceGroup },
            'Task resumed via IPC',
          );
        } else {
          logger.warn(
            { taskId: data.taskId, sourceGroup },
            'Unauthorized task resume attempt',
          );
        }
      }
      break;

    case 'cancel_task':
      if (data.taskId) {
        const task = getTask(data.taskId);
        if (task && (isMain || task.group_folder === sourceGroup)) {
          deleteTask(data.taskId);
          logger.info(
            { taskId: data.taskId, sourceGroup },
            'Task cancelled via IPC',
          );
        } else {
          logger.warn(
            { taskId: data.taskId, sourceGroup },
            'Unauthorized task cancel attempt',
          );
        }
      }
      break;

    case 'refresh_groups':
      // Only main group can request a refresh
      if (isMain) {
        logger.info(
          { sourceGroup },
          'Group metadata refresh requested via IPC',
        );
        await syncGroupMetadata(true);
        // Write updated snapshot immediately
        const availableGroups = getAvailableGroups();
        const { writeGroupsSnapshot: writeGroups } =
          await import('./container-runner.js');
        writeGroups(
          sourceGroup,
          true,
          availableGroups,
          new Set(Object.keys(registeredGroups)),
        );
      } else {
        logger.warn(
          { sourceGroup },
          'Unauthorized refresh_groups attempt blocked',
        );
      }
      break;

    case 'register_group':
      // Only main group can register new groups
      if (!isMain) {
        logger.warn(
          { sourceGroup },
          'Unauthorized register_group attempt blocked',
        );
        break;
      }
      if (data.jid && data.name && data.folder && data.trigger) {
        registerGroup(data.jid, {
          name: data.name,
          folder: data.folder,
          trigger: data.trigger,
          added_at: new Date().toISOString(),
          containerConfig: data.containerConfig,
        });
      } else {
        logger.warn(
          { data },
          'Invalid register_group request - missing required fields',
        );
      }
      break;

    default:
      logger.warn({ type: data.type }, 'Unknown IPC task type');
  }
}

async function connectWhatsApp(): Promise<void> {
  const authDir = path.join(STORE_DIR, 'auth');
  fs.mkdirSync(authDir, { recursive: true });

  const { state, saveCreds } = await useMultiFileAuthState(authDir);

  const proxyUrl = process.env.HTTPS_PROXY || process.env.HTTP_PROXY || process.env.http_proxy;
  const agent = proxyUrl ? new HttpsProxyAgent(proxyUrl) : undefined;
  const fetchAgent = proxyUrl
    ? new UndiciProxyAgent({ uri: proxyUrl, connectTimeout: MEDIA_DOWNLOAD_CONNECT_TIMEOUT_MS })
    : undefined;
  if (agent) logger.info({ proxyUrl }, 'Using proxy for WhatsApp connection');

  sock = makeWASocket({
    auth: {
      creds: state.creds,
      keys: makeCacheableSignalKeyStore(state.keys, logger),
    },
    printQRInTerminal: false,
    logger,
    browser: ['NanoClaw', 'Chrome', '1.0.0'],
    agent,
    fetchAgent: fetchAgent as any,
  });

  sock.ev.on('connection.update', (update) => {
    const { connection, lastDisconnect, qr } = update;

    if (qr) {
      const msg =
        'WhatsApp authentication required. Run /setup in Claude Code.';
      logger.error(msg);
      exec(
        `osascript -e 'display notification "${msg}" with title "NanoClaw" sound name "Basso"'`,
      );
      setTimeout(() => process.exit(1), 1000);
    }

    if (connection === 'close') {
      const reason = (lastDisconnect?.error as any)?.output?.statusCode;
      const shouldReconnect = reason !== DisconnectReason.loggedOut;
      logger.info({ reason, shouldReconnect }, 'Connection closed');

      if (shouldReconnect) {
        logger.info('Reconnecting...');
        connectWhatsApp();
      } else {
        logger.info('Logged out. Run /setup to re-authenticate.');
        process.exit(0);
      }
    } else if (connection === 'open') {
      logger.info('Connected to WhatsApp');

      // Deliver avatar responses that arrived after the initial 5-min timeout
      startLateResponseHandler(async (chatJid, response) => {
        if (response.text) {
          await sendMessage(chatJid, `${ASSISTANT_NAME}: ${response.text}`);
        }
        for (const filePath of response.attachments) {
          try {
            const sentMediaMsgId = await sendMediaMessage(sock, chatJid, filePath);
            rememberOutboundMessageId(sentMediaMsgId);
          } catch (err) {
            logger.error({ chatJid, filePath, err }, 'Failed to send late media attachment');
          }
        }
      });

      // Start approval handler for WhatsApp poll-based permission requests
      const meId = sock.user?.id || '';
      startApprovalHandler(sock, meId);

      // Build LID to phone mapping from auth state for self-chat translation
      if (sock.user) {
        const phoneUser = sock.user.id.split(':')[0];
        const lidUser = sock.user.lid?.split(':')[0];
        if (lidUser && phoneUser) {
          lidToPhoneMap[lidUser] = `${phoneUser}@s.whatsapp.net`;
          logger.debug({ lidUser, phoneUser }, 'LID to phone mapping set');
        }
      }
      
      // Sync group metadata on startup (respects 24h cache)
      syncGroupMetadata().catch((err) =>
        logger.error({ err }, 'Initial group sync failed'),
      );
      // Set up daily sync timer (only once)
      if (!groupSyncTimerStarted) {
        groupSyncTimerStarted = true;
        setInterval(() => {
          syncGroupMetadata().catch((err) =>
            logger.error({ err }, 'Periodic group sync failed'),
          );
        }, GROUP_SYNC_INTERVAL_MS);
      }
      startSchedulerLoop({
        sendMessage,
        registeredGroups: () => registeredGroups,
        getSessions: () => sessions,
      });
      startIpcWatcher();
      startMessageLoop();
    }
  });

  sock.ev.on('creds.update', saveCreds);

  sock.ev.on('messages.upsert', async ({ messages }) => {
    for (const msg of messages) {
      if (!msg.message) continue;
      const rawJid = msg.key.remoteJid;
      if (!rawJid || rawJid === 'status@broadcast') continue;

      const meId = sock.user?.id || '';

      // Ignore helper instruction echoes sent by this process
      if (shouldIgnoreApprovalMessage(msg)) continue;
      pruneOutboundEchoIds();
      if (shouldIgnoreOutboundEcho(msg)) continue;

      // Intercept poll votes for approval polls before normal processing
      const pollContent = extractMessageContent(msg.message);
      if (pollContent?.pollUpdateMessage) {
        const handled = handlePollVote(msg, meId);
        if (handled) continue; // Our approval poll — skip normal message processing
      }

      // Translate LID JID to phone JID if applicable
      const chatJid = translateJid(rawJid);

      // Intercept numeric fallback replies (1/2/3/4) for active approvals
      const handledTextApproval = handleApprovalTextReply(msg, meId, chatJid);
      if (handledTextApproval) continue;

      const incomingClass = classifyIncomingMessage(msg);
      if (incomingClass !== 'conversation') {
        logger.debug(
          { chatJid, msgId: msg.key.id, incomingClass },
          'Skipping non-conversational incoming message',
        );
        continue;
      }

      const timestamp = new Date(
        Number(msg.messageTimestamp) * 1000,
      ).toISOString();

      // Always store chat metadata for group discovery
      storeChatMetadata(chatJid, timestamp);

      // Only store full message content for registered groups
      if (registeredGroups[chatJid]) {
        // Download media if present
        let mediaPath: string | null = null;
        let mediaType: string | null = null;
        const mediaInfo = getMediaInfo(msg);
        if (mediaInfo) {
          const downloadOpts: any = fetchAgent ? { options: { dispatcher: fetchAgent } } : {};
          const ctx: any = {
            logger,
            reuploadRequest: (m: any) => sock.updateMediaMessage(m),
          };

          for (let attempt = 0; attempt < MEDIA_DOWNLOAD_RETRY_DELAYS_MS.length; attempt++) {
            const delayMs = MEDIA_DOWNLOAD_RETRY_DELAYS_MS[attempt];
            if (delayMs > 0)
              await new Promise((resolve) => setTimeout(resolve, delayMs));

            try {
              const buffer = (await downloadMediaMessage(
                msg,
                'buffer',
                downloadOpts,
                ctx,
              )) as Buffer;
              mediaPath = saveWhatsAppMedia(buffer, mediaInfo.filename);
              mediaType = mediaInfo.type;
              break;
            } catch (err) {
              const retryable = isRetryableMediaDownloadError(err);
              const isLast = attempt === MEDIA_DOWNLOAD_RETRY_DELAYS_MS.length - 1;

              logger.warn(
                {
                  err,
                  chatJid,
                  rawJid,
                  messageId: msg.key.id,
                  attempt: attempt + 1,
                  attempts: MEDIA_DOWNLOAD_RETRY_DELAYS_MS.length,
                  retryable,
                  proxyEnabled: Boolean(proxyUrl),
                  mediaKind: mediaInfo.type,
                  filename: mediaInfo.filename,
                },
                'Failed to download media',
              );

              if (!retryable || isLast) break;
            }
          }
        }

        storeMessage(
          msg,
          chatJid,
          msg.key.fromMe || false,
          msg.pushName || undefined,
          mediaPath,
          mediaType,
        );
      }
    }
  });
}

async function startMessageLoop(): Promise<void> {
  if (messageLoopRunning) {
    logger.debug('Message loop already running, skipping duplicate start');
    return;
  }
  messageLoopRunning = true;
  logger.info(`NanoClaw running (trigger: @${ASSISTANT_NAME})`);

  while (true) {
    try {
      const jids = Object.keys(registeredGroups);
      const { messages } = getNewMessages(jids, lastTimestamp, ASSISTANT_NAME);

      if (messages.length > 0)
        logger.info({ count: messages.length }, 'New messages');
      for (const msg of messages) {
        const messageKey = buildMessageBoundaryKey(msg);
        if (
          msg.timestamp === lastTimestamp &&
          boundaryMessageKeys.has(messageKey)
        ) {
          logger.debug(
            {
              reason: 'boundary_replay_skip',
              messageKey,
              timestamp: msg.timestamp,
              chatJid: msg.chat_jid,
              msgId: msg.id,
            },
            'Skipping replayed boundary message after restart',
          );
          continue;
        }

        try {
          await processMessage(msg);

          if (msg.timestamp > lastTimestamp) {
            lastTimestamp = msg.timestamp;
            boundaryMessageKeys = new Set<string>();
          }
          if (msg.timestamp === lastTimestamp) {
            addBoundaryMessageKey(messageKey);
          }

          saveState();
        } catch (err) {
          logger.error(
            { err, msg: msg.id },
            'Error processing message, will retry',
          );
          // Stop processing this batch - failed message will be retried next loop
          break;
        }
      }
    } catch (err) {
      logger.error({ err }, 'Error in message loop');
    }
    await new Promise((resolve) => setTimeout(resolve, POLL_INTERVAL));
  }
}

let containerSystemAvailable = false;

function ensureContainerSystemRunning(): void {
  try {
    execSync('container system status', { stdio: 'pipe' });
    containerSystemAvailable = true;
    logger.debug('Apple Container system already running');
  } catch {
    logger.info('Starting Apple Container system...');
    try {
      execSync('container system start', { stdio: 'pipe', timeout: 30000 });
      containerSystemAvailable = true;
      logger.info('Apple Container system started');
    } catch (err) {
      logger.warn({ err }, 'Apple Container system not available. Container agents disabled; avatar-forwarding groups will still work.');
      containerSystemAvailable = false;
    }
  }
}

// Baileys creates internal ReadStreams for media encryption that emit unhandled
// 'error' events when uploads fail (temp file already cleaned up). Prevent crash.
process.on('uncaughtException', (err: NodeJS.ErrnoException) => {
  if (err.code === 'ENOENT' && err.syscall === 'open' && err.path?.includes('-enc')) {
    logger.warn({ path: err.path }, 'Ignored baileys temp file cleanup error');
    return;
  }
  logger.error({ err }, 'Uncaught exception');
  process.exit(1);
});

async function main(): Promise<void> {
  ensureContainerSystemRunning();
  initDatabase();
  logger.info('Database initialized');
  cleanupStaleFiles();
  loadState();
  await connectWhatsApp();
}

main().catch((err) => {
  logger.error({ err }, 'Failed to start NanoClaw');
  process.exit(1);
});
