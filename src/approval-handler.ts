import { createHash, randomBytes } from 'crypto';
import fs from 'fs';
import os from 'os';
import path from 'path';

import {
  extractMessageContent,
  getKeyAuthor,
  jidNormalizedUser,
  proto,
  type WASocket,
} from '@whiskeysockets/baileys';
import { decryptPollVote } from '@whiskeysockets/baileys/lib/Utils/process-message.js';

import { logger } from './logger.js';

// IPC directories (shared with Mate-Engine's ApprovalForwarder.cs)
const APPROVAL_BASE = path.join(os.homedir(), '.mate-engine', 'ipc', 'whatsapp', 'approvals');
const REQUESTS_DIR = path.join(APPROVAL_BASE, 'requests');
const RESPONSES_DIR = path.join(APPROVAL_BASE, 'responses');

const POLL_INTERVAL_MS = 1000;
const HELPER_MESSAGE_TTL_MS = 10 * 60 * 1000;

// Poll option labels
const OPTION_ACCEPT = '✅ Approve';
const OPTION_ACCEPT_SESSION = '✅ Approve for session';
const OPTION_DENY = '❌ Deny';
const OPTION_CANCEL = '🛑 Cancel turn';

const FALLBACK_INSTRUCTION_TEXT = [
  'If poll tap does not work, reply with a number:',
  '1 Approve',
  '2 Approve for session',
  '3 Deny',
  '4 Cancel turn',
].join('\n');

// Map option text to decision strings
const OPTION_TO_DECISION: Record<string, string> = {
  [OPTION_ACCEPT]: 'accept',
  [OPTION_ACCEPT_SESSION]: 'acceptForSession',
  [OPTION_DENY]: 'decline',
  [OPTION_CANCEL]: 'cancel',
};

const DIGIT_TO_DECISION: Record<string, string> = {
  '1': 'accept',
  '2': 'acceptForSession',
  '3': 'decline',
  '4': 'cancel',
};

const POLL_OPTIONS = [OPTION_ACCEPT, OPTION_ACCEPT_SESSION, OPTION_DENY, OPTION_CANCEL];

interface ApprovalRequest {
  id: string;
  approvalType: string;
  groupFolder: string;
  chatJid: string;
  codexRequestId: string;
  reason?: string;
  command?: string;
  cwd?: string;
  grantRoot?: string;
  avatarDisplayName: string;
  timeoutAt?: string;
}

interface PendingPoll {
  approvalId: string;
  chatJid: string;
  pollMsgId: string;
  messageSecret: Uint8Array;
  optionHashes: Map<string, string>; // hex SHA256 hash → decision
  createdAt: number;
  fallbackSentAt?: number;
}

// Tracking maps
const pendingPolls = new Map<string, PendingPoll>(); // approvalId → poll
const pollMsgIdToApproval = new Map<string, string>(); // pollMsgId → approvalId
const activeApprovalByChat = new Map<string, string>(); // chatJid → approvalId
const queuedApprovalsByChat = new Map<string, ApprovalRequest[]>(); // chatJid → queued approvals
const approvalIdToChat = new Map<string, string>(); // approvalId → chatJid

// Echo-suppression for helper instruction messages sent by NanoClaw itself
const helperMessageIds = new Map<string, number>(); // msgId -> expiresAt
const helperTextEchoByChat = new Map<string, number[]>(); // chatJid -> expiry list

let handlerSock: WASocket | null = null;
let running = false;
let selfIdentityHints: string[] = [];

function sha256hex(buf: Buffer): string {
  return createHash('sha256').update(buf).digest().toString('hex');
}

function uniqueStrings(values: Array<string | null | undefined>): string[] {
  const out: string[] = [];
  const seen = new Set<string>();
  for (const value of values) {
    if (!value) continue;
    const trimmed = value.trim();
    if (!trimmed || seen.has(trimmed)) continue;
    seen.add(trimmed);
    out.push(trimmed);
  }
  return out;
}

function stripDevice(jid: string | null | undefined): string | null {
  if (!jid) return null;
  const at = jid.indexOf('@');
  if (at < 0) return null;
  const local = jid.slice(0, at);
  const server = jid.slice(at + 1);
  const noDevice = local.split(':')[0];
  return `${noDevice}@${server}`;
}

function buildSelfIdentityCandidates(meId: string): string[] {
  const sockUser = handlerSock?.user;
  return uniqueStrings([
    meId,
    meId ? jidNormalizedUser(meId) : null,
    stripDevice(meId),
    sockUser?.id,
    sockUser?.id ? jidNormalizedUser(sockUser.id) : null,
    stripDevice(sockUser?.id),
    sockUser?.lid,
    sockUser?.lid ? jidNormalizedUser(sockUser.lid) : null,
    stripDevice(sockUser?.lid),
  ]);
}

function getSelfIdentityCandidates(meId: string): string[] {
  return uniqueStrings([...buildSelfIdentityCandidates(meId), ...selfIdentityHints]);
}

function refreshSelfIdentityHints(meId: string): void {
  selfIdentityHints = buildSelfIdentityCandidates(meId);
}

function getKeyCandidates(key: proto.IMessageKey | null | undefined, meId: string): string[] {
  if (!key) return [];

  const base = key as proto.IMessageKey & {
    participantAlt?: string | null;
    remoteJidAlt?: string | null;
  };

  const rawCandidates = uniqueStrings([
    getKeyAuthor(key, meId),
    base.participantAlt,
    base.remoteJidAlt,
    key.participant,
    key.remoteJid,
  ]);

  const normalizedCandidates = rawCandidates.map((jid) => jidNormalizedUser(jid));
  const strippedCandidates = rawCandidates.map((jid) => stripDevice(jid));
  return uniqueStrings([...rawCandidates, ...normalizedCandidates, ...strippedCandidates]);
}

function getMessageText(content: proto.IMessage | undefined): string | null {
  if (!content) return null;
  if (typeof content.conversation === 'string' && content.conversation.trim()) {
    return content.conversation;
  }
  const extendedText = content.extendedTextMessage?.text;
  if (typeof extendedText === 'string' && extendedText.trim()) {
    return extendedText;
  }
  return null;
}

function parseNumericDecision(text: string): string | null {
  const trimmed = text.trim();
  return DIGIT_TO_DECISION[trimmed] || null;
}

function rememberHelperMessageId(messageId: string | null | undefined): void {
  if (!messageId) return;
  helperMessageIds.set(messageId, Date.now() + HELPER_MESSAGE_TTL_MS);
}

function rememberHelperTextEcho(chatJid: string): void {
  const list = helperTextEchoByChat.get(chatJid) || [];
  list.push(Date.now() + HELPER_MESSAGE_TTL_MS);
  helperTextEchoByChat.set(chatJid, list);
}

function pruneHelperEchoState(now = Date.now()): void {
  for (const [id, expiresAt] of helperMessageIds) {
    if (expiresAt <= now) helperMessageIds.delete(id);
  }

  for (const [chatJid, expiries] of helperTextEchoByChat) {
    const alive = expiries.filter((t) => t > now);
    if (alive.length > 0) helperTextEchoByChat.set(chatJid, alive);
    else helperTextEchoByChat.delete(chatJid);
  }
}

function consumeHelperTextEcho(chatJid: string, now = Date.now()): boolean {
  const expiries = helperTextEchoByChat.get(chatJid);
  if (!expiries || expiries.length === 0) return false;

  const alive = expiries.filter((t) => t > now);
  if (alive.length === 0) {
    helperTextEchoByChat.delete(chatJid);
    return false;
  }

  alive.shift();
  if (alive.length > 0) helperTextEchoByChat.set(chatJid, alive);
  else helperTextEchoByChat.delete(chatJid);
  return true;
}

/**
 * Ignore NanoClaw helper text messages when they echo back into incoming stream.
 */
export function shouldIgnoreApprovalMessage(msg: proto.IWebMessageInfo): boolean {
  const now = Date.now();
  pruneHelperEchoState(now);

  const msgId = msg.key?.id;
  if (msgId) {
    const expiresAt = helperMessageIds.get(msgId);
    if (expiresAt && expiresAt > now) {
      logger.info({ msgId }, 'Ignoring approval helper message echo by id');
      return true;
    }
  }

  const chatJid = jidNormalizedUser(msg.key?.remoteJid || '');
  if (!chatJid) return false;

  const content = extractMessageContent(msg.message);
  const text = getMessageText(content || undefined);
  if (!text) return false;

  if (text.trim() === FALLBACK_INSTRUCTION_TEXT && consumeHelperTextEcho(chatJid, now)) {
    logger.info({ chatJid }, 'Ignoring approval helper message echo by text');
    return true;
  }

  return false;
}

/**
 * Pre-compute SHA256 hashes for each poll option.
 * Baileys stores selected options as SHA256(optionText) buffers.
 */
function buildOptionHashes(): Map<string, string> {
  const map = new Map<string, string>();
  for (const [text, decision] of Object.entries(OPTION_TO_DECISION)) {
    const hash = sha256hex(Buffer.from(text));
    map.set(hash, decision);
  }
  return map;
}

/**
 * Build the poll question text from an approval request.
 * Truncated to ~200 chars for WhatsApp display.
 */
function buildPollName(request: {
  approvalType: string;
  avatarDisplayName: string;
  command?: string;
  reason?: string;
  grantRoot?: string;
}): string {
  const avatar = request.avatarDisplayName || 'Avatar';

  let detail = '';
  if (request.approvalType === 'commandExecution') {
    detail = request.command || request.reason || 'run command';
  } else if (request.approvalType === 'fileChange') {
    detail = request.reason || request.grantRoot || 'modify files';
  } else {
    detail = request.reason || 'perform action';
  }

  const prefix = `⚠️ ${avatar}: `;
  const maxDetail = 200 - prefix.length;
  if (detail.length > maxDetail) {
    detail = detail.slice(0, maxDetail - 3) + '...';
  }
  return prefix + detail;
}

/**
 * Write an approval response to IPC for Mate-Engine to pick up.
 */
function writeApprovalResponse(approvalId: string, decision: string): void {
  fs.mkdirSync(RESPONSES_DIR, { recursive: true });
  const data = {
    id: approvalId,
    type: 'approval_response',
    decision,
  };
  const filename = `${approvalId}.json`;
  const filePath = path.join(RESPONSES_DIR, filename);
  const tempPath = `${filePath}.tmp`;
  fs.writeFileSync(tempPath, JSON.stringify(data, null, 2));
  fs.renameSync(tempPath, filePath);
  logger.info({ approvalId, decision }, 'Wrote approval response');
}

function removeRequestFile(approvalId: string): void {
  try {
    const reqFile = path.join(REQUESTS_DIR, `${approvalId}.json`);
    if (fs.existsSync(reqFile)) fs.unlinkSync(reqFile);
  } catch {
    // ignore
  }
}

/**
 * Clean up tracking state for a completed approval.
 * Returns chat JID if known.
 */
function cleanup(approvalId: string): string | null {
  const poll = pendingPolls.get(approvalId);
  if (poll) {
    pollMsgIdToApproval.delete(poll.pollMsgId);
    pendingPolls.delete(approvalId);
  }

  const chatJid = approvalIdToChat.get(approvalId) || poll?.chatJid || null;
  if (chatJid && activeApprovalByChat.get(chatJid) === approvalId) {
    activeApprovalByChat.delete(chatJid);
  }
  approvalIdToChat.delete(approvalId);

  removeRequestFile(approvalId);
  return chatJid;
}

function enqueueApproval(request: ApprovalRequest): void {
  if (!request.chatJid) {
    logger.warn({ approvalId: request.id }, 'Approval request missing chatJid, auto-declining');
    writeApprovalResponse(request.id, 'decline');
    removeRequestFile(request.id);
    return;
  }

  const activeApprovalId = activeApprovalByChat.get(request.chatJid);
  if (activeApprovalId) {
    const queue = queuedApprovalsByChat.get(request.chatJid) || [];
    queue.push(request);
    queuedApprovalsByChat.set(request.chatJid, queue);
    approvalIdToChat.set(request.id, request.chatJid);
    logger.info(
      { approvalId: request.id, chatJid: request.chatJid, activeApprovalId, queueLength: queue.length },
      'Queued approval request behind active chat approval',
    );
    return;
  }

  activeApprovalByChat.set(request.chatJid, request.id);
  approvalIdToChat.set(request.id, request.chatJid);
  void processApprovalRequest(request);
}

async function activateNextApproval(chatJid: string): Promise<void> {
  if (activeApprovalByChat.has(chatJid)) return;

  const queue = queuedApprovalsByChat.get(chatJid);
  if (!queue || queue.length === 0) {
    queuedApprovalsByChat.delete(chatJid);
    return;
  }

  while (queue.length > 0) {
    const next = queue.shift()!;
    if (queue.length === 0) queuedApprovalsByChat.delete(chatJid);

    activeApprovalByChat.set(chatJid, next.id);
    approvalIdToChat.set(next.id, chatJid);
    void processApprovalRequest(next);
    return;
  }
}

function finalizeApproval(
  approvalId: string,
  decision: string,
  source: 'poll' | 'text' | 'send_error',
): void {
  writeApprovalResponse(approvalId, decision);
  const chatJid = cleanup(approvalId);
  logger.info({ approvalId, decision, source, chatJid }, 'Finalized approval decision');
  if (chatJid) {
    void activateNextApproval(chatJid);
  }
}

/**
 * Drop a pending approval without writing an IPC response.
 * Used when another process already resolved/cancelled the request externally.
 */
function dropApprovalWithoutResponse(approvalId: string, source: 'external_cancel'): void {
  const chatJid = cleanup(approvalId);
  logger.info({ approvalId, source, chatJid }, 'Dropped pending approval without response');
  if (chatJid) {
    void activateNextApproval(chatJid);
  }
}

/**
 * Process a new approval request from IPC: send a WhatsApp poll.
 */
async function processApprovalRequest(request: ApprovalRequest): Promise<void> {
  if (!handlerSock || !request.chatJid) {
    logger.warn({ approvalId: request.id }, 'Cannot send poll: no socket or chatJid');
    finalizeApproval(request.id, 'decline', 'send_error');
    return;
  }

  const generatedMessageSecret = randomBytes(32);
  const pollName = buildPollName(request);
  const optionHashes = buildOptionHashes();

  try {
    const sentMsg = await handlerSock.sendMessage(request.chatJid, {
      poll: {
        name: pollName,
        values: POLL_OPTIONS,
        selectableCount: 1,
        messageSecret: generatedMessageSecret,
      },
    });

    const pollMsgId = sentMsg?.key?.id;
    if (!pollMsgId) {
      logger.error({ approvalId: request.id }, 'Failed to get poll message ID');
      finalizeApproval(request.id, 'decline', 'send_error');
      return;
    }

    const sentSecret = sentMsg?.message?.messageContextInfo?.messageSecret;
    const messageSecret = sentSecret && sentSecret.length > 0
      ? Buffer.from(sentSecret)
      : generatedMessageSecret;

    const pending: PendingPoll = {
      approvalId: request.id,
      chatJid: request.chatJid,
      pollMsgId,
      messageSecret,
      optionHashes,
      createdAt: Date.now(),
    };

    pendingPolls.set(request.id, pending);
    pollMsgIdToApproval.set(pollMsgId, request.id);
    rememberHelperMessageId(pollMsgId);

    logger.info(
      {
        approvalId: request.id,
        pollMsgId,
        chatJid: request.chatJid,
        pollEncKeySource: sentSecret && sentSecret.length > 0 ? 'sent_message' : 'local_generated',
      },
      'Sent approval poll to WhatsApp',
    );

  } catch (err) {
    logger.error({ approvalId: request.id, err }, 'Failed to send approval poll');
    finalizeApproval(request.id, 'decline', 'send_error');
  }
}

/**
 * Handle a poll vote message. Returns true if the vote was for one of our approval polls.
 */
export function handlePollVote(msg: proto.IWebMessageInfo, meId: string): boolean {
  refreshSelfIdentityHints(meId);

  const content = extractMessageContent(msg.message);
  if (!content?.pollUpdateMessage) return false;

  const creationMsgKey = content.pollUpdateMessage.pollCreationMessageKey;
  const pollMsgId = creationMsgKey?.id;
  if (!pollMsgId) return false;

  const approvalId = pollMsgIdToApproval.get(pollMsgId);
  if (!approvalId) return false;

  const pending = pendingPolls.get(approvalId);
  if (!pending) return false;

  const vote = content.pollUpdateMessage.vote;
  if (!vote) {
    logger.warn({ approvalId, pollMsgId }, 'Poll update message missing vote payload');
    return true;
  }

  const selfCandidates = getSelfIdentityCandidates(meId);
  const voterCandidates = uniqueStrings([...getKeyCandidates(msg.key, meId), ...selfCandidates]);
  const creatorCandidates = uniqueStrings([...getKeyCandidates(creationMsgKey, meId), ...selfCandidates]);

  let voteMsg: ReturnType<typeof decryptPollVote> | null = null;
  let usedVoterJid = '';
  let usedPollCreatorJid = '';
  let attempts = 0;
  let lastError: string | undefined;

  for (const pollCreatorJid of creatorCandidates) {
    for (const voterJid of voterCandidates) {
      attempts += 1;
      try {
        voteMsg = decryptPollVote(vote, {
          pollCreatorJid,
          pollMsgId,
          pollEncKey: pending.messageSecret,
          voterJid,
        });
        usedPollCreatorJid = pollCreatorJid;
        usedVoterJid = voterJid;
        break;
      } catch (err) {
        lastError = err instanceof Error ? err.message : String(err);
      }
    }
    if (voteMsg) break;
  }

  if (!voteMsg) {
    const fromMe = Boolean(msg.key?.fromMe);
    const alreadySentFallback = Boolean(pending.fallbackSentAt);

    logger.error(
      {
        approvalId,
        pollMsgId,
        attempts,
        voterCandidates,
        creatorCandidates,
        selfCandidates,
        lastError,
        fromMe,
        alreadySentFallback,
      },
      'Failed to decrypt poll vote',
    );

    const shouldSendFallback = attempts > 0 && !fromMe && !alreadySentFallback;

    // Send numeric fallback only for true user decrypt failures (once per approval).
    if (shouldSendFallback && handlerSock && pending.chatJid) {
      pending.fallbackSentAt = Date.now();
      handlerSock.sendMessage(pending.chatJid, { text: FALLBACK_INSTRUCTION_TEXT })
        .then((helperMsg) => {
          rememberHelperMessageId(helperMsg?.key?.id);
          rememberHelperTextEcho(pending.chatJid);
        })
        .catch((err) => {
          logger.warn({ approvalId, err }, 'Failed to send fallback instructions');
        });
    } else if (!shouldSendFallback) {
      logger.debug(
        { approvalId, pollMsgId, fromMe, alreadySentFallback },
        'Skipping fallback instructions for poll decrypt failure',
      );
    }

    return true;
  }

  logger.info({ approvalId, pollMsgId, attempts, usedPollCreatorJid, usedVoterJid }, 'Poll vote decrypted');

  for (const selectedHash of voteMsg.selectedOptions || []) {
    const hash = Buffer.from(selectedHash).toString('hex');
    const decision = pending.optionHashes.get(hash);
    if (decision) {
      logger.info({ approvalId, decision, voter: usedVoterJid }, 'Poll vote received');
      finalizeApproval(approvalId, decision, 'poll');
      return true;
    }
  }

  logger.warn({ approvalId }, 'Poll vote did not match any known option');
  return true;
}

/**
 * Handle numeric text fallback (1/2/3/4) for the active chat approval.
 * Returns true when the message is consumed as an approval decision.
 */
export function handleApprovalTextReply(
  msg: proto.IWebMessageInfo,
  meId: string,
  chatJidHint?: string,
): boolean {
  void meId;

  const content = extractMessageContent(msg.message);
  if (!content || content.pollUpdateMessage) return false;

  const text = getMessageText(content);
  if (!text) return false;

  const decision = parseNumericDecision(text);
  if (!decision) return false;

  const chatJid = chatJidHint || jidNormalizedUser(msg.key?.remoteJid || '');
  if (!chatJid) return false;

  const approvalId = activeApprovalByChat.get(chatJid);
  if (!approvalId) {
    logger.debug({ chatJid, text }, 'Ignoring numeric reply: no active approval for chat');
    return false;
  }

  logger.info({ approvalId, chatJid, text, decision }, 'Approval decided via numeric text fallback');
  finalizeApproval(approvalId, decision, 'text');
  return true;
}

/**
 * Check whether an approval request is already tracked (active or queued).
 */
function isApprovalTracked(request: ApprovalRequest): boolean {
  if (pendingPolls.has(request.id)) return true;
  if (approvalIdToChat.has(request.id)) return true;
  if (activeApprovalByChat.get(request.chatJid) === request.id) return true;
  const queue = queuedApprovalsByChat.get(request.chatJid);
  return Boolean(queue?.some((queued) => queued.id === request.id));
}

/**
 * Decline any persisted request files present at startup.
 * These correspond to stale approvals from a previous NanoClaw process lifetime.
 */
function declineStaleStartupRequests(): void {
  if (!fs.existsSync(REQUESTS_DIR)) return;

  const files = fs.readdirSync(REQUESTS_DIR).filter((f) => f.endsWith('.json'));
  for (const file of files) {
    const filePath = path.join(REQUESTS_DIR, file);
    try {
      const data = JSON.parse(fs.readFileSync(filePath, 'utf-8')) as ApprovalRequest & { type?: string };
      if (data.type === 'approval_request' && data.id) {
        writeApprovalResponse(data.id, 'decline');
        removeRequestFile(data.id);
        logger.info({ approvalId: data.id, file }, 'Declined stale approval request at startup');
      }
    } catch (err) {
      logger.warn({ file, err }, 'Error reading startup approval request');
    }
  }
}

/**
 * Poll loop: scan IPC requests dir for new approval requests.
 */
async function pollLoop(): Promise<void> {
  while (running) {
    pruneHelperEchoState();

    // 1. Scan for new approval requests
    try {
      if (fs.existsSync(REQUESTS_DIR)) {
        const files = fs.readdirSync(REQUESTS_DIR).filter((f) => f.endsWith('.json'));
        for (const file of files) {
          const filePath = path.join(REQUESTS_DIR, file);
          try {
            const data = JSON.parse(fs.readFileSync(filePath, 'utf-8')) as ApprovalRequest & { type?: string };
            if (data.type === 'approval_request' && data.id) {
              if (isApprovalTracked(data)) continue;
              enqueueApproval(data);
            }
          } catch (err) {
            logger.warn({ file, err }, 'Error reading approval request');
          }
        }
      }
    } catch {
      // directory read error
    }

    // 2. Detect approvals cancelled externally (request file removed by Mate-Engine).
    for (const [approvalId] of pendingPolls) {
      const reqFile = path.join(REQUESTS_DIR, `${approvalId}.json`);
      if (!fs.existsSync(reqFile)) {
        dropApprovalWithoutResponse(approvalId, 'external_cancel');
      }
    }

    await new Promise((resolve) => setTimeout(resolve, POLL_INTERVAL_MS));
  }
}

/**
 * Start the approval handler. Call once after WhatsApp connection opens.
 */
export function startApprovalHandler(sock: WASocket, meId: string): void {
  handlerSock = sock;
  refreshSelfIdentityHints(meId);

  if (running) {
    logger.debug('Approval handler already running; refreshed socket context');
    return;
  }

  running = true;

  fs.mkdirSync(REQUESTS_DIR, { recursive: true });
  fs.mkdirSync(RESPONSES_DIR, { recursive: true });
  declineStaleStartupRequests();

  pollLoop().catch((err) => {
    logger.error({ err }, 'Approval handler poll loop crashed');
    running = false;
  });

  logger.info('Approval handler started');
}
