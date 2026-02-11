import fs from 'fs';
import mime from 'mime-types';
import os from 'os';
import path from 'path';

import { logger } from './logger.js';

export interface AvatarResponse {
  text: string | null;
  attachments: string[];
}

const AVATAR_IPC_BASE = path.join(os.homedir(), '.mate-engine', 'ipc', 'whatsapp');
const AVATAR_REQUESTS_DIR = path.join(AVATAR_IPC_BASE, 'requests');
const AVATAR_RESPONSES_DIR = path.join(AVATAR_IPC_BASE, 'responses');
const AVATAR_MEDIA_DIR = path.join(AVATAR_IPC_BASE, 'media');

const AVATAR_RESPONSE_TIMEOUT = 300_000; // 5 minutes
const AVATAR_POLL_INTERVAL = 500; // ms
const LATE_RESPONSE_POLL_INTERVAL = 5_000; // 5 seconds
const STALE_FILE_MAX_AGE = 10 * 60 * 1000; // 10 minutes

function ensureDirs(): void {
  fs.mkdirSync(AVATAR_REQUESTS_DIR, { recursive: true });
  fs.mkdirSync(AVATAR_RESPONSES_DIR, { recursive: true });
  fs.mkdirSync(AVATAR_MEDIA_DIR, { recursive: true });
}

const MAX_MEDIA_FILENAME_LENGTH = 120;

function sanitizeMediaFilename(filename: string): string {
  const base = path.basename(filename || 'document').normalize('NFC');

  // Allow unicode letters/numbers and common safe filename chars.
  // Replace whitespace and any other chars with underscore.
  let safe = base
    .replace(/[\u0000-\u001f\u007f/\\]+/g, '_')
    .replace(/\s+/g, '_')
    .replace(/[^\p{L}\p{N}._-]+/gu, '_')
    .replace(/_+/g, '_')
    .replace(/^_+|_+$/g, '');

  if (!safe) safe = 'document';

  if (safe.length > MAX_MEDIA_FILENAME_LENGTH) {
    const ext = path.extname(safe);
    const stem = ext ? safe.slice(0, -ext.length) : safe;
    const maxStemLen = Math.max(1, MAX_MEDIA_FILENAME_LENGTH - ext.length);
    safe = stem.slice(0, maxStemLen) + ext;
  }

  return safe;
}

/**
 * Save WhatsApp media (image, document, etc.) to the IPC media directory.
 * Returns the absolute file path where the media was saved.
 */
export function saveWhatsAppMedia(buffer: Buffer, filename: string): string {
  ensureDirs();
  const safeName = `${Date.now()}-${sanitizeMediaFilename(filename)}`;
  const filePath = path.join(AVATAR_MEDIA_DIR, safeName);
  fs.writeFileSync(filePath, buffer);
  logger.info({ filePath }, 'Saved WhatsApp media for avatar');
  return filePath;
}

/**
 * Write a request file to the avatar IPC directory.
 * Uses atomic write (temp file -> rename) to prevent partial reads.
 */
export function writeAvatarRequest(data: {
  id: string;
  type: string;
  groupFolder: string;
  chatJid: string;
  senderName: string;
  text: string;
  mediaPath?: string | null;
  mediaType?: string | null;
  timestamp: string;
}): void {
  ensureDirs();
  const filename = `${Date.now()}-${Math.random().toString(36).slice(2, 8)}.json`;
  const filePath = path.join(AVATAR_REQUESTS_DIR, filename);
  const tempPath = `${filePath}.tmp`;
  fs.writeFileSync(tempPath, JSON.stringify(data, null, 2));
  fs.renameSync(tempPath, filePath);
  logger.info({ requestId: data.id, filename }, 'Wrote avatar request');
}

/**
 * Poll the responses directory for a matching response by request ID.
 * Returns the response text, or null if timed out.
 */
export async function waitForAvatarResponse(
  requestId: string,
  timeout = AVATAR_RESPONSE_TIMEOUT,
): Promise<AvatarResponse | null> {
  ensureDirs();
  const deadline = Date.now() + timeout;

  while (Date.now() < deadline) {
    try {
      const files = fs
        .readdirSync(AVATAR_RESPONSES_DIR)
        .filter((f) => f.endsWith('.json'));
      for (const file of files) {
        const filePath = path.join(AVATAR_RESPONSES_DIR, file);
        try {
          const content = fs.readFileSync(filePath, 'utf-8');
          const data = JSON.parse(content);
          if (data.id === requestId && data.type === 'whatsapp_response') {
            fs.unlinkSync(filePath);
            logger.info({ requestId }, 'Got avatar response');
            return {
              text: data.text || null,
              attachments: Array.isArray(data.attachments) ? data.attachments : [],
            };
          }
        } catch {
          // File might be partially written (.tmp renamed), skip and retry
        }
      }
    } catch {
      // Directory read error, retry
    }
    await new Promise((resolve) => setTimeout(resolve, AVATAR_POLL_INTERVAL));
  }

  logger.warn({ requestId }, 'Avatar response timed out');
  return null;
}

const IMAGE_EXTS = new Set(['.png', '.jpg', '.jpeg', '.gif', '.webp']);
const VIDEO_EXTS = new Set(['.mp4', '.mov', '.avi', '.mkv']);
const AUDIO_EXTS = new Set(['.mp3', '.wav', '.ogg', '.m4a', '.aac']);

/**
 * Send a file as a WhatsApp media message (image/video/audio/document).
 */
export async function sendMediaMessage(
  sock: { sendMessage: (jid: string, content: any) => Promise<unknown> },
  jid: string,
  filePath: string,
  caption?: string,
): Promise<string | null> {
  const buffer = fs.readFileSync(filePath);
  const ext = path.extname(filePath).toLowerCase();
  const fileName = path.basename(filePath);

  let content: Record<string, unknown>;

  if (IMAGE_EXTS.has(ext)) {
    content = { image: buffer, caption };
  } else if (VIDEO_EXTS.has(ext)) {
    content = { video: buffer, caption };
  } else if (AUDIO_EXTS.has(ext)) {
    content = { audio: buffer, mimetype: mime.lookup(ext) || 'audio/mpeg' };
  } else {
    content = {
      document: buffer,
      mimetype: mime.lookup(ext) || 'application/octet-stream',
      fileName,
      caption,
    };
  }

  const sent = await sock.sendMessage(jid, content) as { key?: { id?: string } } | undefined;
  const messageId = sent?.key?.id || null;
  logger.info({ jid, filePath, ext, messageId }, 'Sent media message');
  return messageId;
}

/**
 * Background handler that picks up avatar responses that arrived after
 * waitForAvatarResponse timed out. Polls every 5 seconds.
 */
let lateResponseHandlerRunning = false;

export function startLateResponseHandler(
  onLateResponse: (chatJid: string, response: AvatarResponse) => Promise<void>,
): void {
  if (lateResponseHandlerRunning) return;
  lateResponseHandlerRunning = true;

  const poll = async () => {
    try {
      if (!fs.existsSync(AVATAR_RESPONSES_DIR)) return;
      const files = fs.readdirSync(AVATAR_RESPONSES_DIR).filter((f) => f.endsWith('.json'));
      for (const file of files) {
        const filePath = path.join(AVATAR_RESPONSES_DIR, file);
        try {
          const content = fs.readFileSync(filePath, 'utf-8');
          const data = JSON.parse(content);
          if (data.type === 'whatsapp_response' && data.chatJid) {
            fs.unlinkSync(filePath);
            logger.info({ requestId: data.id, chatJid: data.chatJid }, 'Delivering late avatar response');
            await onLateResponse(data.chatJid, {
              text: data.text || null,
              attachments: Array.isArray(data.attachments) ? data.attachments : [],
            });
          }
        } catch {
          // Partial write or parse error, skip
        }
      }
    } catch {
      // Directory error, ignore
    }
    setTimeout(poll, LATE_RESPONSE_POLL_INTERVAL);
  };
  setTimeout(poll, LATE_RESPONSE_POLL_INTERVAL);
  logger.info('Late response handler started');
}

/**
 * Cleanup stale files in IPC directories.
 * Called on startup.
 */
export function cleanupStaleFiles(): void {
  const cutoff = Date.now() - STALE_FILE_MAX_AGE;
  for (const dir of [AVATAR_REQUESTS_DIR, AVATAR_RESPONSES_DIR, AVATAR_MEDIA_DIR]) {
    try {
      if (!fs.existsSync(dir)) continue;
      for (const file of fs.readdirSync(dir)) {
        const filePath = path.join(dir, file);
        try {
          const stat = fs.statSync(filePath);
          if (stat.mtimeMs < cutoff) {
            fs.unlinkSync(filePath);
            logger.debug({ filePath }, 'Cleaned up stale IPC file');
          }
        } catch {
          // Ignore individual file errors
        }
      }
    } catch {
      // Ignore directory errors
    }
  }
}
