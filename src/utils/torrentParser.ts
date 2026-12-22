import { PiecePriorityState, TorrentFileEntry, TorrentMetadata } from '../types/torrent';

const VIDEO_EXT_REGEX = /\.(mp4|mkv|avi|webm)$/i;

export function isVideoFilename(name: string): boolean {
  return VIDEO_EXT_REGEX.test(name);
}

/**
 * Parses a magnet: URI and extracts info hash, display name, trackers, and HTTP web seeds (ws=).
 */
export function parseMagnetUri(uri: string): TorrentMetadata {
  const trimmed = uri.trim();
  if (!trimmed.startsWith('magnet:?')) {
    throw new Error('Magnet link inválido');
  }

  const queryString = trimmed.slice('magnet:?'.length);
  const params = new URLSearchParams(queryString);

  let infoHash: string | null = null;
  const xtValues = params.getAll('xt');
  for (const xt of xtValues) {
    if (xt.toLowerCase().startsWith('urn:btih:')) {
      infoHash = xt.slice('urn:btih:'.length).trim();
      break;
    }
    if (xt.toLowerCase().startsWith('urn:btmh:')) {
      infoHash = xt.slice('urn:btmh:'.length).trim();
      break;
    }
  }

  const displayName = params.get('dn')?.trim() || (infoHash ? `torrent-${infoHash.slice(0, 8)}` : 'Torrent sem nome');
  const trackers = params.getAll('tr').filter((t) => t.trim().length > 0);
  const webSeeds = [...params.getAll('ws'), ...params.getAll('as')].filter((u) => /^https?:\/\//i.test(u.trim()));

  const videoSeed = webSeeds.find((seed) => isVideoFilename(seed.split('?')[0]));
  const files: TorrentFileEntry[] = videoSeed
    ? [
        {
          name: displayName,
          path: videoSeed,
          length: 0,
          isVideo: true,
        },
      ]
    : [];

  return {
    sourceType: 'magnet',
    name: displayName,
    infoHash,
    pieceLength: 0,
    numPieces: 0,
    totalSize: 0,
    trackers,
    webSeeds,
    files,
    videoFile: files[0] ?? null,
  };
}

type BencodeValue =
  | number
  | Uint8Array
  | BencodeValue[]
  | Map<string, BencodeValue>;

class BencodeDecoder {
  private readonly bytes: Uint8Array;
  private offset = 0;
  private readonly textDecoder = new TextDecoder('utf-8', { fatal: false });

  constructor(buffer: ArrayBuffer) {
    this.bytes = new Uint8Array(buffer);
  }

  decode(): BencodeValue {
    if (this.offset >= this.bytes.length) {
      throw new Error('Arquivo .torrent incompleto');
    }
    const token = this.bytes[this.offset];

    if (token === 0x69) {
      // 'i' integer
      return this.readInt();
    }
    if (token === 0x6c) {
      // 'l' list
      return this.readList();
    }
    if (token === 0x64) {
      // 'd' dictionary
      return this.readDict();
    }
    if (token >= 0x30 && token <= 0x39) {
      // byte string
      return this.readBytes();
    }

    throw new Error(`Formato bencode inválido na posição ${this.offset}`);
  }

  private readInt(): number {
    this.offset += 1; // skip 'i'
    const end = this.bytes.indexOf(0x65, this.offset); // 'e'
    if (end === -1) {
      throw new Error('Inteiro bencode não finalizado');
    }
    const numStr = this.textDecoder.decode(this.bytes.subarray(this.offset, end));
    this.offset = end + 1;
    const parsed = Number(numStr);
    if (!Number.isFinite(parsed)) {
      throw new Error('Valor inteiro inválido no .torrent');
    }
    return parsed;
  }

  private readBytes(): Uint8Array {
    const colon = this.bytes.indexOf(0x3a, this.offset); // ':'
    if (colon === -1) {
      throw new Error('String bencode sem separador');
    }
    const lengthStr = this.textDecoder.decode(this.bytes.subarray(this.offset, colon));
    const length = Number.parseInt(lengthStr, 10);
    if (!Number.isFinite(length) || length < 0) {
      throw new Error('Tamanho de string inválido no .torrent');
    }
    const start = colon + 1;
    const end = start + length;
    if (end > this.bytes.length) {
      throw new Error('Arquivo .torrent truncado');
    }
    this.offset = end;
    return this.bytes.subarray(start, end);
  }

  private readList(): BencodeValue[] {
    this.offset += 1; // skip 'l'
    const list: BencodeValue[] = [];
    while (this.offset < this.bytes.length && this.bytes[this.offset] !== 0x65) {
      list.push(this.decode());
    }
    if (this.bytes[this.offset] !== 0x65) {
      throw new Error('Lista bencode não finalizada');
    }
    this.offset += 1;
    return list;
  }

  private readDict(): Map<string, BencodeValue> {
    this.offset += 1; // skip 'd'
    const map = new Map<string, BencodeValue>();
    while (this.offset < this.bytes.length && this.bytes[this.offset] !== 0x65) {
      const keyBytes = this.readBytes();
      const key = this.textDecoder.decode(keyBytes);
      const value = this.decode();
      map.set(key, value);
    }
    if (this.bytes[this.offset] !== 0x65) {
      throw new Error('Dicionário bencode não finalizado');
    }
    this.offset += 1;
    return map;
  }
}

function bytesToString(value: BencodeValue | undefined): string {
  if (value instanceof Uint8Array) {
    return new TextDecoder('utf-8', { fatal: false }).decode(value);
  }
  return '';
}

/**
 * Parses a real .torrent file buffer using bencode decoding.
 */
export async function parseTorrentFile(file: File): Promise<TorrentMetadata> {
  const buffer = await file.arrayBuffer();
  const decoder = new BencodeDecoder(buffer);
  const root = decoder.decode();

  if (!(root instanceof Map)) {
    throw new Error('Estrutura raiz do .torrent inválida');
  }

  const info = root.get('info');
  if (!(info instanceof Map)) {
    throw new Error('Dicionário "info" ausente no arquivo .torrent');
  }

  const name = bytesToString(info.get('name')) || file.name.replace(/\.torrent$/i, '');
  const pieceLengthRaw = info.get('piece length');
  const pieceLength = typeof pieceLengthRaw === 'number' ? pieceLengthRaw : 0;
  const piecesRaw = info.get('pieces');
  const numPieces = piecesRaw instanceof Uint8Array ? Math.floor(piecesRaw.byteLength / 20) : 0;

  const trackers: string[] = [];
  const announce = bytesToString(root.get('announce'));
  if (announce) {
    trackers.push(announce);
  }
  const announceList = root.get('announce-list');
  if (Array.isArray(announceList)) {
    for (const tier of announceList) {
      if (Array.isArray(tier)) {
        for (const item of tier) {
          const url = bytesToString(item);
          if (url && !trackers.includes(url)) {
            trackers.push(url);
          }
        }
      }
    }
  }

  const webSeeds: string[] = [];
  const urlList = root.get('url-list');
  if (urlList instanceof Uint8Array) {
    const url = bytesToString(urlList);
    if (/^https?:\/\//i.test(url)) webSeeds.push(url);
  } else if (Array.isArray(urlList)) {
    for (const item of urlList) {
      const url = bytesToString(item);
      if (/^https?:\/\//i.test(url)) webSeeds.push(url);
    }
  }

  const files: TorrentFileEntry[] = [];
  let totalSize = 0;
  const multiFiles = info.get('files');
  if (Array.isArray(multiFiles)) {
    for (const entry of multiFiles) {
      if (!(entry instanceof Map)) continue;
      const lengthRaw = entry.get('length');
      const length = typeof lengthRaw === 'number' ? lengthRaw : 0;
      const pathParts = entry.get('path');
      const segments = Array.isArray(pathParts)
        ? pathParts.map((part) => bytesToString(part)).filter(Boolean)
        : [];
      const filePath = segments.join('/');
      const entryName = segments[segments.length - 1] || name;
      totalSize += length;
      files.push({
        name: entryName,
        path: filePath || entryName,
        length,
        isVideo: isVideoFilename(entryName),
      });
    }
  } else {
    const singleLengthRaw = info.get('length');
    const length = typeof singleLengthRaw === 'number' ? singleLengthRaw : 0;
    totalSize = length;
    files.push({
      name,
      path: name,
      length,
      isVideo: isVideoFilename(name),
    });
  }

  const videoFile = files.find((entry) => entry.isVideo) ?? null;

  return {
    sourceType: 'torrent',
    name,
    infoHash: null,
    pieceLength,
    numPieces,
    totalSize,
    trackers,
    webSeeds,
    files,
    videoFile,
  };
}

/**
 * Mirrors MainActivity.seekToPiece(): computes target piece and sequential priority window.
 */
export function computeSeekPiecePriority(
  timeMs: number,
  durationMs: number,
  totalSize: number,
  pieceLength: number,
  numPieces: number,
): PiecePriorityState | null {
  if (pieceLength <= 0 || totalSize <= 0 || durationMs <= 0 || numPieces <= 0) {
    return null;
  }
  const rawPiece = Math.floor((timeMs * totalSize) / durationMs / pieceLength);
  if (rawPiece < 0 || rawPiece >= numPieces) {
    return null;
  }
  return {
    pieceIndex: rawPiece,
    priority: 7,
    deadlineMs: 2000,
    sequentialStart: rawPiece,
    sequentialEnd: numPieces - 1,
  };
}

export function formatTimeMs(ms: number): string {
  if (!Number.isFinite(ms) || ms < 0) {
    return '0:00';
  }
  const totalSeconds = Math.floor(ms / 1000);
  const minutes = Math.floor(totalSeconds / 60);
  const seconds = totalSeconds % 60;
  return `${minutes}:${String(seconds).padStart(2, '0')}`;
}

export function formatTimestamp(date: Date): string {
  const hh = String(date.getHours()).padStart(2, '0');
  const mm = String(date.getMinutes()).padStart(2, '0');
  const ss = String(date.getSeconds()).padStart(2, '0');
  return `${hh}:${mm}:${ss}`;
}
