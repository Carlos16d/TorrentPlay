export interface TorrentFileEntry {
  name: string;
  path: string;
  length: number;
  isVideo: boolean;
}

export interface TorrentMetadata {
  sourceType: 'magnet' | 'torrent';
  name: string;
  infoHash: string | null;
  pieceLength: number;
  numPieces: number;
  totalSize: number;
  trackers: string[];
  webSeeds: string[];
  files: TorrentFileEntry[];
  videoFile: TorrentFileEntry | null;
}

export interface TrackOption {
  id: number;
  name: string;
}

export interface PiecePriorityState {
  pieceIndex: number;
  priority: number;
  deadlineMs: number | null;
  sequentialStart: number;
  sequentialEnd: number;
}
