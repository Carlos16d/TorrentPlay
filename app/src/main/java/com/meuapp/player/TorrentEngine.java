package com.meuapp.player;

import org.libtorrent4j.AlertListener;
import org.libtorrent4j.FileStorage;
import org.libtorrent4j.Priority;
import org.libtorrent4j.SessionManager;
import org.libtorrent4j.TorrentHandle;
import org.libtorrent4j.TorrentInfo;
import org.libtorrent4j.TorrentStatus;
import org.libtorrent4j.alerts.Alert;
import org.libtorrent4j.alerts.AlertType;
import org.libtorrent4j.swig.add_torrent_params;
import org.libtorrent4j.swig.error_code;
import org.libtorrent4j.swig.libtorrent;
import org.libtorrent4j.swig.settings_pack;
import org.libtorrent4j.swig.torrent_handle_vector;

import java.io.File;

/**
 * Engine de streaming BitTorrent com buffer deslizante estilo YouTube:
 * - Inicio rapido: baixa apenas a primeira peca (cabecalho) + ultima peca (indice MKV Cues)
 *   em paralelo antes de abrir o player, evitando tela preta 0:00/0:00.
 * - Janela enxuta de 10 pecas: ao atingir 10 pecas contiguas a frente, pausa o consumo pesado
 *   (keep-alive de 16 KB/s) mantendo TODOS os peers conectados sem baixar o filme inteiro.
 * - Quando o player consome 4 pecas (cai para <= 6), retoma automaticamente em Normal (1-1.8 MB/s).
 * - Seek rapido: foca imediatamente as primeiras 5 pecas do destino (e preenche ate 10).
 * - Pecas atras do cursor (exceto cabecalho e ultima peca) vao para prioridade 0.
 */
public class TorrentEngine {

    public enum BandwidthMode {
        NORMAL,
        TURBO,
        BUFFER_OK
    }

    public static class StatsSnapshot {
        public final int downloadRateBps;
        public final int numPeers;
        public final int numSeeds;
        public final int currentPiece;
        public final int bufferAheadPieces;
        public final int bufferedEndPiece;
        public final int numPieces;
        public final long fileSize;
        public final BandwidthMode mode;
        public final boolean active;

        public StatsSnapshot(
                int downloadRateBps,
                int numPeers,
                int numSeeds,
                int currentPiece,
                int bufferAheadPieces,
                int bufferedEndPiece,
                int numPieces,
                long fileSize,
                BandwidthMode mode,
                boolean active
        ) {
            this.downloadRateBps = downloadRateBps;
            this.numPeers = numPeers;
            this.numSeeds = numSeeds;
            this.currentPiece = currentPiece;
            this.bufferAheadPieces = bufferAheadPieces;
            this.bufferedEndPiece = bufferedEndPiece;
            this.numPieces = numPieces;
            this.fileSize = fileSize;
            this.mode = mode;
            this.active = active;
        }
    }

    public interface EngineListener {
        void onLog(String message);
        void onReady(File videoFile, long fileSize, int numPieces, String fileName);
        void onError(String message);
        void onBufferState(boolean buffering);
    }

    // Limites adaptativos estilo Stremio / YouTube (bytes/s)
    public static final int NORMAL_LIMIT_BYTES = (int) (1.8 * 1024 * 1024); // 1.8 MB/s
    public static final int BURST_LIMIT_BYTES = (int) (3.2 * 1024 * 1024);  // 3.2 MB/s
    private static final int KEEP_ALIVE_LIMIT_BYTES = 16 * 1024;            // 16 KB/s quando buffer esta cheio
    private static final int UPLOAD_LIMIT_BYTES = 256 * 1024;               // 256 KB/s

    // Buffer deslizante enxuto (10 pecas na frente, pausa ao encher, retoma em <= 6)
    private static final int HEADER_PROTECT_PIECES = 2;
    private static final int BUFFER_TARGET_PIECES = 10;
    private static final int BUFFER_RESUME_PIECES = 6;
    private static final int BUFFER_TURBO_THRESHOLD = 3;
    private static final int SEEK_URGENT_PIECES = 5;
    private static final long BURST_MIN_DURATION_MS = 2500L;
    private static final long BURST_WAIT_TRIGGER_MS = 1000L;

    private final File saveDir;
    private final EngineListener listener;

    private final Object torrentLock = new Object();
    private final Object pieceMonitor = new Object();

    private SessionManager session;
    private TorrentHandle torrentHandle;
    private Thread startThread;
    private byte[] piecePriorityCache = null;

    private volatile boolean active = false;
    private volatile boolean metadataReady = false;
    private volatile File videoFile = null;
    private volatile String videoFileName = "";
    private volatile int pieceLength = 0;
    private volatile int numPieces = 0;
    private volatile long activeFileOffset = 0L;
    private volatile long activeFileSize = 0L;
    private volatile int firstFilePiece = 0;
    private volatile int lastFilePiece = 0;
    private volatile int playbackCursorPiece = 0;
    private volatile int lastAppliedCursor = -1;

    private volatile BandwidthMode bandwidthMode = BandwidthMode.TURBO;
    private volatile long lastBurstTimestampMs = 0L;
    private volatile int lastAppliedLimitBytes = -1;
    private volatile long ignoreHeaderJumpUntilMs = 0L;

    public TorrentEngine(File saveDir, EngineListener listener) {
        this.saveDir = saveDir;
        this.listener = listener;
        if (!this.saveDir.exists()) {
            //noinspection ResultOfMethodCallIgnored
            this.saveDir.mkdirs();
        }
    }

    public void initAsync() {
        new Thread(() -> {
            try {
                SessionManager sm = new SessionManager();
                sm.addListener(new AlertListener() {
                    @Override
                    public int[] types() {
                        return new int[]{ AlertType.PIECE_FINISHED.swig() };
                    }

                    @Override
                    public void alert(Alert<?> alert) {
                        if (alert.type() == AlertType.PIECE_FINISHED) {
                            synchronized (pieceMonitor) {
                                pieceMonitor.notifyAll();
                            }
                        }
                    }
                });

                sm.start();

                settings_pack sp = new settings_pack();
                sp.set_int(settings_pack.int_types.connections_limit.swigValue(), 200);
                sp.set_int(settings_pack.int_types.active_downloads.swigValue(), 4);
                sp.set_int(settings_pack.int_types.active_seeds.swigValue(), 2);
                sp.set_int(settings_pack.int_types.download_rate_limit.swigValue(), BURST_LIMIT_BYTES);
                sp.set_int(settings_pack.int_types.upload_rate_limit.swigValue(), UPLOAD_LIMIT_BYTES);
                sp.set_bool(settings_pack.bool_types.rate_limit_ip_overhead.swigValue(), true);
                sp.set_bool(settings_pack.bool_types.enable_dht.swigValue(), true);
                sp.set_bool(settings_pack.bool_types.enable_lsd.swigValue(), true);
                sp.set_bool(settings_pack.bool_types.announce_to_all_trackers.swigValue(), true);
                sp.set_bool(settings_pack.bool_types.announce_to_all_tiers.swigValue(), true);
                sm.swig().apply_settings(sp);

                lastAppliedLimitBytes = BURST_LIMIT_BYTES;
                synchronized (torrentLock) {
                    session = sm;
                }
            } catch (Exception e) {
                log("Erro ao iniciar sessao torrent: " + e.getMessage());
            }
        }, "torrent-session-init").start();
    }

    public void start(final String source) {
        stop();
        active = true;
        metadataReady = false;
        videoFile = null;
        videoFileName = "";
        pieceLength = 0;
        numPieces = 0;
        activeFileOffset = 0L;
        activeFileSize = 0L;
        playbackCursorPiece = 0;
        lastAppliedCursor = -1;
        setBandwidthMode(BandwidthMode.TURBO, "Inicio rapido");

        startThread = new Thread(() -> runStartSequence(source), "torrent-start");
        startThread.start();
    }

    private void runStartSequence(String source) {
        try {
            int initWait = 0;
            while (session == null && active && initWait < 40) {
                Thread.sleep(150);
                initWait++;
            }
            if (session == null || !active) {
                listener.onError("Sessao libtorrent nao inicializou");
                return;
            }

            cleanOldFiles();

            log("Conectando aos trackers e DHT...");
            error_code ec = new error_code();
            add_torrent_params p = source.startsWith("magnet:")
                    ? libtorrent.parse_magnet_uri(source, ec)
                    : add_torrent_params.load_torrent_file(source, ec);

            if (ec.value() != 0) {
                listener.onError("Link ou arquivo torrent invalido: " + ec.message());
                active = false;
                return;
            }

            p.setSave_path(saveDir.getAbsolutePath());
            p.setFlags(p.getFlags().or_(libtorrent.getAuto_managed()));
            p.setMax_connections(200);
            p.setMax_uploads(16);
            p.setDownload_limit(BURST_LIMIT_BYTES);

            synchronized (torrentLock) {
                session.swig().async_add_torrent(p);
            }

            TorrentHandle found = null;
            for (int i = 0; i < 60 && active; i++) {
                Thread.sleep(150);
                synchronized (torrentLock) {
                    torrent_handle_vector handles = session.swig().get_torrents();
                    if (handles.size() > 0) {
                        found = new TorrentHandle(handles.get(0));
                        break;
                    }
                }
            }

            if (found == null || !active) {
                if (active) listener.onError("Falha ao adicionar torrent na sessao");
                active = false;
                return;
            }

            synchronized (torrentLock) {
                torrentHandle = found;
                torrentHandle.forceReannounce();
            }

            TorrentInfo ti = null;
            for (int w = 0; w < 120 && active; w++) {
                synchronized (torrentLock) {
                    if (torrentHandle == null || !torrentHandle.isValid()) {
                        active = false;
                        return;
                    }
                    ti = torrentHandle.torrentFile();
                    if (ti != null) break;
                }
                if (w > 0 && w % 16 == 0) {
                    log("Aguardando metadados (" + (w / 2) + "s)...");
                }
                Thread.sleep(500);
            }

            if (ti == null || !active) {
                if (active) listener.onError("Tempo esgotado buscando metadados");
                active = false;
                return;
            }

            setupVideoFileAndBoundaries(ti);
            metadataReady = true;

            // Baixa simultaneamente a peca 0 (cabecalho) e a ultima peca (indice MKV Cues)
            // enquanto ja prepara as primeiras 10 pecas. Elimina tela preta 0:00/0:00!
            log("Baixando cabecalho (peca " + firstFilePiece + ") e indice (peca " + lastFilePiece + ")...");
            waitForPieces(new int[]{ firstFilePiece, lastFilePiece }, 14000L);

            File targetFile = null;
            for (int i = 0; i < 40 && active; i++) {
                targetFile = resolveVideoFile(ti);
                if (targetFile != null && targetFile.exists() && targetFile.length() > 0) {
                    break;
                }
                Thread.sleep(150);
            }

            if (targetFile == null || !active) {
                if (active) listener.onError("Arquivo de video nao encontrado no torrent");
                active = false;
                return;
            }

            videoFile = targetFile;
            log("Pronto: " + videoFileName + " (" + (activeFileSize / 1048576L) + " MB | " + (lastFilePiece - firstFilePiece + 1) + " pecas)");
            listener.onReady(videoFile, activeFileSize, numPieces, videoFileName);

        } catch (InterruptedException ignored) {
            // Encerrado ao parar/trocar video
        } catch (Exception e) {
            if (active) {
                listener.onError("Erro no torrent: " + e.getMessage());
            }
            active = false;
        }
    }

    private void setupVideoFileAndBoundaries(TorrentInfo ti) {
        FileStorage fs = ti.files();
        int fileCount = fs.numFiles();
        int bestIdx = 0;
        long bestSize = -1L;

        for (int i = 0; i < fileCount; i++) {
            String path = fs.filePath(i);
            long size = fs.fileSize(i);
            if (path.toLowerCase().matches(".*\\.(mp4|mkv|avi|webm)$") && size > bestSize) {
                bestSize = size;
                bestIdx = i;
            }
        }

        long offset = 0L;
        for (int i = 0; i < bestIdx; i++) {
            offset += fs.fileSize(i);
        }

        activeFileOffset = offset;
        activeFileSize = bestSize > 0 ? bestSize : ti.totalSize();
        videoFileName = fs.fileName(bestIdx);
        pieceLength = ti.pieceLength();
        numPieces = ti.numPieces();
        firstFilePiece = byteToPiece(0L);
        lastFilePiece = byteToPiece(Math.max(0L, activeFileSize - 1L));
        playbackCursorPiece = firstFilePiece;

        piecePriorityCache = new byte[numPieces];
        for (int i = 0; i < numPieces; i++) {
            piecePriorityCache[i] = -1;
        }

        synchronized (torrentLock) {
            if (torrentHandle == null || !torrentHandle.isValid()) return;

            Priority[] prios = Priority.array(Priority.IGNORE, fileCount);
            prios[bestIdx] = Priority.LOW;
            torrentHandle.prioritizeFiles(prios);

            // Cabecalho (peca 0) e ultima peca (Cues MKV) com prioridade maxima e deadline 0
            setPiecePriorityCached(firstFilePiece, (byte) 7);
            torrentHandle.swig().set_piece_deadline(firstFilePiece, 0);
            if (lastFilePiece != firstFilePiece) {
                setPiecePriorityCached(lastFilePiece, (byte) 7);
                torrentHandle.swig().set_piece_deadline(lastFilePiece, 0);
            }

            // As proximas 9 pecas (completando as 10 primeiras) ja comecam logo atras
            int initEnd = Math.min(lastFilePiece - 1, firstFilePiece + BUFFER_TARGET_PIECES - 1);
            for (int i = firstFilePiece + 1; i <= initEnd; i++) {
                int dist = i - firstFilePiece;
                if (dist <= 4) {
                    setPiecePriorityCached(i, (byte) 6);
                    torrentHandle.swig().set_piece_deadline(i, 300 + (dist * 250));
                } else {
                    setPiecePriorityCached(i, (byte) 5);
                }
            }

            // Mantem o restante futuro em prioridade 1 (peers vivos sem competir com as 10 primeiras)
            for (int i = initEnd + 1; i < lastFilePiece; i++) {
                setPiecePriorityCached(i, (byte) 1);
            }

            torrentHandle.forceReannounce();
            lastAppliedCursor = firstFilePiece;
        }

        log("Video: " + videoFileName + " | Pecas " + firstFilePiece + ".." + lastFilePiece);
    }

    private void setPiecePriorityCached(int index, byte prio) {
        if (index < 0 || index >= numPieces || torrentHandle == null || !torrentHandle.isValid()) return;
        if (piecePriorityCache != null && index < piecePriorityCache.length && piecePriorityCache[index] == prio) {
            return;
        }
        torrentHandle.swig().piece_priority_ex(index, prio);
        if (piecePriorityCache != null && index < piecePriorityCache.length) {
            piecePriorityCache[index] = prio;
        }
    }

    private boolean waitForPieces(int[] pieces, long timeoutMs) {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (active && System.currentTimeMillis() < deadline) {
            boolean allReady = true;
            synchronized (torrentLock) {
                if (torrentHandle == null || !torrentHandle.isValid()) return false;
                for (int p : pieces) {
                    if (p < 0 || p >= numPieces) continue;
                    if (!torrentHandle.havePiece(p)) {
                        allReady = false;
                        setPiecePriorityCached(p, (byte) 7);
                        torrentHandle.swig().set_piece_deadline(p, 0);
                    }
                }
            }
            if (allReady) return true;
            synchronized (pieceMonitor) {
                try {
                    pieceMonitor.wait(150);
                } catch (InterruptedException e) {
                    return false;
                }
            }
        }
        return false;
    }

    private File resolveVideoFile(TorrentInfo ti) {
        String relPath = null;
        FileStorage fs = ti.files();
        for (int i = 0; i < fs.numFiles(); i++) {
            if (fs.fileName(i).equals(videoFileName)) {
                relPath = fs.filePath(i);
                break;
            }
        }
        if (relPath != null) {
            File exact = new File(saveDir, relPath);
            if (exact.exists()) return exact;
        }
        return findVideoRecursive(saveDir);
    }

    private File findVideoRecursive(File dir) {
        File[] files = dir.listFiles();
        if (files == null) return null;
        File best = null;
        for (File f : files) {
            if (f.isDirectory()) {
                File inner = findVideoRecursive(f);
                if (inner != null && (best == null || inner.length() > best.length())) {
                    best = inner;
                }
            } else if (f.getName().toLowerCase().matches(".*\\.(mp4|mkv|avi|webm)$")) {
                if (best == null || f.length() > best.length()) {
                    best = f;
                }
            }
        }
        return best;
    }

    public int byteToPiece(long fileByteOffset) {
        if (pieceLength <= 0 || numPieces <= 0) return 0;
        long clamped = Math.max(0L, Math.min(fileByteOffset, Math.max(0L, activeFileSize - 1L)));
        long globalOffset = activeFileOffset + clamped;
        int idx = (int) (globalOffset / pieceLength);
        return Math.max(0, Math.min(numPieces - 1, idx));
    }

    public long getPieceEndInFile(int pieceIndex) {
        return Math.min(activeFileSize, ((long) (pieceIndex + 1) * pieceLength) - activeFileOffset);
    }

    public long getActiveFileSize() {
        return activeFileSize;
    }

    public int getFirstFilePiece() {
        return firstFilePiece;
    }

    public int getLastFilePiece() {
        return lastFilePiece;
    }

    public String getVideoFileName() {
        return videoFileName;
    }

    public int getCurrentPiece() {
        return playbackCursorPiece;
    }

    public boolean isActive() {
        return active && metadataReady;
    }

    /**
     * Protege a janela do seek enquanto o LibVLC reabre o cabecalho MKV (bytes=0-)
     * logo apos um salto com :start-time, evitando voltar o cursor para a peca 0.
     */
    public void protectSeekRestart(long durationMs) {
        ignoreHeaderJumpUntilMs = System.currentTimeMillis() + durationMs;
    }

    public boolean isHeaderProbeProtected() {
        return System.currentTimeMillis() < ignoreHeaderJumpUntilMs;
    }

    /**
     * Apenas prioriza o rodape (Cues MKV / moov MP4) sem mover o cursor principal.
     */
    public void boostRange(int startPiece, int endPiece) {
        if (!active || !metadataReady) return;
        int from = Math.max(firstFilePiece, startPiece);
        int to = Math.min(lastFilePiece, endPiece);
        synchronized (torrentLock) {
            if (torrentHandle == null || !torrentHandle.isValid()) return;
            for (int i = from; i <= to; i++) {
                if (!torrentHandle.havePiece(i)) {
                    setPiecePriorityCached(i, (byte) 7);
                    torrentHandle.swig().set_piece_deadline(i, 0);
                }
            }
        }
    }

    /**
     * Atualiza o cursor principal (reproducao sequencial ou seek).
     * Em seek, ativa Turbo e foca imediatamente as primeiras 5 pecas do destino (ate 10 no buffer).
     */
    public void focusWindow(int targetPiece, boolean isSeek) {
        if (!active || !metadataReady) return;
        int clamped = Math.max(firstFilePiece, Math.min(lastFilePiece, targetPiece));
        if (isSeek) {
            ignoreHeaderJumpUntilMs = 0L;
            setBandwidthMode(BandwidthMode.TURBO, "Seek para peca " + clamped);
        } else if (clamped == lastAppliedCursor) {
            return;
        }
        applyWindow(clamped, isSeek);
    }

    private void applyWindow(int targetPiece, boolean isSeek) {
        playbackCursorPiece = targetPiece;

        synchronized (torrentLock) {
            if (torrentHandle == null || !torrentHandle.isValid()) return;

            int windowEnd = Math.min(lastFilePiece, targetPiece + BUFFER_TARGET_PIECES - 1);
            int headerEnd = Math.min(lastFilePiece, firstFilePiece + HEADER_PROTECT_PIECES - 1);
            boolean needFullSweep = isSeek || lastAppliedCursor == -1 || Math.abs(targetPiece - lastAppliedCursor) >= 3;

            if (needFullSweep) {
                torrentHandle.clearPieceDeadlines();
            }

            // 1. Janela ativa de 10 pecas: as primeiras 5 sao urgentes (prioridade 7/6), resto 5
            for (int i = targetPiece; i <= windowEnd; i++) {
                if (torrentHandle.havePiece(i)) continue;
                int dist = i - targetPiece;
                if (dist <= 1) {
                    setPiecePriorityCached(i, (byte) 7);
                    torrentHandle.swig().set_piece_deadline(i, dist * 250);
                } else if (dist < SEEK_URGENT_PIECES) {
                    setPiecePriorityCached(i, (byte) 6);
                    torrentHandle.swig().set_piece_deadline(i, 500 + (dist * 250));
                } else {
                    setPiecePriorityCached(i, (byte) 5);
                }
            }

            // 2. Fora da janela: atras = 0 (nao desperdiça), futuro = 1 (mantem conexoes vivas)
            if (needFullSweep) {
                for (int i = firstFilePiece; i <= lastFilePiece; i++) {
                    if (i >= targetPiece && i <= windowEnd) continue;
                    boolean isHeader = i <= headerEnd;
                    boolean isLast = i == lastFilePiece;
                    if (isHeader || isLast) continue;
                    if (torrentHandle.havePiece(i)) continue;

                    if (i < targetPiece) {
                        setPiecePriorityCached(i, (byte) 0);
                    } else {
                        setPiecePriorityCached(i, (byte) 1);
                    }
                }
            } else if (lastAppliedCursor > headerEnd && lastAppliedCursor < targetPiece) {
                for (int i = Math.max(headerEnd + 1, lastAppliedCursor); i < targetPiece; i++) {
                    if (i != lastFilePiece && !torrentHandle.havePiece(i)) {
                        setPiecePriorityCached(i, (byte) 0);
                    }
                }
            }

            lastAppliedCursor = targetPiece;
        }
    }

    public boolean waitForPiece(int pieceIndex, long timeoutMs) {
        if (pieceIndex < 0 || pieceIndex >= numPieces) return false;
        long startWait = System.currentTimeMillis();
        long deadline = startWait + timeoutMs;
        boolean notifiedBuffering = false;

        while (active && System.currentTimeMillis() < deadline) {
            boolean have;
            synchronized (torrentLock) {
                if (torrentHandle == null || !torrentHandle.isValid()) {
                    if (notifiedBuffering) listener.onBufferState(false);
                    return false;
                }
                have = torrentHandle.havePiece(pieceIndex);
                if (!have) {
                    setPiecePriorityCached(pieceIndex, (byte) 7);
                    torrentHandle.swig().set_piece_deadline(pieceIndex, 0);
                }
            }

            if (have) {
                if (notifiedBuffering) listener.onBufferState(false);
                return true;
            }

            long elapsed = System.currentTimeMillis() - startWait;
            if (elapsed >= BURST_WAIT_TRIGGER_MS && !notifiedBuffering) {
                notifiedBuffering = true;
                listener.onBufferState(true);
                setBandwidthMode(BandwidthMode.TURBO, "Buffer baixo na peca " + pieceIndex);
            }

            synchronized (pieceMonitor) {
                try {
                    pieceMonitor.wait(180);
                } catch (InterruptedException e) {
                    if (notifiedBuffering) listener.onBufferState(false);
                    return false;
                }
            }
        }

        if (notifiedBuffering) listener.onBufferState(false);
        return false;
    }

    /**
     * Histerese estilo YouTube:
     * - >= 10 pecas contiguas -> BUFFER_OK (keep-alive 16 KB/s, nao baixa infinitamente!)
     * - <= 6 pecas contiguas enquanto estava pausado -> retoma NORMAL (1.8 MB/s)
     * - < 3 pecas contiguas -> TURBO (3.2 MB/s)
     */
    private void evaluateBandwidthMode() {
        if (!active || !metadataReady) return;
        int contiguous = countContiguousAhead();

        if (contiguous >= BUFFER_TARGET_PIECES) {
            if (bandwidthMode != BandwidthMode.BUFFER_OK) {
                setBandwidthMode(BandwidthMode.BUFFER_OK, "Buffer cheio (+" + contiguous + " pecas)");
            }
            return;
        }

        if (bandwidthMode == BandwidthMode.BUFFER_OK) {
            if (contiguous <= BUFFER_RESUME_PIECES) {
                setBandwidthMode(BandwidthMode.NORMAL, "Retomando buffer (+" + contiguous + ")");
            }
            return;
        }

        if (bandwidthMode == BandwidthMode.TURBO) {
            long elapsed = System.currentTimeMillis() - lastBurstTimestampMs;
            if (elapsed >= BURST_MIN_DURATION_MS && contiguous >= SEEK_URGENT_PIECES) {
                setBandwidthMode(BandwidthMode.NORMAL, "Buffer estavel (+" + contiguous + ")");
            }
        } else if (bandwidthMode == BandwidthMode.NORMAL && contiguous < BUFFER_TURBO_THRESHOLD) {
            setBandwidthMode(BandwidthMode.TURBO, "Buffer baixo (+" + contiguous + ")");
        }
    }

    private void setBandwidthMode(BandwidthMode targetMode, String reason) {
        if (targetMode == BandwidthMode.TURBO) {
            lastBurstTimestampMs = System.currentTimeMillis();
        }
        boolean changed = (bandwidthMode != targetMode);
        bandwidthMode = targetMode;

        int limit;
        if (targetMode == BandwidthMode.TURBO) {
            limit = BURST_LIMIT_BYTES;
        } else if (targetMode == BandwidthMode.BUFFER_OK) {
            limit = KEEP_ALIVE_LIMIT_BYTES;
        } else {
            limit = NORMAL_LIMIT_BYTES;
        }

        if (limit == lastAppliedLimitBytes && !changed) return;

        synchronized (torrentLock) {
            if (session != null) {
                session.downloadRateLimit(limit);
            }
            if (torrentHandle != null && torrentHandle.isValid()) {
                torrentHandle.swig().set_download_limit(limit);
            }
        }
        lastAppliedLimitBytes = limit;

        if (changed) {
            String label;
            if (targetMode == BandwidthMode.TURBO) {
                label = "TURBO (ate 3.2 MB/s)";
            } else if (targetMode == BandwidthMode.BUFFER_OK) {
                label = "BUFFER OK (pausado, peers ativos)";
            } else {
                label = "NORMAL (1-1.8 MB/s)";
            }
            log(label + " - " + reason);
        }
    }

    private int countContiguousAhead() {
        synchronized (torrentLock) {
            if (torrentHandle == null || !torrentHandle.isValid()) return 0;
            int contiguous = 0;
            int maxCheck = Math.min(lastFilePiece, playbackCursorPiece + 32);
            for (int i = playbackCursorPiece; i <= maxCheck; i++) {
                if (torrentHandle.havePiece(i)) {
                    contiguous++;
                } else {
                    break;
                }
            }
            return contiguous;
        }
    }

    public StatsSnapshot getStats() {
        evaluateBandwidthMode();
        synchronized (torrentLock) {
            if (torrentHandle == null || !torrentHandle.isValid()) {
                return new StatsSnapshot(0, 0, 0, playbackCursorPiece, 0, playbackCursorPiece, numPieces, activeFileSize, bandwidthMode, active);
            }
            TorrentStatus status = torrentHandle.status();
            int rate = status.downloadPayloadRate();
            int peers = status.numPeers();
            int seeds = status.numSeeds();
            int contiguous = countContiguousAhead();
            int bufferedEnd = Math.min(lastFilePiece, playbackCursorPiece + contiguous);
            return new StatsSnapshot(
                    rate,
                    peers,
                    seeds,
                    playbackCursorPiece,
                    contiguous,
                    bufferedEnd,
                    numPieces,
                    activeFileSize,
                    bandwidthMode,
                    active
            );
        }
    }

    public void stop() {
        active = false;
        metadataReady = false;
        synchronized (pieceMonitor) {
            pieceMonitor.notifyAll();
        }
        if (startThread != null) {
            startThread.interrupt();
            startThread = null;
        }
        synchronized (torrentLock) {
            if (torrentHandle != null && session != null) {
                try {
                    session.swig().remove_torrent(torrentHandle.swig());
                } catch (Exception ignored) {
                }
            }
            torrentHandle = null;
            piecePriorityCache = null;
        }
        videoFile = null;
        playbackCursorPiece = 0;
        lastAppliedCursor = -1;
    }

    public void destroy() {
        stop();
        synchronized (torrentLock) {
            if (session != null) {
                try {
                    session.stop();
                } catch (Exception ignored) {
                }
                session = null;
            }
        }
    }

    private void cleanOldFiles() {
        File[] old = saveDir.listFiles();
        if (old == null) return;
        for (File f : old) {
            if (!f.getName().equals("torrent_file.torrent")) {
                deleteRecursive(f);
            }
        }
    }

    private void deleteRecursive(File target) {
        if (target.isDirectory()) {
            File[] children = target.listFiles();
            if (children != null) {
                for (File child : children) {
                    deleteRecursive(child);
                }
            }
        }
        //noinspection ResultOfMethodCallIgnored
        target.delete();
    }

    private void log(String message) {
        if (listener != null) {
            listener.onLog(message);
        }
    }
}
