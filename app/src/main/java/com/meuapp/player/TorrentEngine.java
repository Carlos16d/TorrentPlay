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
 * Engine de streaming BitTorrent otimizado (estilo Stremio):
 * - SettingsPack agressivo para descoberta rapida (DHT, LSD, UPnP, announce_to_all_trackers, 200 conexoes).
 * - Nao zera pecas A FRENTE do cursor: usa prioridade 1 (baixa) no restante do arquivo para manter
 *   todas as conexoes vivas e nunca cair para 0 peers.
 * - Zera (priority 0) apenas pecas ANTIGAS atras do cursor (exceto header e footer).
 * - Protege requisicoes de probe de rodape (MKV Cues) sem sequestrar o cursor principal.
 * - Controle adaptativo de banda:
 *   * NORMAL: 2.5 MB/s (media real ~1.5-2.5 MB/s igual Stremio, economiza dados e nao esquenta)
 *   * TURBO:  5.0 MB/s (pico 3-5 MB/s no inicio, seek ou buffer baixo)
 * - AlertListener livre de locks pesados (apenas acorda o monitor instantaneamente).
 */
public class TorrentEngine {

    public enum BandwidthMode {
        NORMAL,
        TURBO
    }

    public static class StatsSnapshot {
        public final int downloadRateBps;
        public final int numPeers;
        public final int numSeeds;
        public final int currentPiece;
        public final int bufferAheadPieces;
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

    // Limites adaptativos estilo Stremio (bytes/s)
    public static final int NORMAL_LIMIT_BYTES = (int) (1.8 * 1024 * 1024); // 1.8 MB/s (media real 1.2-1.8 MB/s)
    public static final int BURST_LIMIT_BYTES = (int) (3.2 * 1024 * 1024);  // 3.2 MB/s (pico real ~3.0-3.4 MB/s)
    private static final int UPLOAD_LIMIT_BYTES = 256 * 1024;               // 256 KB/s para manter peers ativos

    // Janela deslizante enxuta (concentra banda onde o player realmente esta lendo)
    private static final int HEADER_PROTECT_PIECES = 2;
    private static final int FOOTER_PROTECT_PIECES = 2;
    private static final int WINDOW_AHEAD_PIECES = 12;
    private static final int BUFFER_CONTIGUOUS_TO_RELAX = 4;
    private static final int BUFFER_WINDOW_TO_RELAX = 6;
    private static final long BURST_MIN_DURATION_MS = 3500L;
    private static final long BURST_WAIT_TRIGGER_MS = 1200L;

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
                // AlertListener ultra-leve: NUNCA segura torrentLock na thread de alertas do libtorrent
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

                // Tuning de sessao estilo Stremio: conecta rapido sem estourar o limite de internet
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
            // PRESERVA flags padrao do libtorrent em vez de sobrescreve-las!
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

            // Aguarda metadados do magnet (ate 60s)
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

            // Aplica janela inicial imediatamente (sem zerar pecas futuras -> mantem todos os peers ativos!)
            applyWindow(firstFilePiece, false);

            // Assim que a peca 0 (cabecalho) estiver pronta, ja entrega o arquivo ao player em poucos segundos!
            log("Baixando cabecalho (peca " + firstFilePiece + ")...");
            waitForPiece(firstFilePiece, 20000L);

            File targetFile = null;
            for (int i = 0; i < 40 && active; i++) {
                targetFile = resolveVideoFile(ti);
                if (targetFile != null && targetFile.exists() && targetFile.length() > 0) {
                    break;
                }
                Thread.sleep(200);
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

            // Prioridade MAXIMA apenas na peca 0 para abrir o video em ~2-3s (nao divide banda com rodape!)
            setPiecePriorityCached(firstFilePiece, (byte) 7);
            torrentHandle.swig().set_piece_deadline(firstFilePiece, 0);
            if (firstFilePiece + 1 <= lastFilePiece) {
                setPiecePriorityCached(firstFilePiece + 1, (byte) 6);
                torrentHandle.swig().set_piece_deadline(firstFilePiece + 1, 500);
            }

            // Rodape com prioridade moderada (4), sem deadline, para nao roubar banda da peca 0
            int footerStart = Math.max(firstFilePiece + HEADER_PROTECT_PIECES, lastFilePiece - FOOTER_PROTECT_PIECES + 1);
            for (int i = footerStart; i <= lastFilePiece; i++) {
                setPiecePriorityCached(i, (byte) 4);
            }

            torrentHandle.forceReannounce();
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
     * Usado por leituras de probe do MKV/MP4 (ex.: ler Cues no final do arquivo).
     * Eleva a prioridade da peca solicitada SEM mover o cursor principal nem zerar a janela!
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
                    torrentHandle.swig().set_piece_deadline(i, 600);
                }
            }
        }
    }

    /**
     * Atualiza o cursor principal de reproducao (sequencial ou seek do usuario).
     * Regras para velocidade maxima + 0 quedas de conexao:
     * 1) Janela ativa [cursor..cursor+24]: prioridade 7/6/5 + deadlines escalonados.
     * 2) Pecas ATRAS do cursor (exceto header): prioridade 0 (nao desperdiça banda com pecas antigas).
     * 3) Pecas A FRENTE da janela: prioridade 1 (baixa) para que peers continuem sempre conectados e ativos!
     */
    public void focusWindow(int targetPiece, boolean isSeek) {
        if (!active || !metadataReady) return;
        int clamped = Math.max(firstFilePiece, Math.min(lastFilePiece, targetPiece));
        if (!isSeek && clamped == lastAppliedCursor) {
            return;
        }
        if (isSeek) {
            setBandwidthMode(BandwidthMode.TURBO, "Seek para peca " + clamped);
        }
        applyWindow(clamped, isSeek);
    }

    private void applyWindow(int targetPiece, boolean isSeek) {
        playbackCursorPiece = targetPiece;

        synchronized (torrentLock) {
            if (torrentHandle == null || !torrentHandle.isValid()) return;

            int windowEnd = Math.min(lastFilePiece, targetPiece + WINDOW_AHEAD_PIECES);
            int headerEnd = Math.min(lastFilePiece, firstFilePiece + HEADER_PROTECT_PIECES - 1);
            int footerStart = Math.max(firstFilePiece, lastFilePiece - FOOTER_PROTECT_PIECES + 1);
            boolean needFullSweep = isSeek || lastAppliedCursor == -1 || Math.abs(targetPiece - lastAppliedCursor) >= 3;

            // Em seek ou salto grande, limpa deadlines antigos de uma vez (muito mais rapido e seguro)
            if (needFullSweep) {
                torrentHandle.clearPieceDeadlines();
            }

            // 1. PRIMEIRO ativa a nova janela enxuta com deadlines escalonados (peca atual com deadline 0!)
            for (int i = targetPiece; i <= windowEnd; i++) {
                if (torrentHandle.havePiece(i)) continue;
                int dist = i - targetPiece;
                if (dist == 0) {
                    setPiecePriorityCached(i, (byte) 7);
                    torrentHandle.swig().set_piece_deadline(i, 0);
                } else if (dist == 1) {
                    setPiecePriorityCached(i, (byte) 7);
                    torrentHandle.swig().set_piece_deadline(i, 400);
                } else if (dist == 2) {
                    setPiecePriorityCached(i, (byte) 6);
                    torrentHandle.swig().set_piece_deadline(i, 900);
                } else if (dist <= 6) {
                    setPiecePriorityCached(i, (byte) 5);
                    torrentHandle.swig().set_piece_deadline(i, 1800 + (dist * 300));
                } else {
                    setPiecePriorityCached(i, (byte) 4);
                }
            }

            // 2. So reajusta prioridades fora da janela quando houver mudanca real (usando cache -> quase zero JNI)
            if (needFullSweep) {
                for (int i = firstFilePiece; i <= lastFilePiece; i++) {
                    if (i >= targetPiece && i <= windowEnd) continue;
                    boolean isHeader = i <= headerEnd;
                    boolean isFooter = i >= footerStart;
                    if (isHeader || isFooter) continue;
                    if (torrentHandle.havePiece(i)) continue;

                    if (i < targetPiece) {
                        // Pecas antigas atras do cursor -> desliga (nao desperdiça internet)
                        setPiecePriorityCached(i, (byte) 0);
                    } else {
                        // Pecas futuras -> prioridade 1 (mantem peers vivos sem competir com a janela!)
                        setPiecePriorityCached(i, (byte) 1);
                    }
                }
            } else if (lastAppliedCursor > headerEnd && lastAppliedCursor < targetPiece) {
                // Avanco sequencial leve: apenas desliga a(s) peca(s) que ficaram para tras
                for (int i = Math.max(headerEnd + 1, lastAppliedCursor); i < targetPiece; i++) {
                    if (!torrentHandle.havePiece(i)) {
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
            boolean have = false;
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
                    pieceMonitor.wait(200);
                } catch (InterruptedException e) {
                    if (notifiedBuffering) listener.onBufferState(false);
                    return false;
                }
            }
        }

        if (notifiedBuffering) listener.onBufferState(false);
        return false;
    }

    private void evaluateBandwidthMode() {
        if (!active || !metadataReady || bandwidthMode != BandwidthMode.TURBO) return;
        long elapsed = System.currentTimeMillis() - lastBurstTimestampMs;
        if (elapsed < BURST_MIN_DURATION_MS) return;

        int[] counts = countBufferStats();
        int contiguousAhead = counts[0];
        int downloadedInWindow = counts[1];
        if (contiguousAhead >= BUFFER_CONTIGUOUS_TO_RELAX || downloadedInWindow >= BUFFER_WINDOW_TO_RELAX) {
            setBandwidthMode(BandwidthMode.NORMAL, "Buffer estavel (+" + contiguousAhead + " seq / " + downloadedInWindow + " janela)");
        }
    }

    private void setBandwidthMode(BandwidthMode targetMode, String reason) {
        if (targetMode == BandwidthMode.TURBO) {
            lastBurstTimestampMs = System.currentTimeMillis();
        }
        boolean changed = (bandwidthMode != targetMode);
        bandwidthMode = targetMode;

        int limit = (targetMode == BandwidthMode.TURBO) ? BURST_LIMIT_BYTES : NORMAL_LIMIT_BYTES;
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
            String label = (targetMode == BandwidthMode.TURBO)
                    ? "Modo TURBO (ate 3.2 MB/s)"
                    : "Modo NORMAL (1-1.8 MB/s)";
            log(label + " - " + reason);
        }
    }

    private int[] countBufferStats() {
        synchronized (torrentLock) {
            if (torrentHandle == null || !torrentHandle.isValid()) return new int[]{0, 0};
            int contiguous = 0;
            int totalInWindow = 0;
            boolean stillContiguous = true;
            int maxCheck = Math.min(lastFilePiece, playbackCursorPiece + WINDOW_AHEAD_PIECES);
            for (int i = playbackCursorPiece; i <= maxCheck; i++) {
                if (torrentHandle.havePiece(i)) {
                    totalInWindow++;
                    if (stillContiguous) contiguous++;
                } else {
                    stillContiguous = false;
                }
            }
            return new int[]{contiguous, totalInWindow};
        }
    }

    public StatsSnapshot getStats() {
        evaluateBandwidthMode();
        synchronized (torrentLock) {
            if (torrentHandle == null || !torrentHandle.isValid()) {
                return new StatsSnapshot(0, 0, 0, playbackCursorPiece, 0, numPieces, activeFileSize, bandwidthMode, active);
            }
            TorrentStatus status = torrentHandle.status();
            int rate = status.downloadPayloadRate();
            int peers = status.numPeers();
            int seeds = status.numSeeds();
            int ahead = countBufferStats()[1];
            return new StatsSnapshot(
                    rate,
                    peers,
                    seeds,
                    playbackCursorPiece,
                    ahead,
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
