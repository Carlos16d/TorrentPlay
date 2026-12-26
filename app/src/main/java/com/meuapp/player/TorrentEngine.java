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
import org.libtorrent4j.alerts.PieceFinishedAlert;
import org.libtorrent4j.swig.add_torrent_params;
import org.libtorrent4j.swig.error_code;
import org.libtorrent4j.swig.libtorrent;
import org.libtorrent4j.swig.settings_pack;
import org.libtorrent4j.swig.torrent_handle_vector;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ConcurrentLinkedQueue;

/**
 * Engine de streaming BitTorrent com janela estrita 10 + 5 (zero pecas aleatorias + seeds ativos):
 * - Inicio: baixa apenas a ultima peca (MKV Cues) + as 10 primeiras (0..9), zerando todo o resto
 *   atomicamente via prioritizePieces(Priority.IGNORE).
 * - Regra 5-em-10: enquanto < 5 pecas dentro das 10 estiverem prontas, NENHUMA peca fora delas baixa.
 *   Assim que >= 5 das 10 fecham, libera +5 a frente com prioridade MENOR (2/1), mantendo as que
 *   faltam nas 10 originais com prioridade MAIOR (7/6/4).
 * - Mantem seeds conectados: close_redundant_connections=false, min_reconnect_time=2s,
 *   connection_speed=100 e forceReannounce automatico quando seeds < 6.
 * - Seek rapido: zera atomicamente todas as pecas antigas na hora e foca apenas as 10 do keyframe.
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
        public final int windowReadyPieces;
        public final int windowTotalPieces;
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
                int windowReadyPieces,
                int windowTotalPieces,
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
            this.windowReadyPieces = windowReadyPieces;
            this.windowTotalPieces = windowTotalPieces;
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

    // Limites reais (considerando overhead TCP/UDP/BitTorrent na barra de status):
    // Normal ~1.75 MB/s payload -> ~1.8-2.0 MB/s real | Turbo ~3.0 MB/s payload -> ~3.1 MB/s real
    public static final int NORMAL_LIMIT_BYTES = (int) (1.75 * 1024 * 1024); // 1.75 MB/s
    public static final int BURST_LIMIT_BYTES = (int) (3.0 * 1024 * 1024);   // 3.0 MB/s
    private static final int KEEP_ALIVE_LIMIT_BYTES = 128 * 1024;            // 128 KB/s (mantem seeds quentes)
    private static final int UPLOAD_LIMIT_BYTES = 192 * 1024;                // 192 KB/s

    // Pipeline deslizante estrito: 4 pecas paralelas ativas dentro do limite maximo de 9 pecas!
    // - Boot: SOMENTE peca 0 e ultima (MKV Cues) ate ambas terminarem
    // - Janela: abre NO MAXIMO 4 pecas pendentes por vez (nunca deixa 946..950 ou 23..26 passarem na frente!)
    // - Assim que qualquer uma das 4 termina, a proxima da fila entra imediatamente (respeitando teto de 9)
    // - Buffer compacto (2 a 5 pecas): >= 5 -> BUFFER OK (128 KB/s) | <= 3 -> NORMAL | < 2 -> TURBO
    private static final int HEADER_PROTECT_PIECES = 2;
    private static final int CORE_WINDOW_PIECES = 9;
    private static final int ACTIVE_PARALLEL_PIECES = 4;
    private static final int BUFFER_TARGET_PIECES = 5;
    private static final int BUFFER_RESUME_PIECES = 3;
    private static final int BUFFER_TURBO_THRESHOLD = 2;
    private static final int TURBO_RELAX_PIECES = 3;
    private static final long BURST_MIN_DURATION_MS = 1400L;
    private static final long BURST_WAIT_TRIGGER_MS = 350L;
    private static final long SEEK_LOCKOUT_MS = 2800L;
    private static final long REANNOUNCE_INTERVAL_MS = 6000L;

    private final File saveDir;
    private final EngineListener listener;

    private final Object torrentLock = new Object();
    private final Object pieceMonitor = new Object();
    private final ConcurrentLinkedQueue<Integer> finishedPiecesQueue = new ConcurrentLinkedQueue<>();

    private SessionManager session;
    private torrent_handle_vector retainedHandleVector = null;
    private TorrentInfo retainedTorrentInfo = null;
    private TorrentHandle torrentHandle;
    private Thread startThread;
    private byte[] piecePriorityCache = null;
    private int[] pieceDeadlineCache = null;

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
    private volatile int lastAppliedOpenEnd = -1;
    private volatile boolean lastUnlockedState = false;

    private volatile BandwidthMode bandwidthMode = BandwidthMode.TURBO;
    private volatile long lastBurstTimestampMs = 0L;
    private volatile int lastAppliedLimitBytes = -1;
    private volatile long ignoreHeaderJumpUntilMs = 0L;
    private volatile long seekBoostUntilMs = 0L;
    private volatile long lastReannounceMs = 0L;
    private volatile int activeStreamId = 0;
    private volatile int finishedPiecesSeq = 0;
    private volatile int lastRefilledSeq = -1;
    private volatile boolean startupBurstActive = false;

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
                            if (alert instanceof PieceFinishedAlert) {
                                finishedPiecesQueue.offer(((PieceFinishedAlert) alert).pieceIndex());
                            }
                            finishedPiecesSeq++;
                            synchronized (pieceMonitor) {
                                pieceMonitor.notifyAll();
                            }
                        }
                    }
                });

                sm.start();

                settings_pack sp = new settings_pack();
                sp.set_int(settings_pack.int_types.connections_limit.swigValue(), 250);
                sp.set_int(settings_pack.int_types.connection_speed.swigValue(), 200);
                sp.set_int(settings_pack.int_types.active_downloads.swigValue(), 4);
                sp.set_int(settings_pack.int_types.active_seeds.swigValue(), 2);
                sp.set_int(settings_pack.int_types.auto_manage_interval.swigValue(), 5);
                sp.set_int(settings_pack.int_types.download_rate_limit.swigValue(), BURST_LIMIT_BYTES);
                sp.set_int(settings_pack.int_types.upload_rate_limit.swigValue(), UPLOAD_LIMIT_BYTES);
                // Ajustes para velocidade real (3.0 MB/s burst / 1.75 MB/s normal), seek rapido e seeds ativos:
                sp.set_int(settings_pack.int_types.whole_pieces_threshold.swigValue(), 0);
                sp.set_int(settings_pack.int_types.request_timeout.swigValue(), 3);
                sp.set_int(settings_pack.int_types.peer_connect_timeout.swigValue(), 5);
                sp.set_int(settings_pack.int_types.min_reconnect_time.swigValue(), 2);
                sp.set_int(settings_pack.int_types.max_failcount.swigValue(), 5);
                sp.set_int(settings_pack.int_types.request_queue_time.swigValue(), 2);
                sp.set_int(settings_pack.int_types.max_out_request_queue.swigValue(), 250);
                sp.set_int(settings_pack.int_types.initial_picker_threshold.swigValue(), 0);
                // CRITICO no Android Wi-Fi: impede o uTP LEDBAT de frear seeds TCP para ~1.1 MB/s!
                sp.set_int(settings_pack.int_types.mixed_mode_algorithm.swigValue(),
                        settings_pack.bandwidth_mixed_algo_t.prefer_tcp.swigValue());
                sp.set_bool(settings_pack.bool_types.close_redundant_connections.swigValue(), false);
                sp.set_bool(settings_pack.bool_types.strict_end_game_mode.swigValue(), false);
                sp.set_bool(settings_pack.bool_types.rate_limit_ip_overhead.swigValue(), false);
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
        lastAppliedOpenEnd = -1;
        lastUnlockedState = false;
        startupBurstActive = true;
        finishedPiecesQueue.clear();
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
            // Mantem flags padrao + auto_managed; streaming guiado por set_piece_deadline (estilo Stremio)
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
                    if (session == null || !active) break;
                    torrent_handle_vector handles = session.swig().get_torrents();
                    if (handles.size() > 0) {
                        // IMPORTANTE: retem o torrent_handle_vector enquanto torrentHandle estiver ativo!
                        // handles.get(0) retorna ponteiro emprestado; se o GC coletar `handles`, causa
                        // SIGSEGV (use-after-free) dentro de libtorrent4j.so (torrent_handle_is_valid).
                        retainedHandleVector = handles;
                        found = new TorrentHandle(handles.get(0));
                        torrentHandle = found;
                        torrentHandle.forceReannounce();
                        break;
                    }
                }
            }

            if (found == null || !active) {
                if (active) listener.onError("Falha ao adicionar torrent na sessao");
                active = false;
                return;
            }

            TorrentInfo ti = null;
            for (int w = 0; w < 500 && active; w++) {
                synchronized (torrentLock) {
                    if (torrentHandle == null || !torrentHandle.isValid()) {
                        active = false;
                        return;
                    }
                    ti = torrentHandle.torrentFile();
                    if (ti != null) {
                        retainedTorrentInfo = ti;
                        break;
                    }
                }
                if (w > 0 && w % 64 == 0) {
                    log("Aguardando metadados (" + ((w * 120) / 1000) + "s)...");
                }
                Thread.sleep(120);
            }

            if (ti == null || !active) {
                if (active) listener.onError("Tempo esgotado buscando metadados");
                active = false;
                return;
            }

            setupVideoFileAndBoundaries(ti);
            metadataReady = true;

            // Fase 1 (rapida): 100% dos seeds baixam SOMENTE peca 0 e ultima (MKV Cues) sem disputa!
            log("Baixando peca " + firstFilePiece + " e ultima (" + lastFilePiece + ") primeiro...");
            long waitStart = System.currentTimeMillis();
            waitForPieces(new int[]{ firstFilePiece, lastFilePiece }, 8000L);

            boolean hasFirst = hasPieceSafe(firstFilePiece);
            boolean hasLast = hasPieceSafe(lastFilePiece);
            if (!hasFirst && active) {
                waitForPieces(new int[]{ firstFilePiece }, 4000L);
                hasFirst = hasPieceSafe(firstFilePiece);
                hasLast = hasPieceSafe(lastFilePiece);
            }
            float waitSec = (System.currentTimeMillis() - waitStart) / 1000f;
            log(String.format(
                    Locale.getDefault(),
                    "Inicio (%.1fs): peca %d=%s | peca %d=%s",
                    waitSec,
                    firstFilePiece, hasFirst ? "OK" : "PEND",
                    lastFilePiece, hasLast ? "OK" : "PEND"
            ));

            flushDownloadedPiecesLog();
            int bootCursor = (hasFirst && firstFilePiece < lastFilePiece) ? firstFilePiece + 1 : firstFilePiece;
            applyWindow(bootCursor, false);

            File targetFile = null;
            for (int i = 0; i < 80 && active; i++) {
                targetFile = resolveVideoFile(ti);
                if (targetFile != null && targetFile.exists() && targetFile.length() > 0) {
                    break;
                }
                Thread.sleep(60);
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
        pieceDeadlineCache = new int[numPieces];
        for (int i = 0; i < numPieces; i++) {
            piecePriorityCache[i] = -1;
            pieceDeadlineCache[i] = -1;
        }

        synchronized (torrentLock) {
            if (torrentHandle == null || !torrentHandle.isValid()) return;

            Priority[] prios = Priority.array(Priority.IGNORE, fileCount);
            prios[bestIdx] = Priority.LOW;
            torrentHandle.prioritizeFiles(prios);

            // Zera ATOMICAMENTE todas as pecas do torrent para IGNORE (0)!
            // Assim nenhuma peca aleatoria (685, 738, 1030, 1039...) pode ser pedida em nenhum momento.
            resetAllPiecesToIgnoreLocked();

            // Boot isolado: SOMENTE peca 0 (cabecalho) e ultima peca (MKV Cues)!
            // Evita disputar banda com 1..9 antes de 0 e ultima finalizarem.
            setPiecePriorityCached(firstFilePiece, (byte) 7);
            setPieceDeadlineCached(firstFilePiece, 0);
            if (lastFilePiece != firstFilePiece) {
                setPiecePriorityCached(lastFilePiece, (byte) 7);
                setPieceDeadlineCached(lastFilePiece, 0);
            }

            torrentHandle.forceReannounce();
            lastReannounceMs = System.currentTimeMillis();
            lastAppliedCursor = -1;
            lastAppliedOpenEnd = firstFilePiece;
            lastUnlockedState = false;
        }

        log("Video: " + videoFileName + " | Pecas " + firstFilePiece + ".." + lastFilePiece);
    }

    private void resetAllPiecesToIgnoreLocked() {
        if (torrentHandle == null || !torrentHandle.isValid() || numPieces <= 0) return;
        torrentHandle.prioritizePieces(Priority.array(Priority.IGNORE, numPieces));
        if (piecePriorityCache != null) {
            for (int i = 0; i < piecePriorityCache.length; i++) {
                piecePriorityCache[i] = 0;
            }
        }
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

    private void setPieceDeadlineCached(int index, int deadlineMs) {
        if (index < 0 || index >= numPieces || torrentHandle == null || !torrentHandle.isValid()) return;
        if (pieceDeadlineCache != null && index < pieceDeadlineCache.length) {
            int current = pieceDeadlineCache[index];
            // Nunca reseta um deadline igual ou mais urgente (evita thrashing na fila time-critical do libtorrent)
            if (current != -1 && deadlineMs >= current) {
                return;
            }
            pieceDeadlineCache[index] = deadlineMs;
        }
        torrentHandle.swig().set_piece_deadline(index, deadlineMs);
    }

    private void clearDeadlinesAndResetCache() {
        if (torrentHandle == null || !torrentHandle.isValid()) return;
        torrentHandle.clearPieceDeadlines();
        if (pieceDeadlineCache != null) {
            for (int i = 0; i < pieceDeadlineCache.length; i++) {
                pieceDeadlineCache[i] = -1;
            }
        }
    }

    private boolean hasPieceSafe(int pieceIndex) {
        if (pieceIndex < 0 || pieceIndex >= numPieces) return false;
        synchronized (torrentLock) {
            if (torrentHandle == null || !torrentHandle.isValid()) return false;
            return torrentHandle.havePiece(pieceIndex);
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
                        setPieceDeadlineCached(p, 0);
                    }
                }
            }
            if (allReady) return true;
            synchronized (pieceMonitor) {
                try {
                    pieceMonitor.wait(120);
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
     * Incrementa o ID da stream principal e acorda imediatamente qualquer leitura HTTP antiga
     * presa em waitForPiece(), impedindo conexoes zumbis de sequestrar o cursor de volta!
     */
    public int nextMainStreamId() {
        int id = ++activeStreamId;
        synchronized (pieceMonitor) {
            pieceMonitor.notifyAll();
        }
        return id;
    }

    public int getActiveStreamId() {
        return activeStreamId;
    }

    /**
     * Prepara o motor para um seek imediato baseado no indice MKV (Cues):
     * - Cancela streams HTTP antigas (evita voltar para peca 19/0)
     * - Liga TURBO e impede BUFFER_OK por 6s enquanto o player pula para o keyframe real
     * - Protege releitura do cabecalho bytes=0- pelo LibVLC durante o :start-time
     */
    public void beginFastSeek() {
        nextMainStreamId();
        protectSeekRestart(8000L);
        seekBoostUntilMs = System.currentTimeMillis() + SEEK_LOCKOUT_MS;
        // Limpa deadlines e zera ATOMICAMENTE todas as pecas antigas na hora (mantendo 0..1 e ultima)!
        // Evita desperdiçar 3-10s terminando pecas velhas como 967..983 antes do keyframe real!
        synchronized (torrentLock) {
            if (torrentHandle != null && torrentHandle.isValid()) {
                clearDeadlinesAndResetCache();
                resetAllPiecesToIgnoreLocked();
                int headerEnd = Math.min(lastFilePiece, firstFilePiece + HEADER_PROTECT_PIECES - 1);
                for (int i = firstFilePiece; i <= headerEnd; i++) {
                    if (!torrentHandle.havePiece(i)) {
                        setPiecePriorityCached(i, (byte) 7);
                    }
                }
                if (!torrentHandle.havePiece(lastFilePiece)) {
                    setPiecePriorityCached(lastFilePiece, (byte) 7);
                }
                lastAppliedCursor = -1;
                lastAppliedOpenEnd = -1;
                lastUnlockedState = false;
            }
        }
        setBandwidthMode(BandwidthMode.TURBO, "Seek rapido (aguardando indice MKV)");
    }

    /**
     * Chamado quando o primeiro frame real aparece: permite voltar suavemente para 1.75 MB/s
     * assim que o buffer a frente estiver saudavel.
     */
    public void onPlaybackStarted() {
        if (!active || !metadataReady) return;
        startupBurstActive = false;
        seekBoostUntilMs = 0L;
        if (bandwidthMode == BandwidthMode.TURBO && countContiguousAhead() >= TURBO_RELAX_PIECES) {
            setBandwidthMode(BandwidthMode.NORMAL, "Reproducao iniciada");
        }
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
     * Apenas prioriza o rodape/cabecalho (Cues MKV / Header) sem mover o cursor principal.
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
                    setPieceDeadlineCached(i, 0);
                }
            }
        }
    }

    /**
     * Atualiza o cursor principal (reproducao sequencial ou salto real de keyframe).
     * Se o destino de um "seek" ja estiver no buffer em disco, nao limpa deadlines nem dispara TURBO.
     */
    public void focusWindow(int targetPiece, boolean isSeek) {
        if (!active || !metadataReady) return;
        int clamped = Math.max(firstFilePiece, Math.min(lastFilePiece, targetPiece));
        boolean realUncachedSeek = false;
        if (isSeek) {
            int aheadAtTarget = countContiguousFrom(clamped);
            realUncachedSeek = (aheadAtTarget < BUFFER_RESUME_PIECES);
            if (realUncachedSeek) {
                ignoreHeaderJumpUntilMs = 0L;
                seekBoostUntilMs = System.currentTimeMillis() + SEEK_LOCKOUT_MS;
                setBandwidthMode(BandwidthMode.TURBO, "Seek peca " + clamped);
            } else if (clamped == lastAppliedCursor) {
                return;
            }
        } else if (clamped == lastAppliedCursor) {
            return;
        }
        applyWindow(clamped, realUncachedSeek);
    }

    private void applyWindow(int targetPiece, boolean isSeek) {
        playbackCursorPiece = targetPiece;

        synchronized (torrentLock) {
            if (torrentHandle == null || !torrentHandle.isValid()) return;

            int headerEnd = Math.min(lastFilePiece, firstFilePiece + HEADER_PROTECT_PIECES - 1);
            int windowEnd = Math.min(lastFilePiece, targetPiece + CORE_WINDOW_PIECES - 1);
            boolean needFullSweep = isSeek || lastAppliedCursor == -1 || Math.abs(targetPiece - lastAppliedCursor) >= 6;

            if (needFullSweep) {
                clearDeadlinesAndResetCache();
                resetAllPiecesToIgnoreLocked();
            } else {
                // Limpa passado e qualquer sobra alem da janela de 9 (mantendo 0..1 e ultima se ainda pendentes)
                if (lastAppliedCursor < targetPiece) {
                    for (int i = lastAppliedCursor; i < targetPiece; i++) {
                        if (i <= headerEnd || i == lastFilePiece) continue;
                        if (!torrentHandle.havePiece(i)) {
                            setPiecePriorityCached(i, (byte) 0);
                        }
                    }
                }
                if (lastAppliedOpenEnd > windowEnd) {
                    for (int i = windowEnd + 1; i <= lastAppliedOpenEnd; i++) {
                        if (i <= headerEnd || i == lastFilePiece) continue;
                        if (!torrentHandle.havePiece(i)) {
                            setPiecePriorityCached(i, (byte) 0);
                        }
                    }
                }
            }

            // Garante cabecalho (0..1) e ultima peca (MKV Cues) se ainda nao baixaram
            for (int i = firstFilePiece; i <= headerEnd; i++) {
                if (!torrentHandle.havePiece(i)) {
                    setPiecePriorityCached(i, (byte) 7);
                    setPieceDeadlineCached(i, 0);
                }
            }
            if (!torrentHandle.havePiece(lastFilePiece)) {
                setPiecePriorityCached(lastFilePiece, (byte) 7);
                setPieceDeadlineCached(lastFilePiece, 0);
            }

            // Pipeline deslizante estrito: EXATAMENTE ate 4 pecas pendentes em paralelo dentro das 9!
            // Evita que pecas distantes (ex: 946..950 / 23..26) terminem antes da peca atual (942 / 18).
            int activeCount = 0;
            int highestActive = targetPiece;
            for (int i = targetPiece; i <= windowEnd; i++) {
                if (torrentHandle.havePiece(i)) continue;
                if (activeCount < ACTIVE_PARALLEL_PIECES) {
                    if (activeCount == 0) {
                        setPiecePriorityCached(i, (byte) 7);
                        setPieceDeadlineCached(i, 0);
                    } else if (activeCount == 1) {
                        setPiecePriorityCached(i, (byte) 7);
                        setPieceDeadlineCached(i, 80);
                    } else if (activeCount == 2) {
                        setPiecePriorityCached(i, (byte) 6);
                        setPieceDeadlineCached(i, 180);
                    } else {
                        setPiecePriorityCached(i, (byte) 6);
                        setPieceDeadlineCached(i, 300);
                    }
                    highestActive = i;
                    activeCount++;
                } else {
                    if (i <= headerEnd || i == lastFilePiece) continue;
                    setPiecePriorityCached(i, (byte) 0);
                }
            }

            // Se TODAS as 9 pecas acabaram (ex: pausado), abre +2 em prioridade 1 para manter seeds vivos
            if (activeCount == 0 && windowEnd < lastFilePiece) {
                int extraEnd = Math.min(lastFilePiece, windowEnd + 2);
                for (int i = windowEnd + 1; i <= extraEnd; i++) {
                    if (!torrentHandle.havePiece(i)) {
                        setPiecePriorityCached(i, (byte) 1);
                        highestActive = i;
                    }
                }
            }

            lastAppliedCursor = targetPiece;
            lastAppliedOpenEnd = Math.max(windowEnd, highestActive);
            lastUnlockedState = (activeCount == 0);
            lastRefilledSeq = finishedPiecesSeq;
        }
    }

    private int countDoneInRangeLocked(int from, int to) {
        if (torrentHandle == null || !torrentHandle.isValid()) return 0;
        int done = 0;
        for (int i = from; i <= to; i++) {
            if (torrentHandle.havePiece(i)) done++;
        }
        return done;
    }

    private int countUndownloadedInRangeLocked(int from, int to) {
        if (torrentHandle == null || !torrentHandle.isValid()) return 0;
        int missing = 0;
        for (int i = from; i <= to; i++) {
            if (!torrentHandle.havePiece(i)) missing++;
        }
        return missing;
    }

    public boolean waitForPiece(int pieceIndex, long timeoutMs) {
        return waitForPiece(pieceIndex, timeoutMs, -1);
    }

    public boolean waitForPiece(int pieceIndex, long timeoutMs, int expectedStreamId) {
        if (pieceIndex < 0 || pieceIndex >= numPieces) return false;
        long startWait = System.currentTimeMillis();
        long deadline = startWait + timeoutMs;
        boolean notifiedBuffering = false;

        while (active && System.currentTimeMillis() < deadline) {
            if (expectedStreamId >= 0 && expectedStreamId != activeStreamId) {
                if (notifiedBuffering) listener.onBufferState(false);
                return false;
            }

            boolean have;
            synchronized (torrentLock) {
                if (torrentHandle == null || !torrentHandle.isValid()) {
                    if (notifiedBuffering) listener.onBufferState(false);
                    return false;
                }
                have = torrentHandle.havePiece(pieceIndex);
                if (!have) {
                    setPiecePriorityCached(pieceIndex, (byte) 7);
                    setPieceDeadlineCached(pieceIndex, 0);
                }
            }

            if (have) {
                if (notifiedBuffering) listener.onBufferState(false);
                return true;
            }

            if (finishedPiecesSeq != lastRefilledSeq) {
                applyWindow(playbackCursorPiece, false);
            }

            long elapsed = System.currentTimeMillis() - startWait;
            if (elapsed >= BURST_WAIT_TRIGGER_MS && !notifiedBuffering) {
                notifiedBuffering = true;
                listener.onBufferState(true);
                setBandwidthMode(BandwidthMode.TURBO, "Buffer baixo na peca " + pieceIndex);
            }

            synchronized (pieceMonitor) {
                try {
                    pieceMonitor.wait(60);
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
     * Histerese estilo YouTube com trava de seguranca durante seeks:
     * - Nunca pausa para BUFFER_OK nos primeiros 6s apos um seek!
     * - >= 10 pecas contiguas -> BUFFER_OK (keep-alive 16 KB/s, peers continuam ativos)
     * - <= 6 pecas contiguas -> retoma NORMAL (1-1.5 MB/s)
     * - < 3 pecas contiguas -> TURBO (ate 2.6 MB/s)
     */
    private void evaluateBandwidthMode() {
        if (!active || !metadataReady) return;
        if (startupBurstActive) {
            if (bandwidthMode != BandwidthMode.TURBO) {
                setBandwidthMode(BandwidthMode.TURBO, "Inicio rapido");
            }
            return;
        }
        int contiguous = countContiguousAhead();
        boolean inSeekLockout = System.currentTimeMillis() < seekBoostUntilMs;

        if (!inSeekLockout && contiguous >= BUFFER_TARGET_PIECES) {
            if (bandwidthMode != BandwidthMode.BUFFER_OK) {
                setBandwidthMode(BandwidthMode.BUFFER_OK, "Buffer cheio (+" + contiguous + " pecas)");
            }
            return;
        }

        if (bandwidthMode == BandwidthMode.BUFFER_OK) {
            if (inSeekLockout || contiguous <= BUFFER_RESUME_PIECES) {
                setBandwidthMode(inSeekLockout ? BandwidthMode.TURBO : BandwidthMode.NORMAL,
                        "Retomando buffer (+" + contiguous + ")");
            }
            return;
        }

        if (bandwidthMode == BandwidthMode.TURBO) {
            long elapsed = System.currentTimeMillis() - lastBurstTimestampMs;
            if (!inSeekLockout && elapsed >= BURST_MIN_DURATION_MS && contiguous >= TURBO_RELAX_PIECES) {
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
                label = "TURBO (ate 3.0 MB/s)";
            } else if (targetMode == BandwidthMode.BUFFER_OK) {
                label = "BUFFER OK (128 KB/s keep-alive)";
            } else {
                label = "NORMAL (1.75 MB/s)";
            }
            log(label + " - " + reason);
        }
    }

    private int countContiguousFrom(int startPiece) {
        synchronized (torrentLock) {
            if (torrentHandle == null || !torrentHandle.isValid()) return 0;
            int contiguous = 0;
            int maxCheck = Math.min(lastFilePiece, startPiece + 32);
            for (int i = startPiece; i <= maxCheck; i++) {
                if (torrentHandle.havePiece(i)) {
                    contiguous++;
                } else {
                    break;
                }
            }
            return contiguous;
        }
    }

    private int countContiguousAhead() {
        return countContiguousFrom(playbackCursorPiece);
    }

    private void checkWindowUnlock() {
        if (!active || !metadataReady) return;
        if (finishedPiecesSeq != lastRefilledSeq) {
            applyWindow(playbackCursorPiece, false);
        }
    }

    private void flushDownloadedPiecesLog() {
        if (finishedPiecesQueue.isEmpty()) return;
        List<Integer> batch = new ArrayList<>();
        Integer idx;
        while ((idx = finishedPiecesQueue.poll()) != null) {
            batch.add(idx);
            if (batch.size() >= 64) break;
        }
        if (batch.isEmpty()) return;

        StringBuilder sb = new StringBuilder("Pecas OK: ");
        int show = Math.min(batch.size(), 12);
        for (int i = 0; i < show; i++) {
            if (i > 0) sb.append(", ");
            sb.append(batch.get(i));
        }
        if (batch.size() > show) {
            sb.append("... (").append(batch.size()).append(")");
        }
        log(sb.toString());
    }

    public StatsSnapshot getStats() {
        flushDownloadedPiecesLog();
        checkWindowUnlock();
        evaluateBandwidthMode();
        boolean reannounced = false;
        int reannounceSeeds = 0;
        TorrentStatus statusSnapshot;
        int peers;
        int seeds;
        int rate;
        int contiguous;
        int windowTotal;
        int windowReady;
        int bufferedEnd;
        synchronized (torrentLock) {
            if (torrentHandle == null || !torrentHandle.isValid()) {
                return new StatsSnapshot(0, 0, 0, playbackCursorPiece, 0, 0, CORE_WINDOW_PIECES, playbackCursorPiece, numPieces, activeFileSize, bandwidthMode, active);
            }
            statusSnapshot = torrentHandle.status();
            rate = statusSnapshot.downloadPayloadRate();
            peers = statusSnapshot.numPeers();
            seeds = statusSnapshot.numSeeds();
            long now = System.currentTimeMillis();
            if (active && metadataReady && seeds < 8 && (now - lastReannounceMs) >= REANNOUNCE_INTERVAL_MS) {
                torrentHandle.forceReannounce();
                lastReannounceMs = now;
                reannounced = true;
                reannounceSeeds = seeds;
            }
            contiguous = countContiguousAhead();
            int end = Math.min(lastFilePiece, lastAppliedOpenEnd >= playbackCursorPiece
                    ? lastAppliedOpenEnd
                    : playbackCursorPiece + CORE_WINDOW_PIECES - 1);
            windowTotal = Math.max(1, end - playbackCursorPiece + 1);
            windowReady = countDoneInRangeLocked(playbackCursorPiece, end);
            bufferedEnd = Math.min(lastFilePiece, playbackCursorPiece + contiguous);
        }
        if (reannounced) {
            log("Poucos seeds (" + reannounceSeeds + ") - buscando mais...");
        }
        return new StatsSnapshot(
                rate,
                peers,
                seeds,
                playbackCursorPiece,
                contiguous,
                windowReady,
                windowTotal,
                bufferedEnd,
                numPieces,
                activeFileSize,
                bandwidthMode,
                active
        );
    }

    public void stop() {
        active = false;
        metadataReady = false;
        finishedPiecesQueue.clear();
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
            // Sempre limpar torrentHandle ANTES de soltar retainedHandleVector!
            torrentHandle = null;
            retainedHandleVector = null;
            retainedTorrentInfo = null;
            piecePriorityCache = null;
            pieceDeadlineCache = null;
        }
        videoFile = null;
        playbackCursorPiece = 0;
        lastAppliedCursor = -1;
        lastAppliedOpenEnd = -1;
        lastUnlockedState = false;
        startupBurstActive = false;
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
