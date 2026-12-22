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
 * Engine de streaming BitTorrent com ordem sequencial real e buffer deslizante estilo YouTube:
 * - Frente estreita (prioridade 7/6 com deadline apenas nas proximas 3 pecas): todos os seeds
 *   atacam em paralelo a peca atual e a proxima, sem dividir banda em 16 pecas ao mesmo tempo.
 * - Horizonte rolante limitado (apenas +37 pecas a frente ficam em prioridade 1 para manter
 *   16-20 seeds conectados sem NUNCA baixar pecas aleatorias como 685, 738 ou 1039).
 * - beginFastSeek() limpa deadlines e zera a janela antiga na hora (sem desperdiçar 3-4s no seek).
 * - Limites reais: Normal 1.5 MB/s (~1.7 MB/s barra), Turbo 2.5 MB/s (~2.8 MB/s barra),
 *   Buffer OK 128 KB/s keep-alive.
 * - Log em lote (1x por segundo) das pecas baixadas, sem impacto na reproducao.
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
    // Normal ~1.5 MB/s payload -> ~1.6-1.8 MB/s real | Turbo ~2.5 MB/s payload -> ~2.7-3.0 MB/s real
    public static final int NORMAL_LIMIT_BYTES = (int) (1.5 * 1024 * 1024); // 1.5 MB/s
    public static final int BURST_LIMIT_BYTES = (int) (2.5 * 1024 * 1024);  // 2.5 MB/s
    private static final int KEEP_ALIVE_LIMIT_BYTES = 128 * 1024;           // 128 KB/s (mantem seeds quentes)
    private static final int UPLOAD_LIMIT_BYTES = 192 * 1024;               // 192 KB/s

    // Janela deslizante em ordem real:
    // - Frente estreita (dist 0..2): unica com deadline + prioridade 7/6 (sem espalhar banda!)
    // - Buffer (dist 3..13): prioridade 4/2 sem deadline
    // - Ancora de seeds (dist 14..37): prioridade 1 (mantem 16-20 seeds conectados; NUNCA zera tudo!)
    // - Fora do horizonte (> +37 e passado, exceto 0..1 e ultima): prioridade 0 (ZERO pecas aleatorias!)
    private static final int HEADER_PROTECT_PIECES = 2;
    private static final int WINDOW_ACTIVE_PIECES = 14;
    private static final int SEED_ANCHOR_PIECES = 24;
    private static final int HORIZON_PIECES = WINDOW_ACTIVE_PIECES + SEED_ANCHOR_PIECES;
    private static final int BUFFER_TARGET_PIECES = 14;
    private static final int BUFFER_RESUME_PIECES = 8;
    private static final int BUFFER_TURBO_THRESHOLD = 3;
    private static final int TURBO_RELAX_PIECES = 5;
    private static final long BURST_MIN_DURATION_MS = 1800L;
    private static final long BURST_WAIT_TRIGGER_MS = 600L;
    private static final long SEEK_LOCKOUT_MS = 4000L;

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

    private volatile BandwidthMode bandwidthMode = BandwidthMode.TURBO;
    private volatile long lastBurstTimestampMs = 0L;
    private volatile int lastAppliedLimitBytes = -1;
    private volatile long ignoreHeaderJumpUntilMs = 0L;
    private volatile long seekBoostUntilMs = 0L;
    private volatile int activeStreamId = 0;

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
                            synchronized (pieceMonitor) {
                                pieceMonitor.notifyAll();
                            }
                        }
                    }
                });

                sm.start();

                settings_pack sp = new settings_pack();
                sp.set_int(settings_pack.int_types.connections_limit.swigValue(), 200);
                sp.set_int(settings_pack.int_types.connection_speed.swigValue(), 60);
                sp.set_int(settings_pack.int_types.active_downloads.swigValue(), 4);
                sp.set_int(settings_pack.int_types.active_seeds.swigValue(), 2);
                sp.set_int(settings_pack.int_types.download_rate_limit.swigValue(), BURST_LIMIT_BYTES);
                sp.set_int(settings_pack.int_types.upload_rate_limit.swigValue(), UPLOAD_LIMIT_BYTES);
                // Ajustes criticos para streaming rapido (evita 1 peer lento travar peca 0/1095/seek por 12s+):
                sp.set_int(settings_pack.int_types.whole_pieces_threshold.swigValue(), 0);
                sp.set_int(settings_pack.int_types.request_timeout.swigValue(), 5);
                sp.set_int(settings_pack.int_types.peer_connect_timeout.swigValue(), 5);
                sp.set_int(settings_pack.int_types.request_queue_time.swigValue(), 2);
                sp.set_int(settings_pack.int_types.initial_picker_threshold.swigValue(), 0);
                sp.set_bool(settings_pack.bool_types.strict_end_game_mode.swigValue(), false);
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
            for (int w = 0; w < 120 && active; w++) {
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

            // Baixa peca 0 (cabecalho), ultima peca (indice MKV) e ja enfileira pecas 1..11 em paralelo
            log("Baixando peca " + firstFilePiece + " (cabecalho), " + lastFilePiece + " (indice) e inicio...");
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
            applyWindow(firstFilePiece, false);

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

            // Zera o arquivo todo primeiro e abre SOMENTE o horizonte inicial [0..HORIZON_PIECES] + ultima peca!
            // Isso elimina 100% das pecas aleatorias (685, 738, 651, 1030, 1039) e mantem os seeds conectados!
            int initialHorizonEnd = Math.min(lastFilePiece, firstFilePiece + HORIZON_PIECES - 1);
            for (int i = firstFilePiece; i <= lastFilePiece; i++) {
                setPiecePriorityCached(i, (byte) 0);
            }
            for (int i = firstFilePiece; i <= initialHorizonEnd; i++) {
                setPiecePriorityCached(i, (byte) 1);
            }

            // Concentra 100% dos seeds na peca 0 (cabecalho) e na ultima peca (indice MKV) primeiro!
            setPiecePriorityCached(firstFilePiece, (byte) 7);
            setPieceDeadlineCached(firstFilePiece, 0);
            if (lastFilePiece != firstFilePiece) {
                setPiecePriorityCached(lastFilePiece, (byte) 7);
                setPieceDeadlineCached(lastFilePiece, 0);
            }
            // Pre-preenche apenas a frente estreita logo apos 0 (sem espalhar em 12+ deadlines!)
            if (firstFilePiece + 1 < lastFilePiece) {
                setPiecePriorityCached(firstFilePiece + 1, (byte) 6);
                setPieceDeadlineCached(firstFilePiece + 1, 100);
            }
            if (firstFilePiece + 2 < lastFilePiece) {
                setPiecePriorityCached(firstFilePiece + 2, (byte) 5);
                setPieceDeadlineCached(firstFilePiece + 2, 250);
            }
            int startupTailEnd = Math.min(lastFilePiece - 1, firstFilePiece + WINDOW_ACTIVE_PIECES - 1);
            for (int i = firstFilePiece + 3; i <= startupTailEnd; i++) {
                setPiecePriorityCached(i, i <= firstFilePiece + 5 ? (byte) 4 : (byte) 2);
            }

            torrentHandle.forceReannounce();
            lastAppliedCursor = -1;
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
        // Cancela IMEDIATAMENTE os deadlines e prioridades da janela antiga (evita desperdiçar 3-4s
        // terminando pecas velhas como 76..80 antes do LibVLC pedir o novo keyframe!)
        synchronized (torrentLock) {
            if (torrentHandle != null && torrentHandle.isValid()) {
                clearDeadlinesAndResetCache();
                int headerEnd = Math.min(lastFilePiece, firstFilePiece + HEADER_PROTECT_PIECES - 1);
                int oldStart = Math.max(firstFilePiece, lastAppliedCursor >= 0 ? lastAppliedCursor : playbackCursorPiece);
                int oldEnd = Math.min(lastFilePiece, oldStart + WINDOW_ACTIVE_PIECES - 1);
                for (int i = oldStart; i <= oldEnd; i++) {
                    if (i <= headerEnd || i == lastFilePiece) continue;
                    if (!torrentHandle.havePiece(i)) {
                        setPiecePriorityCached(i, (byte) 0);
                    }
                }
            }
        }
        setBandwidthMode(BandwidthMode.TURBO, "Seek rapido (aguardando indice MKV)");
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

            int horizonEnd = Math.min(lastFilePiece, targetPiece + HORIZON_PIECES - 1);
            int headerEnd = Math.min(lastFilePiece, firstFilePiece + HEADER_PROTECT_PIECES - 1);
            boolean needFullSweep = isSeek || lastAppliedCursor == -1 || Math.abs(targetPiece - lastAppliedCursor) >= 6;

            if (needFullSweep) {
                clearDeadlinesAndResetCache();
            }

            // 1. Frente estreita EM ORDEM: apenas dist 0..2 recebem deadline (7/7/6), concentrando
            //    todos os seeds na peca atual em vez de dividir 2.5 MB/s por 16 pecas ao mesmo tempo!
            for (int i = targetPiece; i <= horizonEnd; i++) {
                if (torrentHandle.havePiece(i)) continue;
                int dist = i - targetPiece;
                if (dist == 0) {
                    setPiecePriorityCached(i, (byte) 7);
                    setPieceDeadlineCached(i, 0);
                } else if (dist == 1) {
                    setPiecePriorityCached(i, (byte) 7);
                    setPieceDeadlineCached(i, 50);
                } else if (dist == 2) {
                    setPiecePriorityCached(i, (byte) 6);
                    setPieceDeadlineCached(i, 150);
                } else if (dist <= 4) {
                    setPiecePriorityCached(i, (byte) 4);
                } else if (dist < WINDOW_ACTIVE_PIECES) {
                    setPiecePriorityCached(i, (byte) 2);
                } else {
                    // Ancora de seeds (dist 14..37): mantem seeds conectados sem puxar pecas aleatorias longe!
                    setPiecePriorityCached(i, (byte) 1);
                }
            }

            // 2. Fora do horizonte rolante: prioridade 0 (exceto cabecalho 0..1 e ultima peca MKV Cues).
            //    Impede completamente pecas aleatorias no meio/fim do filme!
            if (needFullSweep) {
                for (int i = firstFilePiece; i <= lastFilePiece; i++) {
                    if (i >= targetPiece && i <= horizonEnd) continue;
                    boolean isHeader = i <= headerEnd;
                    boolean isLast = i == lastFilePiece;
                    if (isHeader || isLast) continue;
                    if (torrentHandle.havePiece(i)) continue;
                    setPiecePriorityCached(i, (byte) 0);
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

            long elapsed = System.currentTimeMillis() - startWait;
            if (elapsed >= BURST_WAIT_TRIGGER_MS && !notifiedBuffering) {
                notifiedBuffering = true;
                listener.onBufferState(true);
                setBandwidthMode(BandwidthMode.TURBO, "Buffer baixo na peca " + pieceIndex);
            }

            synchronized (pieceMonitor) {
                try {
                    pieceMonitor.wait(80);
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
                label = "TURBO (ate 2.5 MB/s)";
            } else if (targetMode == BandwidthMode.BUFFER_OK) {
                label = "BUFFER OK (128 KB/s keep-alive)";
            } else {
                label = "NORMAL (1.5 MB/s)";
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

    private int countWindowReady() {
        synchronized (torrentLock) {
            if (torrentHandle == null || !torrentHandle.isValid()) return 0;
            int ready = 0;
            int end = Math.min(lastFilePiece, playbackCursorPiece + WINDOW_ACTIVE_PIECES - 1);
            for (int i = playbackCursorPiece; i <= end; i++) {
                if (torrentHandle.havePiece(i)) {
                    ready++;
                }
            }
            return ready;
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
        evaluateBandwidthMode();
        synchronized (torrentLock) {
            if (torrentHandle == null || !torrentHandle.isValid()) {
                return new StatsSnapshot(0, 0, 0, playbackCursorPiece, 0, 0, playbackCursorPiece, numPieces, activeFileSize, bandwidthMode, active);
            }
            TorrentStatus status = torrentHandle.status();
            int rate = status.downloadPayloadRate();
            int peers = status.numPeers();
            int seeds = status.numSeeds();
            int contiguous = countContiguousAhead();
            int windowReady = countWindowReady();
            int bufferedEnd = Math.min(lastFilePiece, playbackCursorPiece + contiguous);
            return new StatsSnapshot(
                    rate,
                    peers,
                    seeds,
                    playbackCursorPiece,
                    contiguous,
                    windowReady,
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
