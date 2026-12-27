package com.meuapp.player;

import org.libtorrent4j.AlertListener;
import org.libtorrent4j.FileStorage;
import org.libtorrent4j.Priority;
import org.libtorrent4j.SessionManager;
import org.libtorrent4j.TorrentFlags;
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
 * Engine de streaming BitTorrent v1.22 (alcance estrito + velocidade exata):
 * - Inicio: trava estritamente nas 20 primeiras pecas (0..19) + ultima (MKV Cues) via
 *   DEFAULT_DONT_DOWNLOAD + allowed_fast_set_size=0 + METADATA_RECEIVED instantaneo.
 *   Expande concorrencia dentro de 0..19 ate atingir 3.0 MB/s; so libera >= 20 com 90% (18/20) OK.
 * - Seek rapido: comeca exatamente com 3 pecas (target..target+2) em ate 3.0 MB/s;
 *   se apos 0.9s estiver abaixo de 2.2 MB/s, expande no maximo ate 5 pecas.
 * - Reproducao: cai IMEDIATAMENTE para 1.5-2.0 MB/s (NORMAL 1.5 / BOOST 2.0) ao iniciar frame/seek;
 *   so volta a 3.0 MB/s em travamento real (>= 600ms) ou novo seek.
 */
public class TorrentEngine {

    public enum BandwidthMode {
        NORMAL,
        BOOST,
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

    // Limites estritos solicitados:
    // - TURBO (inicio / seek): MAX 3.0 MB/s
    // - BOOST (reproducao com buffer baixo): MAX 2.0 MB/s
    // - NORMAL (reproducao estavel): 1.5 MB/s (sempre entre 1 e 2 MB/s!)
    // - BUFFER_OK (buffer cheio >= 12 pecas): 512 KB/s (mantem seeds TCP/uTP quentes para seek rapido!)
    public static final int NORMAL_LIMIT_BYTES = (int) (1.5 * 1024 * 1024);  // 1.5 MB/s
    public static final int BOOST_LIMIT_BYTES = (int) (2.0 * 1024 * 1024);   // 2.0 MB/s
    public static final int BURST_LIMIT_BYTES = (int) (3.0 * 1024 * 1024);   // 3.0 MB/s
    private static final int KEEP_ALIVE_LIMIT_BYTES = 512 * 1024;            // 512 KB/s
    private static final int UPLOAD_LIMIT_BYTES = 256 * 1024;                // 256 KB/s

    // Limites de alcance estrito:
    // - Gate inicial: apenas pecas 0..19 (20 pecas) + ultima (MKV Cues); so libera >= 20 com >= 90% (18/20)
    // - Seek: TRAVADO em exatamente 3 pecas (target..target+2) — sem ampliar para 5!
    private static final int HEADER_PROTECT_PIECES = 2;
    private static final int STARTUP_GATE_PIECES = 20;
    private static final int BOOT_INITIAL_CONCURRENCY = 4;
    private static final int BOOT_RATE_TARGET_BPS = (int) (2.6 * 1024 * 1024);
    private static final int SEEK_BASE_PIECES = 3;
    private static final int SEEK_MAX_PIECES = 3;
    private static final int SEEK_RATE_TARGET_BPS = (int) (2.2 * 1024 * 1024);
    private static final long SEEK_EXPAND_AFTER_MS = 900L;
    private static final int NORMAL_WINDOW_PIECES = 8;
    private static final int BOOST_WINDOW_PIECES = 10;
    private static final int TURBO_WINDOW_PIECES = 10;
    private static final int BUFFER_TARGET_PIECES = 12;
    private static final int BUFFER_RESUME_PIECES = 8;
    private static final int NORMAL_STABLE_PIECES = 5;
    private static final int BUFFER_BOOST_THRESHOLD = 4;
    private static final long BURST_MIN_DURATION_MS = 1200L;
    private static final long BURST_WAIT_TRIGGER_MS = 600L;
    private static final long SEEK_LOCKOUT_MS = 2500L;
    private static final long SEEK_BURST_MAX_MS = 12000L;
    private static final long REANNOUNCE_INTERVAL_MS = 15000L;
    private static final int REANNOUNCE_MIN_SEEDS = 30;
    private static final long CONCURRENCY_STEP_MS = 600L;

    private final File saveDir;
    private final EngineListener listener;

    private final Object torrentLock = new Object();
    private final Object pieceMonitor = new Object();
    private final Object metadataMonitor = new Object();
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
    private volatile boolean metadataAlertReceived = false;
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
    private volatile boolean startupGateActive = false;
    private volatile boolean playbackStarted = false;
    private volatile int bootConcurrency = BOOT_INITIAL_CONCURRENCY;
    private volatile long lastConcurrencyStepMs = 0L;
    private volatile boolean seekBurstActive = false;
    private volatile long seekStartedAtMs = 0L;
    private volatile long seekBurstUntilMs = 0L;
    private volatile int seekDynamicWindow = SEEK_BASE_PIECES;
    private volatile int lastDownloadRateBps = 0;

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
                        return new int[]{
                                AlertType.PIECE_FINISHED.swig(),
                                AlertType.METADATA_RECEIVED.swig()
                        };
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
                        } else if (alert.type() == AlertType.METADATA_RECEIVED) {
                            metadataAlertReceived = true;
                            synchronized (metadataMonitor) {
                                metadataMonitor.notifyAll();
                            }
                        }
                    }
                });

                sm.start();

                settings_pack sp = new settings_pack();
                sp.set_int(settings_pack.int_types.connections_limit.swigValue(), 500);
                sp.set_int(settings_pack.int_types.connection_speed.swigValue(), 400);
                sp.set_int(settings_pack.int_types.max_peerlist_size.swigValue(), 6000);
                sp.set_int(settings_pack.int_types.peer_turnover.swigValue(), 0);
                sp.set_int(settings_pack.int_types.active_downloads.swigValue(), 4);
                sp.set_int(settings_pack.int_types.active_seeds.swigValue(), 2);
                sp.set_int(settings_pack.int_types.auto_manage_interval.swigValue(), 5);
                sp.set_int(settings_pack.int_types.download_rate_limit.swigValue(), BURST_LIMIT_BYTES);
                sp.set_int(settings_pack.int_types.upload_rate_limit.swigValue(), UPLOAD_LIMIT_BYTES);
                // Pipeline + UDP/uTP otimizado para Android Wi-Fi:
                // - allowed_fast_set_size=0: bloqueia anuncios BEP 6 de pecas aleatorias
                // - peer_proportional: equilibrio justo entre TCP e UDP/uTP (nao sufoca seeds uTP atras de NAT!)
                // - recv/send_socket_buffer_size (2MB / 1MB) + utp_target_delay=200ms: evita perda de pacotes UDP
                sp.set_int(settings_pack.int_types.allowed_fast_set_size.swigValue(), 0);
                sp.set_int(settings_pack.int_types.whole_pieces_threshold.swigValue(), 0);
                sp.set_int(settings_pack.int_types.request_timeout.swigValue(), 3);
                sp.set_int(settings_pack.int_types.piece_timeout.swigValue(), 5);
                sp.set_int(settings_pack.int_types.torrent_connect_boost.swigValue(), 150);
                sp.set_int(settings_pack.int_types.peer_connect_timeout.swigValue(), 6);
                sp.set_int(settings_pack.int_types.min_reconnect_time.swigValue(), 2);
                sp.set_int(settings_pack.int_types.max_failcount.swigValue(), 6);
                sp.set_int(settings_pack.int_types.request_queue_time.swigValue(), 2);
                sp.set_int(settings_pack.int_types.max_out_request_queue.swigValue(), 500);
                sp.set_int(settings_pack.int_types.initial_picker_threshold.swigValue(), 0);
                sp.set_int(settings_pack.int_types.utp_target_delay.swigValue(), 200);
                sp.set_int(settings_pack.int_types.utp_connect_timeout.swigValue(), 2000);
                sp.set_int(settings_pack.int_types.recv_socket_buffer_size.swigValue(), 2 * 1024 * 1024);
                sp.set_int(settings_pack.int_types.send_socket_buffer_size.swigValue(), 1 * 1024 * 1024);
                sp.set_int(settings_pack.int_types.mixed_mode_algorithm.swigValue(),
                        settings_pack.bandwidth_mixed_algo_t.peer_proportional.swigValue());
                sp.set_bool(settings_pack.bool_types.close_redundant_connections.swigValue(), false);
                sp.set_bool(settings_pack.bool_types.strict_end_game_mode.swigValue(), false);
                sp.set_bool(settings_pack.bool_types.prioritize_partial_pieces.swigValue(), false);
                sp.set_bool(settings_pack.bool_types.rate_limit_ip_overhead.swigValue(), false);
                sp.set_bool(settings_pack.bool_types.enable_outgoing_utp.swigValue(), true);
                sp.set_bool(settings_pack.bool_types.enable_incoming_utp.swigValue(), true);
                sp.set_bool(settings_pack.bool_types.enable_outgoing_tcp.swigValue(), true);
                sp.set_bool(settings_pack.bool_types.enable_incoming_tcp.swigValue(), true);
                sp.set_bool(settings_pack.bool_types.enable_upnp.swigValue(), true);
                sp.set_bool(settings_pack.bool_types.enable_natpmp.swigValue(), true);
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
        metadataAlertReceived = false;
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
        startupGateActive = true;
        playbackStarted = false;
        bootConcurrency = BOOT_INITIAL_CONCURRENCY;
        lastConcurrencyStepMs = System.currentTimeMillis();
        seekBurstActive = false;
        seekStartedAtMs = 0L;
        seekBurstUntilMs = 0L;
        seekDynamicWindow = SEEK_BASE_PIECES;
        lastDownloadRateBps = 0;
        finishedPiecesQueue.clear();
        setBandwidthMode(BandwidthMode.TURBO, "Inicio rapido (ate 3.0 MB/s)");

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
            // DEFAULT_DONT_DOWNLOAD evita a corrida de prioridade 4 antes dos metadados chegarem!
            // Todos os peers continuam conectados e nenhuma peca aleatoria baixa antes da hora.
            p.setFlags(p.getFlags().or_(TorrentFlags.AUTO_MANAGED).or_(TorrentFlags.DEFAULT_DONT_DOWNLOAD));
            p.setMax_connections(500);
            p.setMax_uploads(16);
            p.setDownload_limit(BURST_LIMIT_BYTES);

            synchronized (torrentLock) {
                session.swig().async_add_torrent(p);
            }

            TorrentHandle found = null;
            for (int i = 0; i < 150 && active; i++) {
                Thread.sleep(60);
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
            long metaWaitStart = System.currentTimeMillis();
            int lastLoggedMetaSec = 0;
            while (active && (System.currentTimeMillis() - metaWaitStart) < 60000L) {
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
                int elapsedSec = (int) ((System.currentTimeMillis() - metaWaitStart) / 1000L);
                if (elapsedSec >= lastLoggedMetaSec + 6) {
                    lastLoggedMetaSec = elapsedSec;
                    log("Aguardando metadados (" + elapsedSec + "s)...");
                }
                synchronized (metadataMonitor) {
                    if (!metadataAlertReceived && active) {
                        try {
                            metadataMonitor.wait(50);
                        } catch (InterruptedException e) {
                            return;
                        }
                    }
                }
            }

            if (ti == null || !active) {
                if (active) listener.onError("Tempo esgotado buscando metadados");
                active = false;
                return;
            }

            setupVideoFileAndBoundaries(ti);
            metadataReady = true;

            // Fase 1 focalizada: 0 + ultima (MKV Cues) em prioridade maxima e apenas 1..2 de apoio!
            // Evita que pecas 10..15 roubem a banda da peca 0 e da ultima no arranque.
            log("Baixando peca " + firstFilePiece + " + ultima (" + lastFilePiece + ") primeiro...");
            long waitStart = System.currentTimeMillis();
            waitForPieces(new int[]{ firstFilePiece, lastFilePiece }, 4000L);

            boolean hasFirst = hasPieceSafe(firstFilePiece);
            boolean hasLast = hasPieceSafe(lastFilePiece);
            if (!hasFirst && active) {
                waitForPieces(new int[]{ firstFilePiece }, 2000L);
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
            for (int i = 0; i < 120 && active; i++) {
                targetFile = resolveVideoFile(ti);
                if (targetFile != null && targetFile.exists() && targetFile.length() > 0) {
                    break;
                }
                Thread.sleep(40);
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

            // Boot estritamente dentro de 0..19 + ultima (MKV Cues):
            // - Peca 0 e ultima: prioridade 7, deadline 0ms
            // - Comeca com BOOT_INITIAL_CONCURRENCY (4 pecas) e expande dentro de 0..19 se < 2.6 MB/s!
            setPiecePriorityCached(firstFilePiece, (byte) 7);
            setPieceDeadlineCached(firstFilePiece, 0);
            if (lastFilePiece != firstFilePiece) {
                setPiecePriorityCached(lastFilePiece, (byte) 7);
                setPieceDeadlineCached(lastFilePiece, 0);
            }
            int gateEnd = Math.min(lastFilePiece, firstFilePiece + STARTUP_GATE_PIECES - 1);
            int bootWarmEnd = Math.min(gateEnd, firstFilePiece + Math.max(1, bootConcurrency - 2));
            for (int i = firstFilePiece + 1; i <= bootWarmEnd; i++) {
                if (i == lastFilePiece) continue;
                setPiecePriorityCached(i, (byte) 6);
                setPieceDeadlineCached(i, 120);
            }

            torrentHandle.forceReannounce();
            lastReannounceMs = System.currentTimeMillis();
            lastAppliedCursor = -1;
            lastAppliedOpenEnd = Math.max(firstFilePiece, bootWarmEnd);
            lastUnlockedState = false;
            startupGateActive = true;
            lastConcurrencyStepMs = System.currentTimeMillis();
        }

        log("Video: " + videoFileName + " | Pecas " + firstFilePiece + ".." + lastFilePiece + " (gate inicial 0.." + Math.min(lastFilePiece, firstFilePiece + STARTUP_GATE_PIECES - 1) + ")");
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
        long now = System.currentTimeMillis();
        startupGateActive = false;
        seekBurstActive = true;
        seekStartedAtMs = now;
        seekDynamicWindow = SEEK_BASE_PIECES;
        seekBurstUntilMs = now + SEEK_BURST_MAX_MS;
        seekBoostUntilMs = now + SEEK_LOCKOUT_MS;
        lastConcurrencyStepMs = now;
        // Limpa deadlines e zera ATOMICAMENTE todas as pecas antigas na hora (mantendo 0..1 e ultima)!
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
        setBandwidthMode(BandwidthMode.TURBO, "Seek rapido (" + SEEK_BASE_PIECES + " pecas | ate 3.0 MB/s)");
    }

    /**
     * Chamado quando o primeiro frame real aparece: SEMPRE sai de TURBO (3.0 MB/s)
     * e cai imediatamente para 1.5-2.0 MB/s (NORMAL ou BOOST).
     */
    public void onPlaybackStarted() {
        if (!active || !metadataReady) return;
        playbackStarted = true;
        startupBurstActive = false;
        seekBurstActive = false;
        seekStartedAtMs = 0L;
        seekBurstUntilMs = 0L;
        seekBoostUntilMs = 0L;
        seekDynamicWindow = SEEK_BASE_PIECES;
        int contiguous = countContiguousAhead();
        if (contiguous >= NORMAL_STABLE_PIECES) {
            setBandwidthMode(BandwidthMode.NORMAL, "Reproducao iniciada (+" + contiguous + ")");
        } else {
            setBandwidthMode(BandwidthMode.BOOST, "Reproducao iniciada (+" + contiguous + ")");
        }
    }

    /**
     * Chamado assim que o frame do seek aparece na tela: SEMPRE sai de TURBO (3.0 MB/s)
     * e cai imediatamente para 1.5-2.0 MB/s (NORMAL ou BOOST).
     */
    public void onSeekCompleted() {
        if (!active || !metadataReady) return;
        playbackStarted = true;
        seekBurstActive = false;
        seekStartedAtMs = 0L;
        seekBurstUntilMs = 0L;
        seekBoostUntilMs = 0L;
        seekDynamicWindow = SEEK_BASE_PIECES;
        int contiguous = countContiguousAhead();
        if (contiguous >= NORMAL_STABLE_PIECES) {
            setBandwidthMode(BandwidthMode.NORMAL, "Seek concluido (+" + contiguous + ")");
        } else {
            setBandwidthMode(BandwidthMode.BOOST, "Seek concluido (+" + contiguous + ")");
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

    private int getActiveWindowSize() {
        if (seekBurstActive && System.currentTimeMillis() < seekBurstUntilMs) {
            return seekDynamicWindow;
        }
        if (startupGateActive) {
            return bootConcurrency;
        }
        if (startupBurstActive || bandwidthMode == BandwidthMode.TURBO) {
            return TURBO_WINDOW_PIECES;
        }
        if (bandwidthMode == BandwidthMode.BOOST) {
            return BOOST_WINDOW_PIECES;
        }
        return NORMAL_WINDOW_PIECES;
    }

    private void applyWindow(int targetPiece, boolean isSeek) {
        playbackCursorPiece = targetPiece;
        String gateUnlockedMsg = null;

        synchronized (torrentLock) {
            if (torrentHandle == null || !torrentHandle.isValid()) return;

            int headerEnd = Math.min(lastFilePiece, firstFilePiece + HEADER_PROTECT_PIECES - 1);
            int gateEnd = Math.min(lastFilePiece, firstFilePiece + STARTUP_GATE_PIECES - 1);
            boolean inStartupGate = startupGateActive && !isSeek && !seekBurstActive;

            if (inStartupGate) {
                int gateSize = Math.max(1, gateEnd - firstFilePiece + 1);
                int doneInGate = countDoneInRangeLocked(firstFilePiece, gateEnd);
                int unlockNeeded = Math.max(1, (int) Math.ceil(gateSize * 0.90));
                if (doneInGate >= unlockNeeded) {
                    startupGateActive = false;
                    inStartupGate = false;
                    gateUnlockedMsg = "Gate inicial 90% OK (" + doneInGate + "/" + gateSize + ") - liberando proximas pecas";
                }
            }

            boolean inSeekWindow = seekBurstActive && System.currentTimeMillis() < seekBurstUntilMs;
            int activeWindow = inStartupGate ? bootConcurrency : getActiveWindowSize();
            int effectiveCursor = inStartupGate ? Math.min(targetPiece, gateEnd) : targetPiece;
            int windowEnd = inStartupGate
                    ? gateEnd
                    : Math.min(lastFilePiece, effectiveCursor + activeWindow - 1);
            boolean needFullSweep = isSeek || lastAppliedCursor == -1 || Math.abs(effectiveCursor - lastAppliedCursor) >= 6;

            if (needFullSweep) {
                clearDeadlinesAndResetCache();
                resetAllPiecesToIgnoreLocked();
            } else {
                // Limpa passado e qualquer sobra alem do limite atual (mantendo 0..1 e ultima)
                if (lastAppliedCursor < effectiveCursor && !inStartupGate) {
                    for (int i = lastAppliedCursor; i < effectiveCursor; i++) {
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

            int activeCount = 0;
            int highestActive = effectiveCursor;

            if (inStartupGate) {
                // Fase inicial ESTRITA dentro de 0..19: NENHUMA peca >= 20 e aberta!
                // Prioriza primeiro do cursor ate 19, depois qualquer buraco pendente entre 0..cursor-1.
                int maxToOpen = Math.max(1, bootConcurrency);
                for (int i = effectiveCursor; i <= gateEnd; i++) {
                    if (torrentHandle.havePiece(i)) continue;
                    if (activeCount < maxToOpen) {
                        byte prio = (activeCount < 3) ? (byte) 7 : (activeCount < 6 ? (byte) 6 : (byte) 5);
                        int dl = (activeCount == 0) ? 0
                                : (activeCount == 1) ? 50
                                : (activeCount == 2) ? 120
                                : (activeCount == 3) ? 220
                                : (activeCount == 4) ? 350
                                : (activeCount == 5) ? 500 : -1;
                        setPiecePriorityCached(i, prio);
                        if (dl >= 0) setPieceDeadlineCached(i, dl);
                        highestActive = Math.max(highestActive, i);
                        activeCount++;
                    } else if (i > headerEnd && i != lastFilePiece) {
                        setPiecePriorityCached(i, (byte) 0);
                    }
                }
                for (int i = firstFilePiece; i < effectiveCursor; i++) {
                    if (torrentHandle.havePiece(i)) continue;
                    if (activeCount < maxToOpen || i <= headerEnd) {
                        setPiecePriorityCached(i, (byte) 7);
                        setPieceDeadlineCached(i, 0);
                        activeCount++;
                    } else if (i != lastFilePiece) {
                        setPiecePriorityCached(i, (byte) 0);
                    }
                }
            } else {
                // Seek (travado em 3 pecas exatas: rank 0 -> 1 -> 2) ou reproducao deslizante (8..10 pecas)
                for (int i = effectiveCursor; i <= windowEnd; i++) {
                    if (torrentHandle.havePiece(i)) continue;
                    if (activeCount == 0) {
                        setPiecePriorityCached(i, (byte) 7);
                        setPieceDeadlineCached(i, 0);
                    } else if (activeCount == 1) {
                        setPiecePriorityCached(i, (byte) 7);
                        setPieceDeadlineCached(i, inSeekWindow ? 80 : 60);
                    } else if (activeCount == 2) {
                        setPiecePriorityCached(i, inSeekWindow ? (byte) 6 : (byte) 7);
                        setPieceDeadlineCached(i, inSeekWindow ? 250 : 140);
                    } else if (activeCount == 3) {
                        setPiecePriorityCached(i, (byte) 6);
                        setPieceDeadlineCached(i, inSeekWindow ? 180 : 250);
                    } else if (activeCount == 4) {
                        setPiecePriorityCached(i, (byte) 6);
                        setPieceDeadlineCached(i, inSeekWindow ? 280 : 400);
                    } else if (activeCount == 5) {
                        setPiecePriorityCached(i, (byte) 5);
                        setPieceDeadlineCached(i, 600);
                    } else {
                        setPiecePriorityCached(i, (byte) 4);
                    }
                    highestActive = i;
                    activeCount++;
                }

                // Se toda a janela acabou (ex: pausado), abre +2 em prioridade 1 para manter seeds vivos
                if (activeCount == 0 && !inSeekWindow && windowEnd < lastFilePiece) {
                    int extraEnd = Math.min(lastFilePiece, windowEnd + 2);
                    for (int i = windowEnd + 1; i <= extraEnd; i++) {
                        if (!torrentHandle.havePiece(i)) {
                            setPiecePriorityCached(i, (byte) 1);
                            highestActive = i;
                        }
                    }
                }
            }

            lastAppliedCursor = effectiveCursor;
            lastAppliedOpenEnd = inStartupGate ? gateEnd : Math.max(windowEnd, highestActive);
            lastUnlockedState = (activeCount == 0);
            lastRefilledSeq = finishedPiecesSeq;
        }

        if (gateUnlockedMsg != null) {
            log(gateUnlockedMsg);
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
            checkDynamicConcurrency();

            long elapsed = System.currentTimeMillis() - startWait;
            if (elapsed >= BURST_WAIT_TRIGGER_MS && !notifiedBuffering) {
                notifiedBuffering = true;
                listener.onBufferState(true);
                if (playbackStarted && !seekBurstActive) {
                    setBandwidthMode(BandwidthMode.BOOST, "Stall playback na peca " + pieceIndex);
                } else {
                    setBandwidthMode(BandwidthMode.TURBO, "Stall na peca " + pieceIndex);
                }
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
     * Histerese estrita de velocidade:
     * - TURBO (MAX 3.0 MB/s): apenas inicio ou seek
     * - BOOST (MAX 2.0 MB/s): reproducao quando buffer < 5 pecas
     * - NORMAL (1.5 MB/s): reproducao estavel (5..11 pecas)
     * - BUFFER_OK (512 KB/s): buffer cheio (>= 12 pecas) mantendo seeds quentes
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
        long now = System.currentTimeMillis();
        boolean inSeekLockout = (seekBurstActive && now < seekBurstUntilMs) || (now < seekBoostUntilMs);

        if (!inSeekLockout && contiguous >= BUFFER_TARGET_PIECES) {
            if (bandwidthMode != BandwidthMode.BUFFER_OK) {
                setBandwidthMode(BandwidthMode.BUFFER_OK, "Buffer cheio (+" + contiguous + " pecas)");
            }
            return;
        }

        if (bandwidthMode == BandwidthMode.BUFFER_OK) {
            if (inSeekLockout) {
                setBandwidthMode(BandwidthMode.TURBO, "Retomando seek (+" + contiguous + ")");
            } else if (contiguous <= BUFFER_RESUME_PIECES) {
                setBandwidthMode(contiguous < BUFFER_BOOST_THRESHOLD ? BandwidthMode.BOOST : BandwidthMode.NORMAL,
                        "Retomando buffer (+" + contiguous + ")");
            }
            return;
        }

        if (bandwidthMode == BandwidthMode.TURBO) {
            long elapsed = now - lastBurstTimestampMs;
            if (!inSeekLockout && (playbackStarted || elapsed >= BURST_MIN_DURATION_MS)) {
                if (contiguous >= NORMAL_STABLE_PIECES) {
                    setBandwidthMode(BandwidthMode.NORMAL, "Buffer estavel (+" + contiguous + ")");
                } else {
                    setBandwidthMode(BandwidthMode.BOOST, "Limite playback (+" + contiguous + ")");
                }
            }
        } else if (bandwidthMode == BandwidthMode.BOOST) {
            if (inSeekLockout) {
                setBandwidthMode(BandwidthMode.TURBO, "Seek ativo");
            } else if (contiguous >= NORMAL_STABLE_PIECES) {
                setBandwidthMode(BandwidthMode.NORMAL, "Buffer estavel (+" + contiguous + ")");
            }
        } else if (bandwidthMode == BandwidthMode.NORMAL) {
            if (inSeekLockout) {
                setBandwidthMode(BandwidthMode.TURBO, "Seek ativo");
            } else if (contiguous < BUFFER_BOOST_THRESHOLD) {
                setBandwidthMode(BandwidthMode.BOOST, "Buffer baixo (+" + contiguous + ")");
            }
        }
    }

    private void checkDynamicConcurrency() {
        if (!active || !metadataReady) return;
        long now = System.currentTimeMillis();
        if (seekBurstActive && now < seekBurstUntilMs) {
            if (seekDynamicWindow < SEEK_MAX_PIECES
                    && (now - seekStartedAtMs) >= SEEK_EXPAND_AFTER_MS
                    && lastDownloadRateBps < SEEK_RATE_TARGET_BPS) {
                seekDynamicWindow = SEEK_MAX_PIECES;
                lastConcurrencyStepMs = now;
                applyWindow(playbackCursorPiece, false);
                log("Seek < 2.2 MB/s -> ampliando para " + seekDynamicWindow + " pecas (ate 3.0 MB/s)");
            }
            return;
        }
        if (startupGateActive && (now - lastConcurrencyStepMs) >= CONCURRENCY_STEP_MS) {
            if (bootConcurrency < STARTUP_GATE_PIECES && lastDownloadRateBps < BOOT_RATE_TARGET_BPS) {
                bootConcurrency = Math.min(STARTUP_GATE_PIECES, bootConcurrency + 2);
                lastConcurrencyStepMs = now;
                applyWindow(playbackCursorPiece, false);
            }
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
        } else if (targetMode == BandwidthMode.BOOST) {
            limit = BOOST_LIMIT_BYTES;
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

        if (changed && metadataReady && lastAppliedCursor >= 0) {
            applyWindow(playbackCursorPiece, false);
        }

        if (changed) {
            String label;
            if (targetMode == BandwidthMode.TURBO) {
                int w = (seekBurstActive && System.currentTimeMillis() < seekBurstUntilMs)
                        ? seekDynamicWindow : (startupGateActive ? bootConcurrency : TURBO_WINDOW_PIECES);
                label = "TURBO (ate 3.0 MB/s | " + w + " pecas)";
            } else if (targetMode == BandwidthMode.BOOST) {
                label = "BOOST (ate 2.0 MB/s | " + BOOST_WINDOW_PIECES + " pecas)";
            } else if (targetMode == BandwidthMode.BUFFER_OK) {
                label = "BUFFER OK (512 KB/s keep-alive)";
            } else {
                label = "NORMAL (1.5 MB/s | " + NORMAL_WINDOW_PIECES + " pecas)";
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
        checkDynamicConcurrency();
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
                return new StatsSnapshot(0, 0, 0, playbackCursorPiece, 0, 0, getActiveWindowSize(), playbackCursorPiece, numPieces, activeFileSize, bandwidthMode, active);
            }
            statusSnapshot = torrentHandle.status();
            rate = statusSnapshot.downloadPayloadRate();
            lastDownloadRateBps = rate;
            peers = statusSnapshot.numPeers();
            seeds = statusSnapshot.numSeeds();
            long now = System.currentTimeMillis();
            if (active && metadataReady && seeds < REANNOUNCE_MIN_SEEDS && (now - lastReannounceMs) >= REANNOUNCE_INTERVAL_MS) {
                torrentHandle.forceReannounce();
                lastReannounceMs = now;
                reannounced = true;
                reannounceSeeds = seeds;
            }
            contiguous = countContiguousAhead();
            int startForCount = startupGateActive ? firstFilePiece : playbackCursorPiece;
            int end = startupGateActive
                    ? Math.min(lastFilePiece, firstFilePiece + STARTUP_GATE_PIECES - 1)
                    : Math.min(lastFilePiece, lastAppliedOpenEnd >= playbackCursorPiece
                            ? lastAppliedOpenEnd
                            : playbackCursorPiece + getActiveWindowSize() - 1);
            windowTotal = Math.max(1, end - startForCount + 1);
            windowReady = countDoneInRangeLocked(startForCount, end);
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
        metadataAlertReceived = false;
        finishedPiecesQueue.clear();
        synchronized (pieceMonitor) {
            pieceMonitor.notifyAll();
        }
        synchronized (metadataMonitor) {
            metadataMonitor.notifyAll();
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
        startupGateActive = false;
        playbackStarted = false;
        bootConcurrency = BOOT_INITIAL_CONCURRENCY;
        seekBurstActive = false;
        seekStartedAtMs = 0L;
        seekBurstUntilMs = 0L;
        seekDynamicWindow = SEEK_BASE_PIECES;
        lastDownloadRateBps = 0;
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
