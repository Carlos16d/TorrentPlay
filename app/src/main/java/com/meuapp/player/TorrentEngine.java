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
import org.libtorrent4j.swig.torrent_handle_vector;

import java.io.File;

/**
 * Engine de streaming BitTorrent com:
 * 1) Janela deslizante de pecas (sliding window) que protege header/footer do video
 *    e atualiza o destino ANTES de desligar pecas antigas (nao mata conexoes).
 * 2) Controle adaptativo de banda estilo Stremio:
 *    - Modo NORMAL: limite de 2 MB/s (media 1-2 MB/s, economiza internet e evita aquecer).
 *    - Modo TURBO (burst): limite de 5 MB/s (3-5 MB/s) ao iniciar, dar seek ou travar buffer,
 *      voltando automaticamente para 2 MB/s assim que ha folga de buffer.
 * 3) Wakeup instantaneo via AlertListener (PIECE_FINISHED) sem polling lento.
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

    // Limites adaptativos estilo Stremio (bytes por segundo)
    public static final int NORMAL_LIMIT_BYTES = 2 * 1024 * 1024; // 2 MB/s (media 1-2 MB/s)
    public static final int BURST_LIMIT_BYTES = 5 * 1024 * 1024;  // 5 MB/s (pico 3-5 MB/s)
    private static final int UPLOAD_LIMIT_BYTES = 256 * 1024;     // upload leve para manter peers cooperando

    // Janela deslizante
    private static final int HEADER_PROTECT_PIECES = 3;
    private static final int FOOTER_PROTECT_PIECES = 3;
    private static final int WINDOW_AHEAD_PIECES = 20;
    private static final int BUFFER_AHEAD_TO_RELAX = 6;
    private static final long BURST_MIN_DURATION_MS = 5000L;
    private static final long BURST_WAIT_TRIGGER_MS = 1000L;

    private final File saveDir;
    private final EngineListener listener;

    private final Object torrentLock = new Object();
    private final Object pieceMonitor = new Object();

    private SessionManager session;
    private TorrentHandle torrentHandle;
    private Thread startThread;

    private volatile boolean active = false;
    private volatile boolean metadataReady = false;
    private volatile File videoFile = null;
    private volatile String videoFileName = "";
    private volatile int pieceLength = 0;
    private volatile int numPieces = 0;
    private volatile long activeFileOffset = 0;
    private volatile long activeFileSize = 0;
    private volatile int firstFilePiece = 0;
    private volatile int lastFilePiece = 0;
    private volatile int currentCursorPiece = -1;
    private volatile int lastAppliedWindowStart = -1;

    private volatile BandwidthMode bandwidthMode = BandwidthMode.TURBO;
    private volatile long lastBurstTimestampMs = 0L;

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
                            evaluateBandwidthMode();
                        }
                    }
                });
                sm.start();
                sm.uploadRateLimit(UPLOAD_LIMIT_BYTES);
                sm.downloadRateLimit(BURST_LIMIT_BYTES);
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
        activeFileOffset = 0;
        activeFileSize = 0;
        currentCursorPiece = -1;
        lastAppliedWindowStart = -1;
        setBandwidthMode(BandwidthMode.TURBO, "Inicio / carregamento inicial");

        startThread = new Thread(() -> runStartSequence(source), "torrent-start");
        startThread.start();
    }

    private void runStartSequence(String source) {
        try {
            // Aguarda sessao caso ainda esteja subindo
            int initWait = 0;
            while (session == null && active && initWait < 30) {
                Thread.sleep(200);
                initWait++;
            }
            if (session == null || !active) {
                listener.onError("Sessao libtorrent nao inicializou");
                return;
            }

            cleanOldFiles();

            log("Conectando ao tracker e DHT...");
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
            // Nao usar sequential_download aqui para evitar conflito com a janela deslizante manual
            p.setFlags(libtorrent.getAuto_managed());
            p.setMax_connections(100);
            p.setMax_uploads(16);
            p.setDownload_limit(BURST_LIMIT_BYTES);

            synchronized (torrentLock) {
                session.swig().async_add_torrent(p);
            }

            // Aguarda o handle aparecer na sessao
            TorrentHandle found = null;
            for (int i = 0; i < 40 && active; i++) {
                Thread.sleep(250);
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
            }

            // Aguarda metadados do magnet (ate 90s)
            TorrentInfo ti = null;
            for (int w = 0; w < 90 && active; w++) {
                synchronized (torrentLock) {
                    if (torrentHandle == null || !torrentHandle.isValid()) {
                        active = false;
                        return;
                    }
                    ti = torrentHandle.torrentFile();
                    if (ti != null) break;
                }
                if (w > 0 && w % 10 == 0) {
                    log("Aguardando metadados (" + w + "s)...");
                }
                Thread.sleep(1000);
            }

            if (ti == null || !active) {
                if (active) listener.onError("Tempo esgotado buscando metadados");
                active = false;
                return;
            }

            setupVideoFileAndBoundaries(ti);
            metadataReady = true;

            // Foca janela inicial e aguarda cabecalho + primeiras pecas
            focusWindow(firstFilePiece, true);

            int initialTarget = Math.min(lastFilePiece, firstFilePiece + 2);
            log("Preparando pecas iniciais (" + firstFilePiece + "-" + initialTarget + ")...");

            for (int pIdx = firstFilePiece; pIdx <= initialTarget && active; pIdx++) {
                boolean ok = waitForPiece(pIdx, 25000);
                if (!ok && active) {
                    log("Peca inicial " + pIdx + " ainda pendente, continuando...");
                }
            }

            // Localiza arquivo real no disco
            File targetFile = null;
            for (int i = 0; i < 40 && active; i++) {
                targetFile = resolveVideoFile(ti);
                if (targetFile != null && targetFile.exists() && targetFile.length() > 0) {
                    break;
                }
                Thread.sleep(300);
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

        // Calcula offset acumulado sem depender de fileOffset() especifico da versao SWIG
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

        synchronized (torrentLock) {
            if (torrentHandle == null || !torrentHandle.isValid()) return;

            // Baixa apenas o arquivo de video principal (ignora samples, legendas externas, extras)
            Priority[] prios = Priority.array(Priority.IGNORE, fileCount);
            prios[bestIdx] = Priority.DEFAULT;
            torrentHandle.prioritizeFiles(prios);

            // Protege cabecalho (header) e rodape (Cues MKV / moov MP4) para nunca quebrar seek/legendas
            int headerEnd = Math.min(lastFilePiece, firstFilePiece + HEADER_PROTECT_PIECES - 1);
            for (int i = firstFilePiece; i <= headerEnd; i++) {
                torrentHandle.swig().piece_priority_ex(i, (byte) 7);
                torrentHandle.swig().set_piece_deadline(i, 1500);
            }

            int footerStart = Math.max(firstFilePiece, lastFilePiece - FOOTER_PROTECT_PIECES + 1);
            for (int i = footerStart; i <= lastFilePiece; i++) {
                torrentHandle.swig().piece_priority_ex(i, (byte) 6);
                torrentHandle.swig().set_piece_deadline(i, 4000);
            }
        }

        log("Video: " + videoFileName + " | Pecas " + firstFilePiece + ".." + lastFilePiece);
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

    public int getPieceLength() {
        return pieceLength;
    }

    public String getVideoFileName() {
        return videoFileName;
    }

    public boolean isActive() {
        return active && metadataReady;
    }

    /**
     * Move a janela deslizante para a peca pedida pelo player/servidor HTTP.
     * Sempre ativa a NOVA janela antes de desligar pecas antigas para nao deixar
     * a fila vazia nem derrubar conexoes com os peers.
     */
    public void focusWindow(int targetPiece, boolean isJump) {
        if (!active || !metadataReady) return;
        int clampedTarget = Math.max(firstFilePiece, Math.min(lastFilePiece, targetPiece));
        currentCursorPiece = clampedTarget;

        if (!isJump && clampedTarget == lastAppliedWindowStart) {
            return;
        }

        if (isJump) {
            setBandwidthMode(BandwidthMode.TURBO, "Seek para peca " + clampedTarget);
        }

        synchronized (torrentLock) {
            if (torrentHandle == null || !torrentHandle.isValid()) return;

            int windowEnd = Math.min(lastFilePiece, clampedTarget + WINDOW_AHEAD_PIECES);

            // 1. PRIMEIRO: ativa a nova janela (ex: 355..375) com prioridades escalonadas
            for (int i = clampedTarget; i <= windowEnd; i++) {
                if (torrentHandle.havePiece(i)) continue;
                int dist = i - clampedTarget;
                if (dist == 0) {
                    torrentHandle.swig().piece_priority_ex(i, (byte) 7);
                    torrentHandle.swig().set_piece_deadline(i, 1000);
                } else if (dist <= 2) {
                    torrentHandle.swig().piece_priority_ex(i, (byte) 7);
                    torrentHandle.swig().set_piece_deadline(i, 2000);
                } else if (dist <= 6) {
                    torrentHandle.swig().piece_priority_ex(i, (byte) 6);
                    torrentHandle.swig().set_piece_deadline(i, 4000);
                } else {
                    torrentHandle.swig().piece_priority_ex(i, (byte) 5);
                }
            }

            // 2. DEPOIS: remove deadlines e zera pecas antigas/distantes (mantendo header e footer)
            int headerEnd = firstFilePiece + HEADER_PROTECT_PIECES - 1;
            int footerStart = lastFilePiece - FOOTER_PROTECT_PIECES + 1;

            for (int i = firstFilePiece; i <= lastFilePiece; i++) {
                boolean isHeader = i <= headerEnd;
                boolean isFooter = i >= footerStart;
                boolean inWindow = i >= clampedTarget && i <= windowEnd;

                if (!isHeader && !isFooter && !inWindow && !torrentHandle.havePiece(i)) {
                    torrentHandle.swig().reset_piece_deadline(i);
                    torrentHandle.swig().piece_priority_ex(i, (byte) 0);
                }
            }

            lastAppliedWindowStart = clampedTarget;
        }

        evaluateBandwidthMode();
    }

    /**
     * Bloqueia o servidor HTTP ate a peca existir de verdade no disco.
     * Se esperar mais de 1s, ativa modo TURBO (ate 5 MB/s) temporariamente.
     */
    public boolean waitForPiece(int pieceIndex, long timeoutMs) {
        long startWait = System.currentTimeMillis();
        long deadline = startWait + timeoutMs;
        boolean notifiedBuffering = false;

        synchronized (pieceMonitor) {
            while (active && System.currentTimeMillis() < deadline) {
                synchronized (torrentLock) {
                    if (torrentHandle == null || !torrentHandle.isValid()) {
                        if (notifiedBuffering) listener.onBufferState(false);
                        return false;
                    }
                    if (torrentHandle.havePiece(pieceIndex)) {
                        if (notifiedBuffering) listener.onBufferState(false);
                        return true;
                    }
                    torrentHandle.swig().piece_priority_ex(pieceIndex, (byte) 7);
                    torrentHandle.swig().set_piece_deadline(pieceIndex, 1000);
                }

                long elapsed = System.currentTimeMillis() - startWait;
                if (elapsed >= BURST_WAIT_TRIGGER_MS && !notifiedBuffering) {
                    notifiedBuffering = true;
                    listener.onBufferState(true);
                    setBandwidthMode(BandwidthMode.TURBO, "Buffer baixo na peca " + pieceIndex);
                }

                try {
                    pieceMonitor.wait(400);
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
     * Reduz automaticamente de 5 MB/s (TURBO) para 2 MB/s (NORMAL) quando o buffer
     * a frente do cursor esta saudavel e ja passou o tempo minimo de burst.
     */
    private void evaluateBandwidthMode() {
        if (!active || !metadataReady || bandwidthMode != BandwidthMode.TURBO) return;
        long elapsed = System.currentTimeMillis() - lastBurstTimestampMs;
        if (elapsed < BURST_MIN_DURATION_MS) return;

        int ahead = countBufferAheadPieces();
        if (ahead >= BUFFER_AHEAD_TO_RELAX) {
            setBandwidthMode(BandwidthMode.NORMAL, "Buffer estavel (" + ahead + " pecas a frente)");
        }
    }

    private void setBandwidthMode(BandwidthMode targetMode, String reason) {
        if (targetMode == BandwidthMode.TURBO) {
            lastBurstTimestampMs = System.currentTimeMillis();
        }
        boolean changed = (bandwidthMode != targetMode);
        bandwidthMode = targetMode;

        int limit = (targetMode == BandwidthMode.TURBO) ? BURST_LIMIT_BYTES : NORMAL_LIMIT_BYTES;
        synchronized (torrentLock) {
            if (session != null) {
                session.downloadRateLimit(limit);
            }
            if (torrentHandle != null && torrentHandle.isValid()) {
                torrentHandle.swig().set_download_limit(limit);
            }
        }

        if (changed) {
            String label = (targetMode == BandwidthMode.TURBO)
                    ? "Modo TURBO (ate 5 MB/s)"
                    : "Modo NORMAL (ate 2 MB/s)";
            log(label + " - " + reason);
        }
    }

    private int countBufferAheadPieces() {
        if (currentCursorPiece < 0) return 0;
        synchronized (torrentLock) {
            if (torrentHandle == null || !torrentHandle.isValid()) return 0;
            int count = 0;
            int maxCheck = Math.min(lastFilePiece, currentCursorPiece + WINDOW_AHEAD_PIECES);
            for (int i = currentCursorPiece; i <= maxCheck; i++) {
                if (torrentHandle.havePiece(i)) {
                    count++;
                } else {
                    break;
                }
            }
            return count;
        }
    }

    public StatsSnapshot getStats() {
        evaluateBandwidthMode();
        synchronized (torrentLock) {
            if (torrentHandle == null || !torrentHandle.isValid()) {
                return new StatsSnapshot(0, 0, 0, Math.max(0, currentCursorPiece), 0, numPieces, activeFileSize, bandwidthMode, active);
            }
            TorrentStatus status = torrentHandle.status();
            int rate = status.downloadPayloadRate();
            int peers = status.numPeers();
            int seeds = status.numSeeds();
            int ahead = countBufferAheadPieces();
            return new StatsSnapshot(
                    rate,
                    peers,
                    seeds,
                    Math.max(0, currentCursorPiece),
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
        }
        videoFile = null;
        currentCursorPiece = -1;
        lastAppliedWindowStart = -1;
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
