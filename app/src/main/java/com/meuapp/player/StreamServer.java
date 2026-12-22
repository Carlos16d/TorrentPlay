package com.meuapp.player;

import fi.iki.elonen.NanoHTTPD;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.RandomAccessFile;

/**
 * Servidor HTTP Range baseado em NanoHTTPD que distingue:
 * - Probes de rodape do MKV/MP4 (ex.: ler Cues no fim do arquivo): apenas da boost temporario
 *   sem sequestrar o cursor principal de reproducao nem zerar pecas em andamento.
 * - Fluxo principal / seek real: guia a janela deslizante e bloqueia ate a peca existir no disco.
 */
public class StreamServer extends NanoHTTPD {

    public static final int PORT = 8080;
    private static final long FOOTER_PROBE_THRESHOLD_BYTES = 4L * 1024L * 1024L;

    private final TorrentEngine engine;
    private volatile File videoFile;

    public StreamServer(TorrentEngine engine) {
        super("127.0.0.1", PORT);
        this.engine = engine;
    }

    public void setVideoFile(File file) {
        this.videoFile = file;
    }

    public String getStreamUrl() {
        return "http://127.0.0.1:" + PORT + "/video";
    }

    @Override
    public Response serve(IHTTPSession session) {
        if (!"/video".equals(session.getUri())) {
            return newFixedLengthResponse(Response.Status.NOT_FOUND, MIME_PLAINTEXT, "Not found");
        }

        File file = this.videoFile;
        long totalSize = engine.getActiveFileSize();
        if (file == null || !file.exists() || totalSize <= 0 || !engine.isActive()) {
            return newFixedLengthResponse(Response.Status.SERVICE_UNAVAILABLE, MIME_PLAINTEXT, "Video not ready");
        }

        String mimeType = resolveMimeType(engine.getVideoFileName());
        String rangeHeader = session.getHeaders().get("range");

        if (Method.HEAD.equals(session.getMethod())) {
            Response head = newFixedLengthResponse(Response.Status.OK, mimeType, "");
            head.addHeader("Accept-Ranges", "bytes");
            head.addHeader("Content-Length", String.valueOf(totalSize));
            return head;
        }

        long start = 0;
        long end = totalSize - 1;
        boolean hasRange = false;

        if (rangeHeader != null && rangeHeader.toLowerCase().startsWith("bytes=")) {
            hasRange = true;
            String spec = rangeHeader.substring(6).trim();
            int comma = spec.indexOf(',');
            if (comma > 0) spec = spec.substring(0, comma).trim();

            int dash = spec.indexOf('-');
            try {
                if (dash == 0) {
                    long suffix = Long.parseLong(spec.substring(1).trim());
                    start = Math.max(0, totalSize - suffix);
                } else if (dash > 0) {
                    start = Long.parseLong(spec.substring(0, dash).trim());
                    if (dash + 1 < spec.length()) {
                        end = Long.parseLong(spec.substring(dash + 1).trim());
                    }
                }
            } catch (NumberFormatException ignored) {
                start = 0;
                end = totalSize - 1;
            }
        }

        if (start < 0 || start >= totalSize) {
            Response r = newFixedLengthResponse(Response.Status.RANGE_NOT_SATISFIABLE, MIME_PLAINTEXT, "");
            r.addHeader("Content-Range", "bytes */" + totalSize);
            return r;
        }
        if (end >= totalSize) {
            end = totalSize - 1;
        }

        long contentLength = end - start + 1;
        boolean isFooterProbe = totalSize > (16L * 1024L * 1024L)
                && start >= (totalSize - FOOTER_PROBE_THRESHOLD_BYTES);

        int startPiece = engine.byteToPiece(start);
        int endPiece = engine.byteToPiece(end);

        boolean isHeaderProbe = engine.isHeaderProbeProtected()
                && startPiece == engine.getFirstFilePiece();
        boolean isProbe = isFooterProbe || isHeaderProbe;
        int streamId = -1;

        if (isProbe) {
            // Apenas garante cabecalho/rodape sem sequestrar o cursor principal
            engine.boostRange(startPiece, endPiece);
        } else {
            streamId = engine.nextMainStreamId();
            boolean isRealSeek = startPiece > engine.getFirstFilePiece() + 1
                    && Math.abs(startPiece - engine.getCurrentPiece()) > 5;
            engine.focusWindow(startPiece, isRealSeek);
        }

        try {
            InputStream stream = new PieceBackedInputStream(file, engine, start, contentLength, isProbe, streamId);
            Response.Status status = hasRange ? Response.Status.PARTIAL_CONTENT : Response.Status.OK;
            Response response = newFixedLengthResponse(status, mimeType, stream, contentLength);
            response.addHeader("Accept-Ranges", "bytes");
            response.addHeader("Content-Length", String.valueOf(contentLength));
            response.addHeader("Cache-Control", "no-store");
            if (hasRange) {
                response.addHeader("Content-Range", "bytes " + start + "-" + end + "/" + totalSize);
            }
            return response;
        } catch (IOException e) {
            return newFixedLengthResponse(Response.Status.INTERNAL_ERROR, MIME_PLAINTEXT, e.getMessage());
        }
    }

    private String resolveMimeType(String fileName) {
        if (fileName == null) return "video/x-matroska";
        String lower = fileName.toLowerCase();
        if (lower.endsWith(".mp4")) return "video/mp4";
        if (lower.endsWith(".webm")) return "video/webm";
        if (lower.endsWith(".avi")) return "video/x-msvideo";
        return "video/x-matroska";
    }

    private static class PieceBackedInputStream extends InputStream {
        private final Object rafLock = new Object();
        private final RandomAccessFile raf;
        private final TorrentEngine engine;
        private final boolean isProbe;
        private final int streamId;
        private long currentPos;
        private long remaining;
        private int lastPiece = -1;
        private volatile boolean closed = false;

        PieceBackedInputStream(File file, TorrentEngine engine, long start, long length, boolean isProbe, int streamId) throws IOException {
            this.raf = new RandomAccessFile(file, "r");
            this.engine = engine;
            this.currentPos = start;
            this.remaining = length;
            this.isProbe = isProbe;
            this.streamId = streamId;
        }

        @Override
        public int read() throws IOException {
            byte[] single = new byte[1];
            int n = read(single, 0, 1);
            return n <= 0 ? -1 : (single[0] & 0xFF);
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            if (closed || remaining <= 0 || !engine.isActive()) {
                return -1;
            }
            if (!isProbe && streamId >= 0 && streamId != engine.getActiveStreamId()) {
                return -1;
            }

            int piece = engine.byteToPiece(currentPos);
            if (piece != lastPiece) {
                if (isProbe) {
                    engine.boostRange(piece, piece + 1);
                } else {
                    if (streamId != engine.getActiveStreamId()) {
                        return -1;
                    }
                    boolean isJump = (lastPiece != -1 && Math.abs(piece - lastPiece) > 5);
                    engine.focusWindow(piece, isJump);
                }
                lastPiece = piece;
            }

            boolean ready = engine.waitForPiece(piece, 35000L, isProbe ? -1 : streamId);
            if (!ready || closed) {
                return -1;
            }
            if (!isProbe && streamId >= 0 && streamId != engine.getActiveStreamId()) {
                return -1;
            }

            long pieceEnd = engine.getPieceEndInFile(piece);
            long maxReadableInPiece = Math.max(1L, pieceEnd - currentPos);
            int toRead = (int) Math.min(len, Math.min(remaining, maxReadableInPiece));

            int read;
            synchronized (rafLock) {
                if (closed) return -1;
                raf.seek(currentPos);
                read = raf.read(b, off, toRead);
            }
            if (read <= 0) {
                return -1;
            }

            currentPos += read;
            remaining -= read;
            return read;
        }

        @Override
        public void close() throws IOException {
            synchronized (rafLock) {
                closed = true;
                try {
                    raf.close();
                } catch (IOException ignored) {
                }
            }
        }
    }
}
