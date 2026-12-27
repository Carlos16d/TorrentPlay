package com.meuapp.player;

import android.content.Intent;
import android.content.pm.ActivityInfo;
import android.net.Uri;
import android.os.Bundle;
import android.os.Handler;
import android.os.Looper;
import android.view.View;
import android.view.WindowManager;
import android.widget.Button;
import android.widget.EditText;
import android.widget.FrameLayout;
import android.widget.ImageButton;
import android.widget.LinearLayout;
import android.widget.ProgressBar;
import android.widget.ScrollView;
import android.widget.SeekBar;
import android.widget.TextView;

import androidx.appcompat.app.AppCompatActivity;

import org.videolan.libvlc.LibVLC;
import org.videolan.libvlc.Media;
import org.videolan.libvlc.MediaPlayer;
import org.videolan.libvlc.util.VLCVideoLayout;

import java.io.File;
import java.io.FileOutputStream;
import java.io.FileWriter;
import java.io.IOException;
import java.io.InputStream;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.text.SimpleDateFormat;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Date;
import java.util.Locale;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

public class MainActivity extends AppCompatActivity implements TorrentEngine.EngineListener {

    private static final int REQUEST_PICK_TORRENT = 100;
    private static final long AUTO_HIDE_CONTROLS_MS = 4000L;

    // Views
    private FrameLayout playerContainer;
    private FrameLayout logContainer;
    private VLCVideoLayout videoLayout;
    private View touchOverlay;
    private TextView timeText;
    private TextView statsText;
    private TextView logText;
    private ProgressBar bufferBar;
    private ProgressBar spinnerBar;
    private EditText magnetInput;
    private Button btnPlay;
    private Button btnTorrent;
    private Button btnStop;
    private Button btnWatch;
    private Button btnSkip20;
    private LinearLayout playerControls;
    private LinearLayout audioMenu;
    private LinearLayout subtitleMenu;
    private LinearLayout startScreen;
    private LinearLayout playerScreen;
    private ScrollView audioScroll;
    private ScrollView subtitleScroll;
    private ScrollView logScroll;
    private ImageButton btnPlayPause;
    private ImageButton btnSeekBack;
    private ImageButton btnSeekForward;
    private ImageButton btnAudio;
    private ImageButton btnSubtitle;
    private ImageButton btnFullscreen;
    private SeekBar seekBar;

    // Core
    private File saveDir;
    private TorrentEngine torrentEngine;
    private StreamServer streamServer;
    private LibVLC libVLC;
    private MediaPlayer vlcPlayer;
    private Handler handler;

    private volatile boolean playing = false;
    private volatile boolean videoReady = false;
    private volatile boolean isTracking = false;
    private volatile boolean isFullscreen = false;
    private volatile boolean controlsVisible = false;
    private volatile long videoDurationMs = 0L;
    private volatile boolean viewsAttached = false;
    private volatile long pendingSeekDisplayMs = -1L;
    private volatile long pendingSeekExpiresAt = 0L;
    private volatile long startRequestedAtMs = 0L;
    private volatile long mediaOpenAtMs = 0L;
    private volatile long seekRequestedAtMs = 0L;
    private volatile long seekTargetMs = 0L;
    private volatile boolean waitingFirstFrame = false;
    private volatile boolean waitingSeekFrame = false;
    private long bufferedEndTimeMs = 0L;

    private final ExecutorService seekExecutor = Executors.newSingleThreadExecutor();
    private final AtomicInteger seekGeneration = new AtomicInteger(0);

    private final SimpleDateFormat timeFormat = new SimpleDateFormat("HH:mm:ss", Locale.getDefault());
    private static final int MAX_LOG_LINES = 60;
    private static final long LOG_REFRESH_MIN_INTERVAL_MS = 700L;
    private final ArrayDeque<String> logLines = new ArrayDeque<>();
    private volatile boolean logRefreshPending = false;
    private volatile long lastLogRefreshMs = 0L;
    private final Runnable flushLogUiTask = () -> {
        logRefreshPending = false;
        lastLogRefreshMs = System.currentTimeMillis();
        if (logText == null || logContainer == null || logContainer.getVisibility() != View.VISIBLE) {
            return;
        }
        final String snapshot;
        synchronized (logLines) {
            StringBuilder sb = new StringBuilder();
            for (String item : logLines) {
                if (sb.length() > 0) sb.append('\n');
                sb.append(item);
            }
            snapshot = sb.toString();
        }
        logText.setText(snapshot);
        if (logScroll != null) {
            logScroll.post(() -> logScroll.fullScroll(View.FOCUS_DOWN));
        }
    };

    private final Runnable hideControlsTask = () -> {
        if (playing && controlsVisible && audioScroll.getVisibility() != View.VISIBLE && subtitleScroll.getVisibility() != View.VISIBLE) {
            playerControls.setVisibility(View.GONE);
            btnSkip20.setVisibility(View.GONE);
            controlsVisible = false;
        }
    };

    private final Runnable uiTicker = new Runnable() {
        @Override
        public void run() {
            updateStatsUi();
            if (vlcPlayer != null && playing) {
                long time = vlcPlayer.getTime();
                long length = vlcPlayer.getLength();
                if (length > 0) {
                    videoDurationMs = length;
                    boolean showPending = pendingSeekDisplayMs >= 0 && System.currentTimeMillis() < pendingSeekExpiresAt && time < 1500L;
                    long displayTime = showPending ? pendingSeekDisplayMs : time;
                    if (!showPending) {
                        pendingSeekDisplayMs = -1L;
                    }
                    timeText.setText(formatDuration(displayTime) + " / " + formatDuration(length));
                    if (!isTracking) {
                        seekBar.setProgress((int) Math.min(1000, Math.max(0, (displayTime * 1000L) / length)));
                    }
                }
                btnPlayPause.setImageResource(
                        vlcPlayer.isPlaying() ? R.drawable.ic_pause : R.drawable.ic_play
                );
            }
            handler.postDelayed(this, 1000L);
        }
    };

    @Override
    protected void onCreate(Bundle savedInstanceState) {
        super.onCreate(savedInstanceState);
        setContentView(R.layout.activity_main);

        bindViews();

        saveDir = new File(getExternalFilesDir(null), "torrents");
        //noinspection ResultOfMethodCallIgnored
        saveDir.mkdirs();
        handler = new Handler(Looper.getMainLooper());

        installCrashLogger();
        initVlc();
        initTorrentCore();
        bindListeners();
        handleIncomingIntent(getIntent());

        handler.postDelayed(uiTicker, 1000L);
        log("v1.22 pronto (Gate 20 pecas 90% | Seek 3->5 | Turbo 3.0 / Playback 1.5-2.0 | Zero spinner no video)");
        reportPreviousCrashIfAny();
    }

    private void installCrashLogger() {
        final Thread.UncaughtExceptionHandler defaultHandler = Thread.getDefaultUncaughtExceptionHandler();
        final File crashFile = new File(getExternalFilesDir(null), "last_crash.txt");
        Thread.setDefaultUncaughtExceptionHandler((thread, throwable) -> {
            try (FileWriter fw = new FileWriter(crashFile, false)) {
                StringWriter sw = new StringWriter();
                throwable.printStackTrace(new PrintWriter(sw));
                fw.write(sw.toString());
            } catch (Exception ignored) {
            }
            if (defaultHandler != null) {
                defaultHandler.uncaughtException(thread, throwable);
            }
        });
    }

    private void reportPreviousCrashIfAny() {
        File crashFile = new File(getExternalFilesDir(null), "last_crash.txt");
        if (!crashFile.exists()) return;
        try {
            byte[] buf = new byte[(int) Math.min(crashFile.length(), 400)];
            try (InputStream in = new java.io.FileInputStream(crashFile)) {
                int n = in.read(buf);
                if (n > 0) {
                    String snippet = new String(buf, 0, n).replace("\n", " | ");
                    log("Ultimo erro salvo: " + snippet);
                }
            }
        } catch (Exception ignored) {
        }
        //noinspection ResultOfMethodCallIgnored
        crashFile.delete();
    }

    @Override
    protected void onNewIntent(Intent intent) {
        super.onNewIntent(intent);
        setIntent(intent);
        handleIncomingIntent(intent);
    }

    private void handleIncomingIntent(Intent intent) {
        if (intent == null || intent.getData() == null) return;
        String uriStr = intent.getData().toString();
        if (uriStr.startsWith("magnet:")) {
            magnetInput.setText(uriStr);
            startSource(uriStr);
        }
    }

    private void bindViews() {
        playerContainer = findViewById(R.id.player_container);
        logContainer = findViewById(R.id.log_container);
        videoLayout = findViewById(R.id.video_layout);
        touchOverlay = findViewById(R.id.touch_overlay);
        timeText = findViewById(R.id.time_text);
        statsText = findViewById(R.id.stats_text);
        logText = findViewById(R.id.log_text);
        bufferBar = findViewById(R.id.buffer_bar);
        spinnerBar = findViewById(R.id.spinner_bar);
        magnetInput = findViewById(R.id.magnet_input);
        btnPlay = findViewById(R.id.btn_play);
        btnTorrent = findViewById(R.id.btn_torrent);
        btnStop = findViewById(R.id.btn_stop);
        btnWatch = findViewById(R.id.btn_watch);
        btnSkip20 = findViewById(R.id.btn_skip_20);
        playerControls = findViewById(R.id.player_controls);
        btnPlayPause = findViewById(R.id.btn_play_pause);
        btnSeekBack = findViewById(R.id.btn_seek_back);
        btnSeekForward = findViewById(R.id.btn_seek_forward);
        btnAudio = findViewById(R.id.btn_audio);
        btnSubtitle = findViewById(R.id.btn_subtitle);
        btnFullscreen = findViewById(R.id.btn_fullscreen);
        seekBar = findViewById(R.id.seek_bar);
        audioScroll = findViewById(R.id.audio_scroll);
        subtitleScroll = findViewById(R.id.subtitle_scroll);
        audioMenu = findViewById(R.id.audio_menu);
        subtitleMenu = findViewById(R.id.subtitle_menu);
        startScreen = findViewById(R.id.start_screen);
        playerScreen = findViewById(R.id.player_screen);
        logScroll = findViewById(R.id.log_scroll);
    }

    private void initVlc() {
        ArrayList<String> options = new ArrayList<>();
        options.add("--network-caching=400");
        options.add("--file-caching=200");
        options.add("--live-caching=300");
        options.add("--prefetch-buffer-size=2048");
        options.add("--prefetch-read-size=65536");
        options.add("--drop-late-frames");

        libVLC = new LibVLC(this, options);
        vlcPlayer = new MediaPlayer(libVLC);

        vlcPlayer.setEventListener(event -> {
            if (event.type == MediaPlayer.Event.Playing) {
                handler.post(() -> {
                    getWindow().addFlags(WindowManager.LayoutParams.FLAG_KEEP_SCREEN_ON);
                    if (!waitingFirstFrame && !waitingSeekFrame) {
                        spinnerBar.setVisibility(View.GONE);
                    }
                });
            } else if (event.type == MediaPlayer.Event.TimeChanged) {
                final long t = event.getTimeChanged();
                if (waitingFirstFrame && t > 0L) {
                    waitingFirstFrame = false;
                    if (torrentEngine != null) torrentEngine.onPlaybackStarted();
                    final float fromOpen = (System.currentTimeMillis() - mediaOpenAtMs) / 1000f;
                    final float fromStart = startRequestedAtMs > 0L
                            ? (System.currentTimeMillis() - startRequestedAtMs) / 1000f
                            : fromOpen;
                    handler.post(() -> {
                        spinnerBar.setVisibility(View.GONE);
                        log(String.format(Locale.getDefault(),
                                "Reproduzindo! (%.1fs player | %.1fs total)", fromOpen, fromStart));
                    });
                } else if (waitingSeekFrame && t > 0L && Math.abs(t - seekTargetMs) <= 25000L) {
                    waitingSeekFrame = false;
                    if (torrentEngine != null) torrentEngine.onSeekCompleted();
                    final float seekSec = (System.currentTimeMillis() - seekRequestedAtMs) / 1000f;
                    handler.post(() -> {
                        spinnerBar.setVisibility(View.GONE);
                        log(String.format(Locale.getDefault(),
                                "Seek pronto em %.1fs -> %s", seekSec, formatDuration(t)));
                    });
                } else if (t > 0L && !waitingFirstFrame && !waitingSeekFrame) {
                    // Garante que o spinner nunca fique preso sobre o video ja reproduzindo!
                    handler.post(() -> {
                        if (spinnerBar.getVisibility() == View.VISIBLE) {
                            spinnerBar.setVisibility(View.GONE);
                        }
                    });
                }
            } else if (event.type == MediaPlayer.Event.Buffering) {
                final float pct = event.getBuffering();
                handler.post(() -> {
                    // Spinner central APENAS antes do primeiro frame ou durante seek!
                    // Nunca interrompe visualmente o video que ja esta reproduzindo.
                    if (waitingFirstFrame || waitingSeekFrame) {
                        spinnerBar.setVisibility(pct < 90f ? View.VISIBLE : View.GONE);
                    } else if (spinnerBar.getVisibility() == View.VISIBLE) {
                        spinnerBar.setVisibility(View.GONE);
                    }
                });
            } else if (event.type == MediaPlayer.Event.Paused || event.type == MediaPlayer.Event.Stopped || event.type == MediaPlayer.Event.EndReached) {
                handler.post(() -> getWindow().clearFlags(WindowManager.LayoutParams.FLAG_KEEP_SCREEN_ON));
            } else if (event.type == MediaPlayer.Event.EncounteredError) {
                handler.post(() -> {
                    waitingFirstFrame = false;
                    waitingSeekFrame = false;
                    spinnerBar.setVisibility(View.GONE);
                    log("Erro de reproducao no LibVLC");
                });
            }
        });
    }

    private void initTorrentCore() {
        torrentEngine = new TorrentEngine(saveDir, this);
        torrentEngine.initAsync();

        streamServer = new StreamServer(torrentEngine);
        try {
            streamServer.start(65000, false);
        } catch (IOException e) {
            log("Erro ao iniciar servidor HTTP local: " + e.getMessage());
        }
    }

    private void bindListeners() {
        btnPlay.setOnClickListener(v -> {
            String magnet = magnetInput.getText().toString().trim();
            if (magnet.startsWith("magnet:")) {
                startSource(magnet);
            } else {
                log("Cole um magnet link valido comecando com magnet:");
                startScreen.setVisibility(View.GONE);
                playerScreen.setVisibility(View.VISIBLE);
            }
        });

        btnTorrent.setOnClickListener(v -> {
            Intent intent = new Intent(Intent.ACTION_OPEN_DOCUMENT);
            intent.addCategory(Intent.CATEGORY_OPENABLE);
            intent.setType("*/*");
            startActivityForResult(intent, REQUEST_PICK_TORRENT);
        });

        btnStop.setOnClickListener(v -> stopAll());
        btnWatch.setOnClickListener(v -> watch());

        touchOverlay.setOnClickListener(v -> {
            if (!playing) return;
            if (audioScroll.getVisibility() == View.VISIBLE || subtitleScroll.getVisibility() == View.VISIBLE) {
                audioScroll.setVisibility(View.GONE);
                subtitleScroll.setVisibility(View.GONE);
                return;
            }
            toggleControlsVisibility();
        });

        btnPlayPause.setOnClickListener(v -> {
            if (vlcPlayer == null) return;
            if (vlcPlayer.isPlaying()) {
                vlcPlayer.pause();
            } else {
                vlcPlayer.play();
            }
            scheduleHideControls();
        });

        btnSeekBack.setOnClickListener(v -> {
            seekRelative(-10000L);
            scheduleHideControls();
        });

        btnSeekForward.setOnClickListener(v -> {
            seekRelative(10000L);
            scheduleHideControls();
        });

        btnSkip20.setOnClickListener(v -> {
            seekToTimeMs(20L * 60L * 1000L);
            scheduleHideControls();
        });

        btnAudio.setOnClickListener(v -> toggleAudioMenu());
        btnSubtitle.setOnClickListener(v -> toggleSubtitleMenu());
        btnFullscreen.setOnClickListener(v -> toggleFullscreen());

        seekBar.setOnSeekBarChangeListener(new SeekBar.OnSeekBarChangeListener() {
            private int targetPercent = 0;

            @Override
            public void onProgressChanged(SeekBar s, int progress, boolean fromUser) {
                if (fromUser) {
                    targetPercent = progress;
                    if (videoDurationMs > 0) {
                        timeText.setText(formatDuration((videoDurationMs * progress) / 1000L) + " / " + formatDuration(videoDurationMs));
                    }
                }
            }

            @Override
            public void onStartTrackingTouch(SeekBar s) {
                isTracking = true;
                handler.removeCallbacks(hideControlsTask);
            }

            @Override
            public void onStopTrackingTouch(SeekBar s) {
                isTracking = false;
                if (vlcPlayer != null && videoDurationMs > 0) {
                    seekToTimeMs((videoDurationMs * targetPercent) / 1000L);
                }
                scheduleHideControls();
            }
        });
    }

    private void startSource(String source) {
        stopPlaybackOnly();
        videoReady = false;
        videoDurationMs = 0L;
        startRequestedAtMs = System.currentTimeMillis();
        mediaOpenAtMs = 0L;
        waitingFirstFrame = false;
        waitingSeekFrame = false;
        bufferedEndTimeMs = 0L;

        startScreen.setVisibility(View.GONE);
        playerScreen.setVisibility(View.VISIBLE);
        bufferBar.setVisibility(View.VISIBLE);
        spinnerBar.setVisibility(View.VISIBLE);
        btnWatch.setVisibility(View.GONE);
        btnSkip20.setVisibility(View.GONE);
        playerControls.setVisibility(View.GONE);
        statsText.setText("Conectando...");

        torrentEngine.start(source);
    }

    private void watch() {
        if (!videoReady || vlcPlayer == null || playing) {
            return;
        }
        playing = true;
        mediaOpenAtMs = System.currentTimeMillis();
        waitingFirstFrame = true;
        waitingSeekFrame = false;
        btnWatch.setVisibility(View.GONE);
        playerControls.setVisibility(View.VISIBLE);
        btnSkip20.setVisibility(View.VISIBLE);
        controlsVisible = true;
        spinnerBar.setVisibility(View.VISIBLE);

        attachVideoViews();
        playMediaFromMs(0L);

        float prepSec = startRequestedAtMs > 0L ? (mediaOpenAtMs - startRequestedAtMs) / 1000f : 0f;
        log(String.format(Locale.getDefault(), "Abrindo player (prep: %.1fs)...", prepSec));
        scheduleHideControls();
    }

    private void playMediaFromMs(long startMs) {
        if (vlcPlayer == null || libVLC == null) return;
        Media media = new Media(libVLC, Uri.parse(streamServer.getStreamUrl()));
        media.setHWDecoderEnabled(true, false);
        media.addOption(":network-caching=400");
        media.addOption(":file-caching=200");
        media.addOption(":prefetch-buffer-size=2048");
        media.addOption(":prefetch-read-size=65536");
        media.addOption(":drop-late-frames");
        if (startMs > 500L) {
            media.addOption(String.format(Locale.US, ":start-time=%.1f", startMs / 1000.0));
        }
        vlcPlayer.setMedia(media);
        media.release();
        vlcPlayer.play();
    }

    private void attachVideoViews() {
        if (vlcPlayer == null || viewsAttached) return;
        try {
            vlcPlayer.attachViews(videoLayout, null, true, false);
            viewsAttached = true;
        } catch (Exception e) {
            log("Erro ao anexar player: " + e.getMessage());
        }
    }

    private void detachVideoViews() {
        if (vlcPlayer == null || !viewsAttached) return;
        try {
            vlcPlayer.detachViews();
        } catch (Exception ignored) {
        }
        viewsAttached = false;
    }

    private void seekRelative(long deltaMs) {
        if (vlcPlayer == null || videoDurationMs <= 0) return;
        long target = Math.max(0L, Math.min(videoDurationMs, vlcPlayer.getTime() + deltaMs));
        seekToTimeMs(target);
    }

    private void seekToTimeMs(long targetMs) {
        if (vlcPlayer == null || videoDurationMs <= 0 || !playing) return;
        final long clampedMs = Math.max(0L, Math.min(videoDurationMs, targetMs));
        final long currentMs = Math.max(0L, vlcPlayer.getTime());
        final boolean isFarSeek = Math.abs(clampedMs - currentMs) > 30000L;
        final int gen = seekGeneration.incrementAndGet();

        pendingSeekDisplayMs = clampedMs;
        pendingSeekExpiresAt = System.currentTimeMillis() + 15000L;
        seekRequestedAtMs = System.currentTimeMillis();
        seekTargetMs = clampedMs;
        waitingFirstFrame = false;
        waitingSeekFrame = true;
        if (isFarSeek || clampedMs > bufferedEndTimeMs) {
            bufferedEndTimeMs = clampedMs;
        }
        timeText.setText(formatDuration(clampedMs) + " / " + formatDuration(videoDurationMs));
        int targetProgress = (int) Math.min(1000, Math.max(0, (clampedMs * 1000L) / videoDurationMs));
        seekBar.setProgress(targetProgress);
        int secProgress = (int) Math.min(1000, Math.max(targetProgress, (bufferedEndTimeMs * 1000L) / videoDurationMs));
        seekBar.setSecondaryProgress(secProgress);
        spinnerBar.setVisibility(View.VISIBLE);

        // Para saltos curtos (<=30s), usa setTime direto (pecas ja estao no buffer)
        if (!isFarSeek) {
            try {
                vlcPlayer.setTime(clampedMs);
            } catch (Exception e) {
                waitingSeekFrame = false;
                log("Erro no seek curto: " + e.getMessage());
            }
            return;
        }

        // Saltos longos (>30s): NAO adivinha peca por regra de tres (VBR erra ate 50+ pecas!).
        // Como a peca 0 e a ultima (Cues MKV) ja estao no disco, reinicia o Media com :start-time
        // IMEDIATAMENTE: o LibVLC pede a peca exata do keyframe e o Turbo baixa na hora!
        // Cancela a leitura HTTP antiga imediatamente na thread atual (zero atraso!)
        torrentEngine.nextMainStreamId();

        seekExecutor.execute(() -> {
            if (gen != seekGeneration.get() || !playing) return;
            torrentEngine.beginFastSeek();
            log("Seek -> " + formatDuration(clampedMs) + " (buscando keyframe...)");

            handler.postAtFrontOfQueue(() -> {
                if (gen != seekGeneration.get() || !playing || vlcPlayer == null) return;
                try {
                    vlcPlayer.stop();
                    playMediaFromMs(clampedMs);
                } catch (Exception e) {
                    spinnerBar.setVisibility(View.GONE);
                    log("Erro ao avancar video: " + e.getMessage());
                }
            });
        });
    }

    private void stopPlaybackOnly() {
        playing = false;
        seekGeneration.incrementAndGet();
        handler.removeCallbacks(hideControlsTask);
        getWindow().clearFlags(WindowManager.LayoutParams.FLAG_KEEP_SCREEN_ON);
        if (vlcPlayer != null) {
            try {
                vlcPlayer.stop();
            } catch (Exception ignored) {
            }
        }
        detachVideoViews();
    }

    private void stopAll() {
        if (isFullscreen) {
            toggleFullscreen();
        }
        stopPlaybackOnly();
        torrentEngine.stop();
        streamServer.setVideoFile(null);
        videoReady = false;

        audioScroll.setVisibility(View.GONE);
        subtitleScroll.setVisibility(View.GONE);
        playerControls.setVisibility(View.GONE);
        btnWatch.setVisibility(View.GONE);
        btnSkip20.setVisibility(View.GONE);
        bufferBar.setVisibility(View.GONE);
        spinnerBar.setVisibility(View.GONE);
        statsText.setText("Parado");
        playerScreen.setVisibility(View.GONE);
        startScreen.setVisibility(View.VISIBLE);

        log("Parado");
    }

    private void toggleControlsVisibility() {
        controlsVisible = !controlsVisible;
        playerControls.setVisibility(controlsVisible ? View.VISIBLE : View.GONE);
        btnSkip20.setVisibility(controlsVisible ? View.VISIBLE : View.GONE);
        if (controlsVisible) {
            scheduleHideControls();
        } else {
            handler.removeCallbacks(hideControlsTask);
        }
    }

    private void scheduleHideControls() {
        handler.removeCallbacks(hideControlsTask);
        handler.postDelayed(hideControlsTask, AUTO_HIDE_CONTROLS_MS);
    }

    private void toggleFullscreen() {
        isFullscreen = !isFullscreen;
        if (isFullscreen) {
            setRequestedOrientation(ActivityInfo.SCREEN_ORIENTATION_SENSOR_LANDSCAPE);
            logContainer.setVisibility(View.GONE);
            LinearLayout.LayoutParams params = (LinearLayout.LayoutParams) playerContainer.getLayoutParams();
            params.weight = 1.0f;
            params.setMargins(0, 0, 0, 0);
            playerContainer.setLayoutParams(params);
            getWindow().addFlags(WindowManager.LayoutParams.FLAG_FULLSCREEN);
        } else {
            setRequestedOrientation(ActivityInfo.SCREEN_ORIENTATION_UNSPECIFIED);
            logContainer.setVisibility(View.VISIBLE);
            refreshLogView();
            LinearLayout.LayoutParams params = (LinearLayout.LayoutParams) playerContainer.getLayoutParams();
            params.weight = 0.40f;
            int marginPx = (int) (12 * getResources().getDisplayMetrics().density);
            params.setMargins(marginPx, marginPx, marginPx, marginPx);
            playerContainer.setLayoutParams(params);
            getWindow().clearFlags(WindowManager.LayoutParams.FLAG_FULLSCREEN);
        }
    }

    private void toggleAudioMenu() {
        if (vlcPlayer == null) return;
        MediaPlayer.TrackDescription[] tracks = vlcPlayer.getAudioTracks();
        int current = vlcPlayer.getAudioTrack();
        audioMenu.removeAllViews();

        if (tracks != null) {
            for (MediaPlayer.TrackDescription tr : tracks) {
                if (tr.id < 0) continue;
                TextView item = createMenuItem(tr.name + (tr.id == current ? " ✓" : ""), tr.id == current);
                final int trackId = tr.id;
                item.setOnClickListener(v -> {
                    vlcPlayer.setAudioTrack(trackId);
                    audioScroll.setVisibility(View.GONE);
                    scheduleHideControls();
                });
                audioMenu.addView(item);
            }
        }

        if (audioMenu.getChildCount() == 0) {
            audioMenu.addView(createMenuItem("Nenhuma faixa adicional", false));
        }

        boolean show = audioScroll.getVisibility() != View.VISIBLE;
        audioScroll.setVisibility(show ? View.VISIBLE : View.GONE);
        subtitleScroll.setVisibility(View.GONE);
        if (show) handler.removeCallbacks(hideControlsTask);
    }

    private void toggleSubtitleMenu() {
        if (vlcPlayer == null) return;
        MediaPlayer.TrackDescription[] tracks = vlcPlayer.getSpuTracks();
        int current = vlcPlayer.getSpuTrack();
        subtitleMenu.removeAllViews();

        TextView off = createMenuItem("Desligado" + (current == -1 ? " ✓" : ""), current == -1);
        off.setOnClickListener(v -> {
            vlcPlayer.setSpuTrack(-1);
            subtitleScroll.setVisibility(View.GONE);
            scheduleHideControls();
        });
        subtitleMenu.addView(off);

        if (tracks != null) {
            for (MediaPlayer.TrackDescription tr : tracks) {
                if (tr.id < 0) continue;
                TextView item = createMenuItem(tr.name + (tr.id == current ? " ✓" : ""), tr.id == current);
                final int trackId = tr.id;
                item.setOnClickListener(v -> {
                    vlcPlayer.setSpuTrack(trackId);
                    subtitleScroll.setVisibility(View.GONE);
                    scheduleHideControls();
                });
                subtitleMenu.addView(item);
            }
        }

        boolean show = subtitleScroll.getVisibility() != View.VISIBLE;
        subtitleScroll.setVisibility(show ? View.VISIBLE : View.GONE);
        audioScroll.setVisibility(View.GONE);
        if (show) handler.removeCallbacks(hideControlsTask);
    }

    private TextView createMenuItem(String label, boolean active) {
        TextView tv = new TextView(this);
        tv.setText(label);
        tv.setTextColor(active ? 0xFF6C5CE7 : 0xFF334455);
        tv.setTextSize(13f);
        int padH = (int) (12 * getResources().getDisplayMetrics().density);
        int padV = (int) (10 * getResources().getDisplayMetrics().density);
        tv.setPadding(padH, padV, padH, padV);
        return tv;
    }

    private void updateStatsUi() {
        if (torrentEngine == null || !torrentEngine.isActive()) return;
        TorrentEngine.StatsSnapshot s = torrentEngine.getStats();
        float mbPerSec = s.downloadRateBps / 1048576f;
        String modeLabel;
        if (s.mode == TorrentEngine.BandwidthMode.TURBO) {
            modeLabel = "Turbo";
        } else if (s.mode == TorrentEngine.BandwidthMode.BOOST) {
            modeLabel = "Boost";
        } else if (s.mode == TorrentEngine.BandwidthMode.BUFFER_OK) {
            modeLabel = "Buffer OK";
        } else {
            modeLabel = "Normal";
        }
        String bufLabel;
        if (s.bufferAheadPieces > 0) {
            int endPiece = Math.min(s.numPieces - 1, s.currentPiece + s.bufferAheadPieces - 1);
            bufLabel = String.format(Locale.getDefault(), "+%d: %d..%d", s.bufferAheadPieces, s.currentPiece, endPiece);
        } else if (s.windowReadyPieces > 0) {
            bufLabel = String.format(Locale.getDefault(), "+0 | jan %d/%d", s.windowReadyPieces, s.windowTotalPieces);
        } else {
            bufLabel = "+0";
        }
        statsText.setText(String.format(
                Locale.getDefault(),
                "%.2f MB/s · %s · %d peers (%d seeds) · Peca %d/%d (%s)",
                mbPerSec,
                modeLabel,
                s.numPeers,
                s.numSeeds,
                s.currentPiece,
                s.numPieces,
                bufLabel
        ));

        // Barra de buffer monotonica estilo YouTube (video.buffered.end):
        // avanca sempre que novas pecas contiguas chegam e NUNCA pula pra baixo/pra cima!
        if (seekBar != null && !isTracking && videoDurationMs > 0L && s.numPieces > 1) {
            int cur = seekBar.getProgress();
            long displayTimeMs = (pendingSeekDisplayMs >= 0L && System.currentTimeMillis() < pendingSeekExpiresAt)
                    ? pendingSeekDisplayMs
                    : (vlcPlayer != null && playing ? Math.max(0L, vlcPlayer.getTime()) : 0L);
            if (!waitingSeekFrame) {
                double msPerPiece = videoDurationMs / (double) Math.max(1, s.numPieces);
                long candidateEndMs = displayTimeMs + Math.round(s.bufferAheadPieces * msPerPiece);
                bufferedEndTimeMs = Math.max(bufferedEndTimeMs, Math.min(videoDurationMs, candidateEndMs));
            }
            bufferedEndTimeMs = Math.max(bufferedEndTimeMs, displayTimeMs);
            int secProgress = (int) Math.min(1000, Math.max(cur, (bufferedEndTimeMs * 1000L) / videoDurationMs));
            seekBar.setSecondaryProgress(secProgress);
        }
    }

    private String formatDuration(long ms) {
        if (ms <= 0) return "0:00";
        long totalSec = ms / 1000L;
        long min = totalSec / 60L;
        long sec = totalSec % 60L;
        return min + ":" + String.format(Locale.getDefault(), "%02d", sec);
    }

    private void log(String message) {
        final String line = "[" + timeFormat.format(new Date()) + "] " + message;
        synchronized (logLines) {
            logLines.addLast(line);
            while (logLines.size() > MAX_LOG_LINES) {
                logLines.removeFirst();
            }
        }
        refreshLogView();
    }

    private void refreshLogView() {
        if (handler == null) return;
        if (logContainer != null && logContainer.getVisibility() != View.VISIBLE) {
            return;
        }
        if (logRefreshPending) return;
        long sinceLast = System.currentTimeMillis() - lastLogRefreshMs;
        long delay = sinceLast >= LOG_REFRESH_MIN_INTERVAL_MS ? 0L : (LOG_REFRESH_MIN_INTERVAL_MS - sinceLast);
        logRefreshPending = true;
        handler.postDelayed(flushLogUiTask, delay);
    }

    // ==================== EngineListener ====================

    @Override
    public void onLog(String message) {
        log(message);
    }

    @Override
    public void onReady(File videoFile, long fileSize, int numPieces, String fileName) {
        streamServer.setVideoFile(videoFile);
        videoReady = true;
        handler.post(() -> {
            bufferBar.setVisibility(View.GONE);
            // Inicia reproducao imediatamente assim que a peca 0 fica pronta (estilo Stremio)
            watch();
        });
    }

    @Override
    public void onError(String message) {
        log("ERRO: " + message);
        handler.post(() -> {
            bufferBar.setVisibility(View.GONE);
            spinnerBar.setVisibility(View.GONE);
            statsText.setText("Erro");
        });
    }

    @Override
    public void onBufferState(boolean buffering) {
        handler.post(() -> {
            // Durante a reproducao, espera de prefetch so acende a barra fina no topo (bufferBar),
            // nunca o spinner central em cima do video que ja esta tocando!
            if (waitingFirstFrame || waitingSeekFrame || !playing) {
                spinnerBar.setVisibility(buffering ? View.VISIBLE : View.GONE);
            }
            bufferBar.setVisibility(buffering ? View.VISIBLE : View.GONE);
        });
    }

    @Override
    protected void onActivityResult(int requestCode, int resultCode, Intent data) {
        super.onActivityResult(requestCode, resultCode, data);
        if (requestCode == REQUEST_PICK_TORRENT && resultCode == RESULT_OK && data != null && data.getData() != null) {
            try {
                InputStream is = getContentResolver().openInputStream(data.getData());
                if (is == null) return;
                File tf = new File(saveDir, "torrent_file.torrent");
                try (FileOutputStream fos = new FileOutputStream(tf)) {
                    byte[] buffer = new byte[8192];
                    int len;
                    while ((len = is.read(buffer)) > 0) {
                        fos.write(buffer, 0, len);
                    }
                }
                is.close();
                startSource(tf.getAbsolutePath());
            } catch (Exception e) {
                log("Erro ao abrir arquivo .torrent: " + e.getMessage());
            }
        }
    }

    @Override
    protected void onPause() {
        super.onPause();
        if (vlcPlayer != null && vlcPlayer.isPlaying()) {
            vlcPlayer.pause();
        }
    }

    @Override
    protected void onDestroy() {
        handler.removeCallbacks(uiTicker);
        handler.removeCallbacks(hideControlsTask);
        handler.removeCallbacks(flushLogUiTask);
        stopPlaybackOnly();
        if (streamServer != null) {
            streamServer.stop();
        }
        if (torrentEngine != null) {
            torrentEngine.destroy();
        }
        if (vlcPlayer != null) {
            vlcPlayer.release();
            vlcPlayer = null;
        }
        if (libVLC != null) {
            libVLC.release();
            libVLC = null;
        }
        seekExecutor.shutdownNow();
        super.onDestroy();
    }
}
