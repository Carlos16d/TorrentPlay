package com.meuapp.player;

import android.content.Intent;
import android.content.pm.ActivityInfo;
import android.net.Uri;
import android.os.Bundle;
import android.os.Handler;
import android.os.Looper;
import android.view.SurfaceHolder;
import android.view.SurfaceView;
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

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Date;
import java.util.Locale;

public class MainActivity extends AppCompatActivity implements TorrentEngine.EngineListener {

    private static final int REQUEST_PICK_TORRENT = 100;
    private static final long AUTO_HIDE_CONTROLS_MS = 4000L;

    // Views
    private FrameLayout playerContainer;
    private FrameLayout logContainer;
    private SurfaceView videoSurface;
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
    private volatile boolean voutAttached = false;

    private final SimpleDateFormat timeFormat = new SimpleDateFormat("HH:mm:ss", Locale.getDefault());
    private final StringBuilder logBuilder = new StringBuilder();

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
                    timeText.setText(formatDuration(time) + " / " + formatDuration(length));
                    if (!isTracking) {
                        seekBar.setProgress((int) Math.min(100, Math.max(0, (time * 100L) / length)));
                    }
                }
                btnPlayPause.setImageResource(
                        vlcPlayer.isPlaying() ? android.R.drawable.ic_media_pause : android.R.drawable.ic_media_play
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

        initVlc();
        initTorrentCore();
        bindListeners();
        handleIncomingIntent(getIntent());

        handler.postDelayed(uiTicker, 1000L);
        log("Pronto para comecar (Normal: 1-2 MB/s | Turbo: 3-5 MB/s)");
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
        videoSurface = findViewById(R.id.video_surface);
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
        options.add("--network-caching=2500");
        options.add("--file-caching=1000");
        options.add("--live-caching=1500");
        options.add("--drop-late-frames");
        options.add("--skip-frames");
        options.add("--clock-jitter=0");
        options.add("--clock-synchro=0");

        libVLC = new LibVLC(this, options);
        vlcPlayer = new MediaPlayer(libVLC);

        vlcPlayer.setEventListener(event -> {
            if (event.type == MediaPlayer.Event.Playing) {
                handler.post(() -> {
                    spinnerBar.setVisibility(View.GONE);
                    getWindow().addFlags(WindowManager.LayoutParams.FLAG_KEEP_SCREEN_ON);
                });
            } else if (event.type == MediaPlayer.Event.Buffering) {
                handler.post(() -> {
                    if (event.getBuffering() < 98f) {
                        spinnerBar.setVisibility(View.VISIBLE);
                    } else {
                        spinnerBar.setVisibility(View.GONE);
                    }
                });
            } else if (event.type == MediaPlayer.Event.Paused || event.type == MediaPlayer.Event.Stopped || event.type == MediaPlayer.Event.EndReached) {
                handler.post(() -> getWindow().clearFlags(WindowManager.LayoutParams.FLAG_KEEP_SCREEN_ON));
            } else if (event.type == MediaPlayer.Event.EncounteredError) {
                handler.post(() -> {
                    spinnerBar.setVisibility(View.GONE);
                    log("Erro de decodificacao no LibVLC (verifique se o aparelho suporta a resolucao/codec)");
                });
            }
        });

        videoSurface.getHolder().addCallback(new SurfaceHolder.Callback() {
            @Override
            public void surfaceCreated(SurfaceHolder holder) {
                if (playing && vlcPlayer != null && !voutAttached) {
                    attachVideoSurface();
                }
            }

            @Override
            public void surfaceChanged(SurfaceHolder holder, int format, int width, int height) {
                if (vlcPlayer != null && voutAttached) {
                    vlcPlayer.getVLCVout().setWindowSize(width, height);
                }
            }

            @Override
            public void surfaceDestroyed(SurfaceHolder holder) {
                detachVideoSurface();
            }
        });
    }

    private void initTorrentCore() {
        torrentEngine = new TorrentEngine(saveDir, this);
        torrentEngine.initAsync();

        streamServer = new StreamServer(torrentEngine);
        try {
            streamServer.start(10000, false);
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

        videoSurface.setOnClickListener(v -> {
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
                        timeText.setText(formatDuration((videoDurationMs * progress) / 100L) + " / " + formatDuration(videoDurationMs));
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
                    seekToTimeMs((videoDurationMs * targetPercent) / 100L);
                }
                scheduleHideControls();
            }
        });
    }

    private void startSource(String source) {
        stopPlaybackOnly();
        videoReady = false;
        videoDurationMs = 0L;

        startScreen.setVisibility(View.GONE);
        playerScreen.setVisibility(View.VISIBLE);
        bufferBar.setVisibility(View.VISIBLE);
        spinnerBar.setVisibility(View.VISIBLE);
        btnWatch.setVisibility(View.GONE);
        btnSkip20.setVisibility(View.GONE);
        playerControls.setVisibility(View.GONE);
        videoSurface.setVisibility(View.GONE);
        statsText.setText("Conectando...");

        torrentEngine.start(source);
    }

    private void watch() {
        if (!videoReady || vlcPlayer == null) {
            log("Aguarde as pecas iniciais ficarem prontas");
            return;
        }
        playing = true;
        btnWatch.setVisibility(View.GONE);
        videoSurface.setVisibility(View.VISIBLE);
        playerControls.setVisibility(View.VISIBLE);
        btnSkip20.setVisibility(View.VISIBLE);
        controlsVisible = true;
        spinnerBar.setVisibility(View.VISIBLE);

        attachVideoSurface();

        Media media = new Media(libVLC, Uri.parse(streamServer.getStreamUrl()));
        // second param false = permite fallback de software caso o hardware nao suporte 8K/10-bit
        media.setHWDecoderEnabled(true, false);
        media.addOption(":network-caching=2500");
        media.addOption(":file-caching=1000");
        media.addOption(":drop-late-frames");
        media.addOption(":skip-frames");

        vlcPlayer.setMedia(media);
        media.release();
        vlcPlayer.play();

        log("Reproducao iniciada via servidor HTTP local");
        scheduleHideControls();
    }

    private void seekRelative(long deltaMs) {
        if (vlcPlayer == null || videoDurationMs <= 0) return;
        long target = Math.max(0L, Math.min(videoDurationMs, vlcPlayer.getTime() + deltaMs));
        seekToTimeMs(target);
    }

    private void seekToTimeMs(long targetMs) {
        if (vlcPlayer == null || videoDurationMs <= 0) return;
        long clampedMs = Math.max(0L, Math.min(videoDurationMs, targetMs));
        long fileSize = torrentEngine.getActiveFileSize();
        if (fileSize > 0) {
            long approxByte = (clampedMs * fileSize) / videoDurationMs;
            int targetPiece = torrentEngine.byteToPiece(approxByte);
            // Ativa janela nova ANTES de desligar as pecas antigas (mantem conexoes vivas)
            torrentEngine.focusWindow(targetPiece, true);
            log("Seek -> peca " + targetPiece);
        }
        spinnerBar.setVisibility(View.VISIBLE);
        vlcPlayer.setTime(clampedMs);
    }

    private void stopPlaybackOnly() {
        playing = false;
        handler.removeCallbacks(hideControlsTask);
        getWindow().clearFlags(WindowManager.LayoutParams.FLAG_KEEP_SCREEN_ON);
        if (vlcPlayer != null) {
            try {
                vlcPlayer.stop();
            } catch (Exception ignored) {
            }
        }
        detachVideoSurface();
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
        videoSurface.setVisibility(View.GONE);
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

    private void attachVideoSurface() {
        if (vlcPlayer == null || voutAttached) return;
        try {
            vlcPlayer.getVLCVout().setVideoView(videoSurface);
            vlcPlayer.getVLCVout().attachViews();
            voutAttached = true;
        } catch (Exception e) {
            log("Erro ao anexar superficie de video: " + e.getMessage());
        }
    }

    private void detachVideoSurface() {
        if (vlcPlayer == null || !voutAttached) return;
        try {
            vlcPlayer.getVLCVout().detachViews();
        } catch (Exception ignored) {
        }
        voutAttached = false;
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
            LinearLayout.LayoutParams params = (LinearLayout.LayoutParams) playerContainer.getLayoutParams();
            params.weight = 0.38f;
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
        String modeLabel = (s.mode == TorrentEngine.BandwidthMode.TURBO) ? "Turbo 3-5 MB/s" : "Normal 1-2 MB/s";
        statsText.setText(String.format(
                Locale.getDefault(),
                "%.2f MB/s · %s · %d peers · Peca %d/%d (+%d)",
                mbPerSec,
                modeLabel,
                s.numPeers,
                s.currentPiece,
                s.numPieces,
                s.bufferAheadPieces
        ));
    }

    private String formatDuration(long ms) {
        if (ms <= 0) return "0:00";
        long totalSec = ms / 1000L;
        long min = totalSec / 60L;
        long sec = totalSec % 60L;
        return min + ":" + String.format(Locale.getDefault(), "%02d", sec);
    }

    private void log(String message) {
        String line = "[" + timeFormat.format(new Date()) + "] " + message + "\n";
        logBuilder.append(line);
        handler.post(() -> {
            if (logText != null) {
                logText.setText(logBuilder.toString());
            }
            if (logScroll != null) {
                logScroll.post(() -> logScroll.fullScroll(View.FOCUS_DOWN));
            }
        });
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
            spinnerBar.setVisibility(View.GONE);
            btnWatch.setVisibility(View.VISIBLE);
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
            if (playing) {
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
        super.onDestroy();
    }
}
