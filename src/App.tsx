import { useCallback, useEffect, useRef, useState } from 'react';
import { StartScreen } from './components/StartScreen';
import { PlayerScreen } from './components/PlayerScreen';
import { TorrentMetadata, TrackOption } from './types/torrent';
import {
  computeSeekPiecePriority,
  formatTimestamp,
  parseMagnetUri,
  parseTorrentFile,
} from './utils/torrentParser';

interface AudioTrackLike {
  id: string;
  label: string;
  language: string;
  enabled: boolean;
}

interface VideoWithAudioTracks extends HTMLVideoElement {
  audioTracks?: ArrayLike<AudioTrackLike>;
}

export default function App() {
  const [screen, setScreen] = useState<'start' | 'player'>('start');
  const [magnetInput, setMagnetInput] = useState('');
  const [logLines, setLogLines] = useState<string[]>([]);
  const [metadata, setMetadata] = useState<TorrentMetadata | null>(null);
  const [videoUrl, setVideoUrl] = useState<string | null>(null);

  const [showVideoSurface, setShowVideoSurface] = useState(false);
  const [showWatchButton, setShowWatchButton] = useState(false);
  const [showSkip20Button, setShowSkip20Button] = useState(false);
  const [showPlayerControls, setShowPlayerControls] = useState(false);
  const [showBufferBar, setShowBufferBar] = useState(false);
  const [bufferProgress, setBufferProgress] = useState<number | null>(null);
  const [showSpinner, setShowSpinner] = useState(false);

  const [isPlaying, setIsPlaying] = useState(false);
  const [currentTimeMs, setCurrentTimeMs] = useState(0);
  const [durationMs, setDurationMs] = useState(0);
  const [isTracking, setIsTracking] = useState(false);

  const [audioTracks, setAudioTracks] = useState<TrackOption[]>([]);
  const [selectedAudioId, setSelectedAudioId] = useState(0);
  const [subtitleTracks, setSubtitleTracks] = useState<TrackOption[]>([]);
  const [selectedSubtitleId, setSelectedSubtitleId] = useState(-1);
  const [openMenu, setOpenMenu] = useState<'audio' | 'subtitle' | null>(null);

  const videoRef = useRef<HTMLVideoElement>(null);
  const activeRunIdRef = useRef(0);

  const log = useCallback((msg: string) => {
    const line = `[${formatTimestamp(new Date())}] ${msg}`;
    setLogLines((prev) => [...prev, line]);
  }, []);

  // Initial ready log matching MainActivity.java
  useEffect(() => {
    log('Pronto para começar (Normal: 1–2 MB/s | Turbo: 3–5 MB/s)');
  }, [log]);

  // Attach native HTML5 video events mirroring vlcPlayer.setEventListener
  useEffect(() => {
    const video = videoRef.current;
    if (!video) return;

    const handlePlaying = () => {
      setShowSpinner(false);
      setIsPlaying(true);
    };
    const handlePause = () => {
      setIsPlaying(false);
    };
    const handleWaiting = () => {
      setShowSpinner(true);
    };
    const handleCanPlay = () => {
      setShowSpinner(false);
    };
    const handleTimeUpdate = () => {
      if (!isTracking) {
        setCurrentTimeMs(video.currentTime * 1000);
      }
      if (Number.isFinite(video.duration) && video.duration > 0) {
        setDurationMs(video.duration * 1000);
      }
    };
    const handleDurationChange = () => {
      if (Number.isFinite(video.duration) && video.duration > 0) {
        setDurationMs(video.duration * 1000);
      }
    };
    const handleError = () => {
      setShowSpinner(false);
      setIsPlaying(false);
      log('Erro ao reproduzir o stream de vídeo no navegador');
    };

    video.addEventListener('playing', handlePlaying);
    video.addEventListener('pause', handlePause);
    video.addEventListener('waiting', handleWaiting);
    video.addEventListener('canplay', handleCanPlay);
    video.addEventListener('timeupdate', handleTimeUpdate);
    video.addEventListener('durationchange', handleDurationChange);
    video.addEventListener('error', handleError);

    return () => {
      video.removeEventListener('playing', handlePlaying);
      video.removeEventListener('pause', handlePause);
      video.removeEventListener('waiting', handleWaiting);
      video.removeEventListener('canplay', handleCanPlay);
      video.removeEventListener('timeupdate', handleTimeUpdate);
      video.removeEventListener('durationchange', handleDurationChange);
      video.removeEventListener('error', handleError);
    };
  }, [isTracking, log, videoUrl]);

  const stop = useCallback(() => {
    activeRunIdRef.current += 1;
    const video = videoRef.current;
    if (video) {
      video.pause();
      video.removeAttribute('src');
      video.load();
    }

    setVideoUrl(null);
    setMetadata(null);
    setShowVideoSurface(false);
    setShowPlayerControls(false);
    setShowWatchButton(false);
    setShowSkip20Button(false);
    setShowBufferBar(false);
    setBufferProgress(null);
    setShowSpinner(false);
    setIsPlaying(false);
    setCurrentTimeMs(0);
    setDurationMs(0);
    setOpenMenu(null);
    setAudioTracks([]);
    setSubtitleTracks([]);
    setSelectedSubtitleId(-1);
    setScreen('start');
    log('Parado');
  }, [log]);

  const prepareStreamSession = useCallback(
    (parsed: TorrentMetadata) => {
      const runId = activeRunIdRef.current + 1;
      activeRunIdRef.current = runId;

      setMetadata(parsed);
      setScreen('player');
      setShowVideoSurface(false);
      setShowPlayerControls(false);
      setShowWatchButton(false);
      setShowSkip20Button(false);
      setShowBufferBar(true);
      setBufferProgress(null);
      setShowSpinner(false);
      setOpenMenu(null);
      setCurrentTimeMs(0);
      setDurationMs(0);
      setIsPlaying(false);

      log(`Conectando ao tracker...`);
      log(`Nome: ${parsed.name}`);

      if (parsed.infoHash) {
        log(`InfoHash: ${parsed.infoHash}`);
      }
      if (parsed.trackers.length > 0) {
        log(`Trackers encontrados: ${parsed.trackers.length}`);
      }
      if (parsed.totalSize > 0 || parsed.numPieces > 0) {
        const sizeMb = Math.floor(parsed.totalSize / 1048576);
        log(`${sizeMb}MB | ${parsed.numPieces} peças`);
      }

      if (parsed.videoFile && parsed.sourceType === 'torrent') {
        log(`Arquivo de vídeo detectado: ${parsed.videoFile.path}`);
      }

      // If a real HTTP(S) WebSeed URL points to a playable video, stream it directly
      const playableWebSeed = parsed.webSeeds.find((url) => /\.(mp4|webm|mkv|avi)(\?.*)?$/i.test(url));
      if (playableWebSeed) {
        log(`WebSeed HTTP encontrado: ${playableWebSeed}`);
        setVideoUrl(playableWebSeed);
        setBufferProgress(100);
        setShowBufferBar(false);
        setShowWatchButton(true);
        return;
      }

      // Honest notice: browsers cannot open raw TCP/UDP BitTorrent sockets (libtorrent4j)
      // or run native LibVLC MKV decoding directly without a native client/backend daemon.
      setShowBufferBar(false);
      setBufferProgress(0);
      log(
        'Limitação do navegador: conexões P2P BitTorrent (libtorrent TCP/UDP) e decodificação nativa LibVLC não são executáveis diretamente no navegador. Adicione um WebSeed HTTP (parâmetro ws=) no magnet ou use um servidor de streaming externo para reprodução.',
      );
    },
    [log],
  );

  const handleStartMagnet = useCallback(() => {
    const trimmed = magnetInput.trim();
    if (!trimmed.startsWith('magnet:')) {
      setScreen('player');
      log('Cole um link começando com "magnet:"');
      return;
    }

    try {
      const parsed = parseMagnetUri(trimmed);
      prepareStreamSession(parsed);
    } catch (err) {
      setScreen('player');
      log(err instanceof Error ? err.message : 'Erro ao ler magnet link');
    }
  }, [log, magnetInput, prepareStreamSession]);

  const handleSelectTorrentFile = useCallback(
    async (file: File) => {
      try {
        const parsed = await parseTorrentFile(file);
        prepareStreamSession(parsed);
      } catch (err) {
        setScreen('player');
        log(err instanceof Error ? err.message : 'Falha ao ler arquivo .torrent');
      }
    },
    [log, prepareStreamSession],
  );

  const handleWatch = useCallback(() => {
    if (!videoUrl) {
      log('Aguarde o stream de vídeo estar disponível');
      return;
    }

    setShowVideoSurface(true);
    setShowWatchButton(false);
    setShowSkip20Button(true);
    setShowPlayerControls(true);
    setShowSpinner(true);
    log('Iniciando reprodução...');

    requestAnimationFrame(() => {
      const video = videoRef.current;
      if (!video) return;
      void video.play().catch((err) => {
        setShowSpinner(false);
        log(`Erro no player: ${err instanceof Error ? err.message : 'Falha ao iniciar vídeo'}`);
      });
    });
  }, [log, videoUrl]);

  const seekToPiece = useCallback(
    (timeMs: number) => {
      const video = videoRef.current;
      if (video && Number.isFinite(video.duration) && video.duration > 0) {
        const clampedMs = Math.max(0, Math.min(video.duration * 1000, timeMs));
        video.currentTime = clampedMs / 1000;
        setCurrentTimeMs(clampedMs);
      }

      if (metadata) {
        const priority = computeSeekPiecePriority(
          timeMs,
          durationMs,
          metadata.totalSize,
          metadata.pieceLength,
          metadata.numPieces,
        );
        if (priority) {
          log(`Seek -> peça ${priority.pieceIndex} (prioridade ${priority.priority})`);
        }
      }
    },
    [durationMs, log, metadata],
  );

  const handlePlayPause = useCallback(() => {
    const video = videoRef.current;
    if (!video) return;
    if (video.paused) {
      void video.play().catch(() => {
        log('Não foi possível retomar a reprodução');
      });
    } else {
      video.pause();
    }
  }, [log]);

  const handleSeekBack = useCallback(() => {
    const video = videoRef.current;
    if (!video || !Number.isFinite(video.duration)) return;
    const target = Math.max(0, video.currentTime * 1000 - 10000);
    video.currentTime = target / 1000;
    setCurrentTimeMs(target);
  }, []);

  const handleSeekForward = useCallback(() => {
    const video = videoRef.current;
    if (!video || !Number.isFinite(video.duration)) return;
    const target = Math.min(video.duration * 1000, video.currentTime * 1000 + 10000);
    video.currentTime = target / 1000;
    setCurrentTimeMs(target);
  }, []);

  const handleSkip20 = useCallback(() => {
    seekToPiece(20 * 60 * 1000);
  }, [seekToPiece]);

  const handleSeekPercent = useCallback(
    (percent: number) => {
      if (durationMs > 0) {
        seekToPiece((durationMs * percent) / 100);
      }
    },
    [durationMs, seekToPiece],
  );

  const handleToggleAudioMenu = useCallback(() => {
    const video = videoRef.current as VideoWithAudioTracks | null;
    const nextTracks: TrackOption[] = [];
    let currentId = 0;

    if (video?.audioTracks) {
      for (let i = 0; i < video.audioTracks.length; i += 1) {
        const track = video.audioTracks[i];
        nextTracks.push({
          id: i,
          name: track.label || track.language || `Faixa ${i + 1}`,
        });
        if (track.enabled) {
          currentId = i;
        }
      }
    }

    setAudioTracks(nextTracks);
    setSelectedAudioId(currentId);
    log(`Áudios: ${nextTracks.length}`);
    setOpenMenu((prev) => (prev === 'audio' ? null : 'audio'));
  }, [log]);

  const handleSelectAudioTrack = useCallback((id: number) => {
    const video = videoRef.current as VideoWithAudioTracks | null;
    if (video?.audioTracks) {
      for (let i = 0; i < video.audioTracks.length; i += 1) {
        video.audioTracks[i].enabled = i === id;
      }
    }
    setSelectedAudioId(id);
    setOpenMenu(null);
  }, []);

  const handleToggleSubtitleMenu = useCallback(() => {
    const video = videoRef.current;
    const nextTracks: TrackOption[] = [];
    let currentId = -1;

    if (video?.textTracks) {
      for (let i = 0; i < video.textTracks.length; i += 1) {
        const track = video.textTracks[i];
        nextTracks.push({
          id: i,
          name: track.label || track.language || `Legenda ${i + 1}`,
        });
        if (track.mode === 'showing') {
          currentId = i;
        }
      }
    }

    setSubtitleTracks(nextTracks);
    setSelectedSubtitleId(currentId);
    log(`Legendas: ${nextTracks.length}`);
    setOpenMenu((prev) => (prev === 'subtitle' ? null : 'subtitle'));
  }, [log]);

  const handleSelectSubtitleTrack = useCallback((id: number) => {
    const video = videoRef.current;
    if (video?.textTracks) {
      for (let i = 0; i < video.textTracks.length; i += 1) {
        video.textTracks[i].mode = i === id ? 'showing' : 'disabled';
      }
    }
    setSelectedSubtitleId(id);
    setOpenMenu(null);
  }, []);

  return (
    <div className="bg-gradient-ios h-screen w-screen overflow-hidden">
      {screen === 'start' ? (
        <StartScreen
          magnetInput={magnetInput}
          onMagnetChange={setMagnetInput}
          onStartMagnet={handleStartMagnet}
          onSelectTorrentFile={handleSelectTorrentFile}
        />
      ) : (
        <PlayerScreen
          videoRef={videoRef}
          videoUrl={videoUrl}
          showVideoSurface={showVideoSurface}
          showWatchButton={showWatchButton}
          showSkip20Button={showSkip20Button}
          showPlayerControls={showPlayerControls}
          showBufferBar={showBufferBar}
          bufferProgress={bufferProgress}
          showSpinner={showSpinner}
          isPlaying={isPlaying}
          currentTimeMs={currentTimeMs}
          durationMs={durationMs}
          logLines={logLines}
          audioTracks={audioTracks}
          selectedAudioId={selectedAudioId}
          subtitleTracks={subtitleTracks}
          selectedSubtitleId={selectedSubtitleId}
          openMenu={openMenu}
          onWatch={handleWatch}
          onStop={stop}
          onPlayPause={handlePlayPause}
          onSeekBack={handleSeekBack}
          onSeekForward={handleSeekForward}
          onSkip20={handleSkip20}
          onSeekPercent={handleSeekPercent}
          onSeekStart={() => setIsTracking(true)}
          onSeekEnd={() => setIsTracking(false)}
          onToggleAudioMenu={handleToggleAudioMenu}
          onToggleSubtitleMenu={handleToggleSubtitleMenu}
          onSelectAudioTrack={handleSelectAudioTrack}
          onSelectSubtitleTrack={handleSelectSubtitleTrack}
          onCloseMenus={() => setOpenMenu(null)}
        />
      )}
    </div>
  );
}
