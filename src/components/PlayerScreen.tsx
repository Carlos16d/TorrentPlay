import { useEffect, useRef } from 'react';
import {
  AudioLines,
  FastForward,
  Film,
  Pause,
  Play,
  Rewind,
  SkipForward,
  Subtitles,
  X,
} from 'lucide-react';
import { TrackOption } from '../types/torrent';
import { formatTimeMs } from '../utils/torrentParser';

interface PlayerScreenProps {
  videoRef: React.RefObject<HTMLVideoElement>;
  videoUrl: string | null;
  showVideoSurface: boolean;
  showWatchButton: boolean;
  showSkip20Button: boolean;
  showPlayerControls: boolean;
  showBufferBar: boolean;
  bufferProgress: number | null;
  showSpinner: boolean;
  isPlaying: boolean;
  currentTimeMs: number;
  durationMs: number;
  logLines: string[];
  audioTracks: TrackOption[];
  selectedAudioId: number;
  subtitleTracks: TrackOption[];
  selectedSubtitleId: number;
  openMenu: 'audio' | 'subtitle' | null;
  onWatch: () => void;
  onStop: () => void;
  onPlayPause: () => void;
  onSeekBack: () => void;
  onSeekForward: () => void;
  onSkip20: () => void;
  onSeekPercent: (percent: number) => void;
  onSeekStart: () => void;
  onSeekEnd: () => void;
  onToggleAudioMenu: () => void;
  onToggleSubtitleMenu: () => void;
  onSelectAudioTrack: (id: number) => void;
  onSelectSubtitleTrack: (id: number) => void;
  onCloseMenus: () => void;
}

export function PlayerScreen({
  videoRef,
  videoUrl,
  showVideoSurface,
  showWatchButton,
  showSkip20Button,
  showPlayerControls,
  showBufferBar,
  bufferProgress,
  showSpinner,
  isPlaying,
  currentTimeMs,
  durationMs,
  logLines,
  audioTracks,
  selectedAudioId,
  subtitleTracks,
  selectedSubtitleId,
  openMenu,
  onWatch,
  onStop,
  onPlayPause,
  onSeekBack,
  onSeekForward,
  onSkip20,
  onSeekPercent,
  onSeekStart,
  onSeekEnd,
  onToggleAudioMenu,
  onToggleSubtitleMenu,
  onSelectAudioTrack,
  onSelectSubtitleTrack,
  onCloseMenus,
}: PlayerScreenProps) {
  const logEndRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    logEndRef.current?.scrollIntoView({ behavior: 'smooth' });
  }, [logLines]);

  const progressPercent = durationMs > 0 ? Math.min(100, Math.max(0, (currentTimeMs / durationMs) * 100)) : 0;

  return (
    <div className="relative h-full w-full flex flex-col p-3 gap-3 max-w-5xl mx-auto">
      {/* Top 2px download buffer bar matching buffer_bar */}
      {showBufferBar && (
        <div
          className="fixed top-0 left-0 right-0 h-[3px] bg-white/30 z-30 overflow-hidden"
          role="progressbar"
          aria-label="Progresso do buffer"
          aria-valuemin={0}
          aria-valuemax={100}
          aria-valuenow={bufferProgress ?? undefined}
        >
          <div
            className={`h-full bg-[#6c5ce7] transition-all duration-300 ${
              bufferProgress === null ? 'w-1/3 animate-pulse' : ''
            }`}
            style={bufferProgress !== null ? { width: `${bufferProgress}%` } : undefined}
          />
        </div>
      )}

      {/* Player Surface Card (35%–45% height depending on viewport) */}
      <section
        className={`relative w-full h-[38%] min-h-[220px] max-h-[420px] shrink-0 overflow-hidden flex items-center justify-center ${
          showVideoSurface ? 'bg-[#0a0a0f] rounded-[20px] shadow-[0_8px_24px_rgba(26,26,46,0.16)]' : 'glass-card-rounded'
        }`}
        aria-label="Área do player"
      >
        <video
          ref={videoRef}
          src={videoUrl ?? undefined}
          className={`w-full h-full object-contain ${showVideoSurface ? 'block' : 'hidden'}`}
          playsInline
          crossOrigin="anonymous"
          onClick={onCloseMenus}
        />

        {/* Spinner overlay */}
        {showSpinner && (
          <div className="absolute inset-0 flex items-center justify-center pointer-events-none z-10">
            <div
              className="w-8 h-8 rounded-full border-[3px] border-[#6c5ce7]/25 border-t-[#6c5ce7] animate-spin"
              role="status"
              aria-label="Carregando"
            />
          </div>
        )}

        {/* Skip 20:00 chip */}
        {showSkip20Button && (
          <button
            id="btn_skip_20"
            type="button"
            onClick={onSkip20}
            className="glass-chip absolute top-3 right-3 px-3 py-1.5 text-[11px] font-semibold flex items-center gap-1.5 z-20 cursor-pointer whitespace-nowrap"
          >
            <SkipForward className="w-3.5 h-3.5" aria-hidden="true" />
            <span>20:00</span>
          </button>
        )}

        {/* Audio track menu */}
        {openMenu === 'audio' && (
          <div
            id="audio_scroll"
            className="glass-card absolute right-3 bottom-[84px] w-52 max-h-56 overflow-y-auto p-2 z-30"
            role="menu"
            aria-label="Faixas de áudio"
          >
            {audioTracks.length === 0 ? (
              <div className="px-3 py-2 text-xs text-[#334455]">
                Nenhuma faixa de áudio adicional disponível
              </div>
            ) : (
              audioTracks.map((track) => {
                const active = track.id === selectedAudioId;
                return (
                  <button
                    key={track.id}
                    type="button"
                    role="menuitem"
                    onClick={() => onSelectAudioTrack(track.id)}
                    className={`w-full text-left px-3 py-2 rounded-xl text-xs transition-colors cursor-pointer ${
                      active
                        ? 'text-[#6c5ce7] font-semibold bg-[#6c5ce7]/10'
                        : 'text-[#334455] hover:bg-[#1a1a2e]/5'
                    }`}
                  >
                    {track.name} {active ? '✓' : ''}
                  </button>
                );
              })
            )}
          </div>
        )}

        {/* Subtitle track menu */}
        {openMenu === 'subtitle' && (
          <div
            id="subtitle_scroll"
            className="glass-card absolute right-3 bottom-[84px] w-52 max-h-56 overflow-y-auto p-2 z-30"
            role="menu"
            aria-label="Legendas"
          >
            <button
              type="button"
              role="menuitem"
              onClick={() => onSelectSubtitleTrack(-1)}
              className={`w-full text-left px-3 py-2 rounded-xl text-xs transition-colors cursor-pointer ${
                selectedSubtitleId === -1
                  ? 'text-[#6c5ce7] font-semibold bg-[#6c5ce7]/10'
                  : 'text-[#334455] hover:bg-[#1a1a2e]/5'
              }`}
            >
              Desligado {selectedSubtitleId === -1 ? '✓' : ''}
            </button>
            {subtitleTracks.map((track) => {
              const active = track.id === selectedSubtitleId;
              return (
                <button
                  key={track.id}
                  type="button"
                  role="menuitem"
                  onClick={() => onSelectSubtitleTrack(track.id)}
                  className={`w-full text-left px-3 py-2 rounded-xl text-xs transition-colors cursor-pointer ${
                    active
                      ? 'text-[#6c5ce7] font-semibold bg-[#6c5ce7]/10'
                      : 'text-[#334455] hover:bg-[#1a1a2e]/5'
                  }`}
                >
                  {track.name} {active ? '✓' : ''}
                </button>
              );
            })}
          </div>
        )}

        {/* Player Controls overlay */}
        {showPlayerControls && (
          <div
            id="player_controls"
            className="glass-blur-bottom absolute bottom-0 left-0 right-0 px-3 pt-5 pb-2.5 flex flex-col gap-2 z-20"
          >
            {/* Time + SeekBar */}
            <div className="flex items-center gap-2.5">
              <span
                id="time_text"
                className="text-[11px] font-mono tabular-nums text-white whitespace-nowrap shrink-0"
              >
                {formatTimeMs(currentTimeMs)} / {formatTimeMs(durationMs)}
              </span>

              <input
                id="seek_bar"
                type="range"
                min={0}
                max={100}
                step={0.1}
                value={progressPercent}
                onChange={(e) => onSeekPercent(Number(e.target.value))}
                onPointerDown={onSeekStart}
                onPointerUp={onSeekEnd}
                aria-label="Posição da reprodução"
                className="player-seek flex-1"
              />
            </div>

            {/* Playback buttons */}
            <div className="flex items-center justify-center gap-3 h-12">
              <button
                id="btn_audio"
                type="button"
                onClick={onToggleAudioMenu}
                aria-label="Faixas de áudio"
                title="Áudio"
                className="w-10 h-10 flex items-center justify-center text-white/90 hover:text-white rounded-full hover:bg-white/10 transition-colors cursor-pointer"
              >
                <AudioLines className="w-[18px] h-[18px]" aria-hidden="true" />
              </button>

              <button
                id="btn_seek_back"
                type="button"
                onClick={onSeekBack}
                aria-label="Voltar 10 segundos"
                title="-10s"
                className="w-11 h-11 flex items-center justify-center text-white/90 hover:text-white rounded-full hover:bg-white/10 transition-colors cursor-pointer"
              >
                <Rewind className="w-5 h-5" aria-hidden="true" />
              </button>

              <button
                id="btn_play_pause"
                type="button"
                onClick={onPlayPause}
                aria-label={isPlaying ? 'Pausar' : 'Reproduzir'}
                className="btn-circle-ios w-12 h-12 flex items-center justify-center cursor-pointer"
              >
                {isPlaying ? (
                  <Pause className="w-5 h-5 fill-current" aria-hidden="true" />
                ) : (
                  <Play className="w-5 h-5 fill-current ml-0.5" aria-hidden="true" />
                )}
              </button>

              <button
                id="btn_seek_forward"
                type="button"
                onClick={onSeekForward}
                aria-label="Avançar 10 segundos"
                title="+10s"
                className="w-11 h-11 flex items-center justify-center text-white/90 hover:text-white rounded-full hover:bg-white/10 transition-colors cursor-pointer"
              >
                <FastForward className="w-5 h-5" aria-hidden="true" />
              </button>

              <button
                id="btn_subtitle"
                type="button"
                onClick={onToggleSubtitleMenu}
                aria-label="Legendas"
                title="Legendas"
                className="w-10 h-10 flex items-center justify-center text-white/90 hover:text-white rounded-full hover:bg-white/10 transition-colors cursor-pointer"
              >
                <Subtitles className="w-[18px] h-[18px]" aria-hidden="true" />
              </button>
            </div>
          </div>
        )}
      </section>

      {/* Log Card (fills remaining height) */}
      <section className="relative flex-1 min-h-0" aria-label="Log de streaming">
        <div
          id="log_scroll"
          className="glass-card-rounded log-scroll h-full w-full p-4 pr-20 overflow-y-auto"
        >
          <pre
            id="log_text"
            className="font-mono text-[12px] leading-relaxed text-[#334455] whitespace-pre-wrap break-words m-0"
          >
            {logLines.join('\n')}
          </pre>
          <div ref={logEndRef} />
        </div>

        {/* Stop / Close floating circle button */}
        <button
          id="btn_stop"
          type="button"
          onClick={onStop}
          aria-label="Parar e voltar"
          title="Parar"
          className="btn-circle-ios-danger absolute bottom-4 right-4 w-14 h-14 flex items-center justify-center cursor-pointer focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-[#ff4757]"
        >
          <X className="w-6 h-6" strokeWidth={2.5} aria-hidden="true" />
        </button>
      </section>

      {/* Floating ASSISTIR button centered over screen matching btn_watch */}
      {showWatchButton && (
        <button
          id="btn_watch"
          type="button"
          onClick={onWatch}
          className="btn-ios-primary fixed left-1/2 top-1/2 -translate-x-1/2 -translate-y-1/2 w-[200px] h-12 text-base font-bold flex items-center justify-center gap-2 z-30 cursor-pointer whitespace-nowrap shadow-[0_12px_28px_rgba(108,92,231,0.38)]"
        >
          <Film className="w-4 h-4" aria-hidden="true" />
          <span>ASSISTIR</span>
        </button>
      )}
    </div>
  );
}
