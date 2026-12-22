import { useRef } from 'react';
import { FolderOpen } from 'lucide-react';
import { AppLogo } from './AppLogo';

interface StartScreenProps {
  magnetInput: string;
  onMagnetChange: (value: string) => void;
  onStartMagnet: () => void;
  onSelectTorrentFile: (file: File) => void;
}

export function StartScreen({
  magnetInput,
  onMagnetChange,
  onStartMagnet,
  onSelectTorrentFile,
}: StartScreenProps) {
  const fileInputRef = useRef<HTMLInputElement>(null);

  const handleFileChange = (event: React.ChangeEvent<HTMLInputElement>) => {
    const file = event.target.files?.[0];
    if (file) {
      onSelectTorrentFile(file);
    }
    event.target.value = '';
  };

  const handleKeyDown = (event: React.KeyboardEvent<HTMLInputElement>) => {
    if (event.key === 'Enter') {
      onStartMagnet();
    }
  };

  return (
    <main className="h-full w-full flex flex-col items-center justify-center p-6 sm:p-10">
      <div className="w-full max-w-md flex flex-col items-center">
        <AppLogo className="w-20 h-20 mb-6" />

        <h1 className="text-[28px] leading-tight font-bold tracking-tight text-[#1A1A2E] mb-2 text-center">
          Torrent Stream
        </h1>
        <p className="text-xs text-[#556070] mb-7 text-center">
          Normal: 1–2 MB/s · Turbo: 3–5 MB/s
        </p>

        <section
          className="glass-card w-full p-6"
          aria-label="Adicionar magnet link ou arquivo torrent"
        >
          <input
            id="magnet_input"
            type="text"
            value={magnetInput}
            onChange={(e) => onMagnetChange(e.target.value)}
            onKeyDown={handleKeyDown}
            placeholder="Colar magnet link..."
            aria-label="Magnet link"
            className="glass-input w-full h-[52px] px-4 text-sm mb-4"
            autoComplete="off"
            spellCheck={false}
          />

          <div className="flex items-center gap-3 h-[52px]">
            <button
              id="btn_play"
              type="button"
              onClick={onStartMagnet}
              className="btn-ios-primary flex-1 h-full text-[15px] font-bold tracking-tight cursor-pointer focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-[#6c5ce7] whitespace-nowrap"
            >
              Iniciar
            </button>

            <button
              id="btn_torrent"
              type="button"
              onClick={() => fileInputRef.current?.click()}
              aria-label="Selecionar arquivo .torrent"
              title="Selecionar arquivo .torrent"
              className="btn-ios-primary w-[52px] h-[52px] flex items-center justify-center shrink-0 cursor-pointer focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-[#6c5ce7]"
            >
              <FolderOpen className="w-5 h-5" aria-hidden="true" />
            </button>

            <input
              ref={fileInputRef}
              type="file"
              accept=".torrent,application/x-bittorrent"
              onChange={handleFileChange}
              className="hidden"
              tabIndex={-1}
            />
          </div>
        </section>
      </div>
    </main>
  );
}
