# Torrent Stream (Android Nativo + Preview Web)

Aplicação Android nativa (`com.meuapp.player`) otimizada para streaming sequencial de torrents estilo Stremio, pronta para compilação via **GitHub Actions**.

## O que foi otimizado no Android nativo

- **`TorrentEngine.java`**:
  - **Controle adaptativo de banda**: mantém consumo médio em **1–2 MB/s (`NORMAL`, teto 2 MB/s)** para economizar internet e evitar aquecimento; sobe automaticamente para **3–5 MB/s (`TURBO`, teto 5 MB/s)** ao iniciar, dar seek ou quando o buffer baixa, retornando ao modo `NORMAL` assim que há 6+ peças prontas à frente.
  - **Janela deslizante de peças (Sliding Window)**: ao pular de uma peça (ex.: `50`) para outra (ex.: `355`), ativa primeiro a nova janela (`355..375`) e só depois desliga (`priority 0`) as peças antigas — mantendo a fila ativa sem derrubar conexões com peers.
  - **Header e Footer protegidos**: mantém as 3 primeiras e 3 últimas peças do vídeo protegidas para nunca quebrar cabeçalho MKV/MP4, legendas ou seek.
  - **Seleção automática do maior arquivo de vídeo** em torrents multi-arquivo e wakeup instantâneo via `AlertListener` (`PIECE_FINISHED`).
- **`StreamServer.java` (`NanoHTTPD`)**:
  - Servidor HTTP `206 Partial Content` / `HEAD` na porta `8080` que guia diretamente a janela deslizante a partir do header `Range: bytes=` pedido pelo `LibVLC`.
  - Bloqueia a leitura até a peça estar concluída no disco (`waitForPiece`), evitando tela preta ou bytes zerados ao avançar o vídeo.
  - `Content-Type` dinâmico por extensão (`.mp4`, `.mkv`, `.webm`, `.avi`).
- **`MainActivity.java`**:
  - `LibVLC` ajustado (`--network-caching=2500`, `--file-caching=1000`, `--drop-late-frames`, `--skip-frames`, hardware decoder com fallback de software).
  - Controles com auto-ocultação, botão de tela cheia, seletor de áudio e legendas, `FLAG_KEEP_SCREEN_ON` durante a reprodução e abertura direta de links `magnet:` externos.
  - Linha de status ao vivo com velocidade (`MB/s`), modo (`Normal` / `Turbo`), peers, peça atual e peças em buffer.

## Como compilar o APK no GitHub

1. Faça commit e push deste repositório para o GitHub.
2. Abra a aba **Actions** → workflow **Build Release APK** (roda automaticamente no `push` ou manualmente via **Run workflow**).
3. Após concluir, abra a aba **Releases** do repositório e baixe diretamente o arquivo **`app-release.apk`** (sem `.zip`).

> **Assinatura do APK**: se você ainda não configurou os secrets `KEYSTORE_BASE64`, `KEYSTORE_PASSWORD`, `KEY_ALIAS` e `KEY_PASSWORD`, o build assina automaticamente com a chave de teste para o APK instalar direto no celular.

> **Nota sobre torrents 8K (`4320p H265`)**: o controle adaptativo (teto 5 MB/s) reduz aquecimento e consumo, mas vídeos 8K exigem alta taxa de bits e decodificador compatível; se engasgar no aparelho, teste primeiro em `1080p` ou `2160p`.
