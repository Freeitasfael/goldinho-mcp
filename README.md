# Goldinho MCP (remoto)

Servidor MCP remoto do **Goldinho**, o agente pessoal do Rafael. Permite que o
Claude (claude.ai / Claude Code) peça imagens, vídeos e áudios ao Goldinho.

## Ferramentas

- `pedir_imagem(descricao, formato)` — pede uma imagem, retorna um id
- `pedir_video(descricao)` — pede um vídeo curto, retorna um id
- `pedir_audio(descricao)` — pede um áudio/narração, retorna um id
- `status_pedido(id)` — recebe o resultado (imagem volta na conversa;
  vídeo/áudio retornam link de download)

## Como funciona

1. O Claude chama `pedir_*` → o pedido entra na fila deste servidor.
2. O Goldinho (worker) consulta `/worker/pending`, gera o asset e envia de
   volta em `/worker/complete`.
3. O Claude chama `status_pedido(id)` e recebe o asset.

## Segurança

- Endpoint MCP protegido por OAuth 2.0 (senha de acesso do Rafael).
- Endpoints de worker protegidos por token próprio.
- Segredos só via variáveis de ambiente — nada no código.

## Deploy (Render)

`render.yaml` define o serviço. Variáveis necessárias:
`GOLDINHO_ACCESS_PASSWORD`, `OAUTH_SIGNING_SECRET`, `WORKER_TOKEN`,
`MCP_BEARER_TOKEN` (opcional).
