# Goldinho MCP (remoto)

Servidor MCP remoto do **Goldinho**, o agente pessoal do Rafael. Permite que o
Claude (claude.ai / Claude Code) peça imagens, vídeos, narrações e músicas ao
Goldinho — desde a v1.3.0, entregue posts prontos do Instagram para o
Rafael aprovar e o Goldinho publicar ou agendar — e, desde a v1.4.0, busque
vídeos reais de destinos de viagem em bancos gratuitos (Pexels/Pixabay) —
e, desde a v1.5.0, busque vídeos públicos do TikTok/Instagram para uso
pessoal do Rafael (referência/estudo/acervo, nunca anúncios).

## Ferramentas

- `pedir_imagem(descricao, formato, referencia_url?)` — pede uma imagem, retorna um id
- `pedir_video(descricao, referencia_url?)` — pede um vídeo curto, retorna um id
- `pedir_audio(descricao)` — pede uma narração/voz, retorna um id
- `pedir_musica(descricao, letra?, estilo, voz, instrumental)` — pede uma música
  cantada pelo StorySong Studio, retorna um id
- `status_pedido(id)` — recebe o resultado (imagem volta na conversa;
  vídeo/áudio/música retornam link de download válido por 7 dias)
- `buscar_video_banco(destino, termos_extras?, orientacao?, quantidade?,
  duracao_min_s?, duracao_max_s?, resolucao_min?)` — busca e baixa vídeos
  reais de um destino de viagem nos bancos Pexels e Pixabay (licença de uso
  comercial gratuita; nunca redes sociais), para fundo de anúncios de
  pacotes. Retorna um id; o `status_pedido` entrega a lista com link de
  download de cada MP4, fonte, autor, licença, duração, resolução,
  miniatura, nota estética e flags de pessoas/texto. A busca analisa
  quadros de cada vídeo (descarta pessoas em destaque, texto/marca d'água,
  logotipos, vídeos tremidos ou de baixa qualidade) e leva 5–15 min
- `buscar_video_social(destino, termos_extras?, plataformas?, orientacao?,
  quantidade?, uso_pessoal)` — busca e baixa vídeos **públicos** do TikTok
  e/ou Instagram de um destino/tema, **só para uso pessoal** do Rafael
  (`uso_pessoal=true` é obrigatório; sem isso o pedido é recusado). São
  vídeos de terceiros sem licença comercial — nunca para anúncios (a rota
  de anúncio é `buscar_video_banco`). Retorna um id; o `status_pedido`
  entrega a lista com link de download de cada MP4, plataforma, autor,
  link original, duração, resolução, miniatura, nota estética e flags,
  com o aviso de uso pessoal. Leva 10–25 min (busca nas plataformas +
  análise de quadros)
- `entregar_post(titulo, legenda, conta?, imagens, agendar_para?, texto_alternativo?)`
  — entrega um post pronto (1–10 imagens por `pedido_id` de imagens já
  prontas ou por URL pública); retorna um id de post
- `status_post(id)` — acompanha o post: aguardando aprovação, publicado ou
  agendado (com o link), bloqueado ou recusado (com o motivo)

Pedidos idênticos em andamento (ou já prontos) retornam o mesmo id — sem
duplicar geração. `referencia_url` aceita a URL pública de uma imagem/vídeo
para manter a mesma personagem entre clipes.

## Estados do pedido

`pendente` (na fila, com posição) → `processando` → `pronto`. Se algo externo
impede a geração (limite de geração, token não ativado, créditos), o pedido
fica `bloqueado` com o motivo e volta pra fila sozinho quando o bloqueio
passa — nunca some nem fica "pendente para sempre". Falha definitiva vira
`erro` com o motivo. Resultados expiram após 7 dias (`expirado`).

## Como funciona

1. O Claude chama `pedir_*` → o pedido entra na fila deste servidor.
2. O Goldinho (worker, a cada ~3 min) consulta `/worker/pending`, reserva o
   pedido (`/worker/claim`), gera até 3 assets em paralelo e envia o
   resultado em `/worker/complete` — ou o motivo em `/worker/fail`.
3. O Claude chama `status_pedido(id)` e recebe o asset ou o estado real.

Buscas de vídeo de banco (`tipo='video_banco'`) seguem a mesma fila: o
worker roda `video_banco.py buscar` (consultas em pt-BR e inglês nas APIs
do Pexels e do Pixabay, filtros de duração/orientação/resolução, download
dos candidatos e extração de quadros), analisa as folhas de contato,
descarta os inadequados e conclui com `/worker/complete-multi` — vários
arquivos nomeados (MP4s + miniaturas, até 70 arquivos de até 200MB) mais
um `resultado` com os metadados de cada vídeo. Os arquivos são servidos em
`/files/{id}/{nome}` (só os nomes do resultado; fora da lista, 404) e o
`status_pedido` monta a lista completa, com até 10 miniaturas na conversa.
Um registro local de ids já baixados por destino evita repetir vídeos em
buscas futuras. As chaves das APIs vivem nas credenciais registradas
`custom.pexels`/`custom.pixabay` do Goldinho — nunca no servidor nem no
texto do pedido. Sem SQL nem variável nova no servidor.

Buscas sociais (`tipo='video_social'`, v1.5.0) seguem o mesmo desenho: o
worker roda `video_social.py buscar`, que descobre candidatos nas páginas
públicas de busca/tag do TikTok e de hashtag do Instagram (sem login —
nunca contorna login, captcha ou paywall; bloqueios viram avisos e, se
nenhuma plataforma responder, sai com código 5 `SEM_CANDIDATOS`), baixa
até `min(20, quantidade*3)` candidatos com yt-dlp (MP4 até 1080p de
altura, timeout de 120s por vídeo), filtra orientação e duração (3–90s),
extrai quadros e conclui com o mesmo `/worker/complete-multi`. A análise
visual descarta vídeos com pessoas em destaque, texto/marca d'água ou
baixa qualidade — o script nunca remove marca d'água nem edita o vídeo
para apagar texto. Um registro local (`tiktok:<id>`, `instagram:<code>`
por destino) evita repetir downloads. O `status_pedido` entrega a lista
com o aviso "Uso pessoal — vídeos de terceiros sem licença comercial;
não usar em anúncios".

Posts seguem o mesmo padrão, com uma trava a mais: o Claude chama
`entregar_post` → o post fica `pendente` (aguardando aprovação) → o Goldinho
consulta `/worker/posts/pending`, apresenta a prévia ao Rafael e, só com o
ok dele, publica ou agenda, reportando o resultado em
`/worker/posts/update` (`processando` → `pronto` com o link, ou
`bloqueado`/`erro` com o motivo). O Claude acompanha com `status_post(id)`.
Nada é publicado sem a aprovação do Rafael, e posts idênticos retornam o
mesmo id. Os posts vivem na mesma tabela da fila (`tipo='post'`), então a
v1.3.0 não pede SQL novo nem variável nova.

## Fila persistente (Supabase)

Com `SUPABASE_URL` + `SUPABASE_SERVICE_KEY` definidos, a fila e os arquivos
vivem no Supabase (Postgres + Storage) e sobrevivem a restarts e redeploys.
Sem essas variáveis, o servidor usa SQLite local (efêmero em hosts sem
disco). Para ativar: rode `supabase.sql` no SQL Editor do projeto e defina
as duas variáveis no serviço.

## Segurança

- Endpoint MCP protegido por OAuth 2.0 (senha de acesso do Rafael).
- Endpoints de worker protegidos por token próprio (tokens do cliente MCP
  são recusados ali).
- Segredos só via variáveis de ambiente — nada no código.

## Deploy (Render)

`render.yaml` define o serviço. Variáveis necessárias:
`GOLDINHO_ACCESS_PASSWORD`, `OAUTH_SIGNING_SECRET`, `WORKER_TOKEN`,
`MCP_BEARER_TOKEN` (opcional), `SUPABASE_URL` e `SUPABASE_SERVICE_KEY`
(opcionais, ativam a fila persistente).
