# tpf-lider - LeaderBot (Sprints E2-03 e E2-04)

Bot líder em Java (JDA). Cada `/registar` e cada mensagem do `#arquivo` recebe um LSN e é gravada em `registos.log` com fsync antes da resposta. Os registos juntam-se num chunk aberto, que é selado por tamanho ou por tempo, cifrado com AES-256-GCM e gravado em `selados/`.

No sprint E2-03, o líder também corre um hub WebSocket (porta 8765). As réplicas (projeto `tpf-replica`) ligam-se a este hub, provam a sua identidade com Ed25519 e enviam heartbeats. Cada chunk selado é enviado para R réplicas, e passa a `DURAVEL` quando chegam ACKs suficientes.

No sprint E2-04 o líder mantém as R cópias ao longo do tempo (reconciliador: reparação, excesso, desafios de posse e manifesto), lê registos a partir das réplicas (`/recuperar`) e consegue reconstruir-se do zero só com a `master.key` e o `replicas.txt` (recuperação total). Ver §15 a §22.

## Requisitos
- Java 17 ou superior (`java -version`)
- JDA em `lib/JDA-6.7.0-withDependencies.jar` (já incluído)
- Para os testes: `lib/junit-platform-console-standalone-1.11.3.jar` ([Maven Central](https://repo1.maven.org/maven2/org/junit/platform/junit-platform-console-standalone/1.11.3/junit-platform-console-standalone-1.11.3.jar))
- No Discord Developer Portal → **Bot**: o **Message Content Intent** tem de estar ativo
- No servidor: canal de texto `#arquivo` e cargo `admin-arquivo`

## 1. Configurar o token
Criar `Sprints/E2-tpf-lider/token.txt` só com o token do bot (sem aspas nem espaços).

## 2. Compilar e arrancar
Todos os comandos correm a partir da **raiz do repositório** (`SD-2026-2027`), porque o líder usa a pasta `Sprints/E2-tpf-lider/`.

**Compilar (todas as classes):**
```
javac -encoding UTF-8 -cp "Sprints/E2-tpf-lider/lib/*" -d Sprints/E2-tpf-lider/bin Sprints/E2-tpf-lider/src/tpf/*.java
```

**Executar (Windows; em Linux/macOS usar `:` em vez de `;`):**
```
java -cp "Sprints/E2-tpf-lider/bin;Sprints/E2-tpf-lider/lib/*" tpf.LeaderBot
```

**Com parâmetros alterados** (os `-D` vão **antes** do nome da classe):
```
java -Dtpf.chunkMaxBytes=8192 -Dtpf.selagemMs=2000 -cp "..." tpf.LeaderBot
```

## 3. Parâmetros (`Wire.java`)
| Constante | Valor por omissão | Propriedade `-D` | Significado |
|---|---|---|---|
| `CHUNK_MAX_BYTES` | 65536 | `tpf.chunkMaxBytes` | o chunk é selado quando os registos (sem padding) atingem este tamanho |
| `PAD_BYTES` | 4096 | `tpf.padBytes` | o chunk serializado é completado com zeros até um múltiplo deste valor |
| `SELAGEM_MS` | 5000 | `tpf.selagemMs` | o chunk é selado este tempo depois do seu 1.º registo |
| `RAJADA_TEXTO_BYTES` | 1000 | `tpf.rajadaTextoBytes` | tamanho do texto de cada registo sintético do `/rajada` |
| `MASTER_KEY_BYTES` | 32 | — | tamanho obrigatório da `master.key` |
| `PORTO` | 8765 | `tpf.porto` | porta do hub WebSocket |
| `PERIODO_HB_MS` | 2000 | `tpf.periodoHbMs` | intervalo entre heartbeats |
| `SUSPEITA_MS` | 6000 | `tpf.suspeitaMs` | tempo sem HB até a réplica ficar SUSPEITA |
| `MORTA_MS` | 10000 | `tpf.mortaMs` | tempo sem HB até a réplica ficar MORTA |
| `TOKEN_VALIDADE_MS` | 600000 | `tpf.tokenValidadeMs` | validade do token do `/replica-token` (10 min) |
| `R` | 3 | `tpf.r` | número de cópias pedidas de cada chunk |
| `W_MIN` | 2 | `tpf.wMin` | mínimo de ACKs para DURAVEL (junto com a maioria) |
| `ACK_TIMEOUT_MS` | 4000 | `tpf.ackTimeoutMs` | tempo de espera pelos ACK de uma ronda |
| `MAX_RONDAS` | 3 | `tpf.maxRondas` | número máximo de rondas de envio |
| `MARGEM_BYTES` | 65536 | `tpf.margemBytes` | espaço livre que tem de sobrar numa réplica, além do chunk |
| `ALFA` | 1.0 | `tpf.alfa` | peso do espaço livre na colocação |
| `BACKOFF_MIN_MS` / `BACKOFF_MAX_MS` | 1000 / 30000 | `tpf.backoffMinMs` / `tpf.backoffMaxMs` | espera da réplica antes de religar (duplica até ao máximo) |

## 4. Ficheiros gerados (em `Sprints/E2-tpf-lider/`, todos no `.gitignore`)
| Ficheiro | Conteúdo |
|---|---|
| `master.key` | 32 bytes aleatórios (`SecureRandom`), criado no 1.º arranque com permissões só do dono (`rw-------`). Se existir com outro tamanho, o líder recusa arrancar. |
| `registos.log` | uma linha por registo: `lsn;instante;autor;canal;texto` (texto em Base64). Escrito com `FileChannel.force(true)` antes de responder. No arranque, o líder continua a partir do último LSN deste ficheiro. |
| `eventos-lider.txt` | `instante;evento;detalhe`. Eventos `REGISTO`, `SELADO`, `ESTADO` (`<id> <antigo> -> <novo>`), `ERRO`, `STORE`, `ACK`, `ACK-REJEITADO`, `DURAVEL`, `SUBREPLICADO` e `RONDA`. |
| `selados/<chunkId>.bin` | texto cifrado do chunk (ver §6) |
| `selados/<chunkId>.hdr` | cabeçalho para abrir o chunk (ver §7) |
| `replicas.txt` | uma linha por réplica registada: `id;chavePublicaB64` (Ed25519, X.509). Escrito de forma atómica (temporário + ATOMIC_MOVE). |
| `catalogo.txt` | uma linha por chunk: `chunkId;lsnDe;lsnAte;tamanho;replicas;estado` (`replicas` = réplicas com ACK válido; `estado` = SELADO ou DURAVEL). Reescrito de forma atómica a cada alteração e lido no arranque. |

## 5. Formato binário do chunk (antes de cifrar) — `Chunk.serializar` / `Chunk.ler`
Big-endian, escrito com `DataOutputStream`:
```
int   n                                   número de registos
n vezes:
  long  lsn                               8 bytes
  int   len + len bytes UTF-8             instante (ISO-8601)
  int   len + len bytes UTF-8             autor
  int   len + len bytes UTF-8             canal
  int   len + len bytes UTF-8             texto
bytes 0x00 (padding) até o total ser múltiplo de PAD_BYTES
```
`Chunk.ler` lê o `n` e os `n` registos e ignora o padding que vem a seguir.

Selagem: por **tamanho**, quando o registo acabado de acrescentar faz o chunk atingir `CHUNK_MAX_BYTES` (é selado logo, por isso um chunk cheio tem um pouco mais de 64 KiB e fica com 69632 bytes depois do padding); por **tempo**, `SELAGEM_MS` depois do 1.º registo (`ScheduledExecutorService`). Depois de selado, o chunk não muda e o registo seguinte abre um novo.

## 6. Cifra — `ChunkCrypto`
```
salt   = 32 bytes aleatórios por chunk
nonce  = 12 bytes aleatórios por chunk
PRK    = HMAC-SHA256(chave = salt, MK)                    HKDF extract
DEK    = HMAC-SHA256(chave = PRK, "tpf-chunk-v1" || 0x01)  HKDF expand, 1 bloco = 32 bytes
AAD    = "tpf-v1" || keyVersion (int, 4 bytes) || salt || nonce      (keyVersion = 1)
.bin   = AES-256-GCM(DEK, nonce, AAD, chunk com padding)  →  ciphertext || tag (16 bytes)
chunkId = SHA-256(.bin) em hexadecimal (64 carateres)
```
Tamanho do `.bin` = tamanho com padding + 16 (ex.: 69632 + 16 = 69648).

`open` verifica, por esta ordem, e lança exceção na 1.ª falha:
1. SHA-256 do `.bin` == `chunkId`
2. `keyVersion` conhecida
3. tag GCM (falha se mudar um byte, o salt, o nonce, a keyVersion no AAD ou a master key)

## 7. Formato do `.hdr`
Uma linha de texto UTF-8:
```
keyVersion;salt;nonce
```
`keyVersion` em decimal; `salt` (32 bytes) e `nonce` (12 bytes) em Base64. Exemplo:
```
1;q8Zr…(44 carateres)…=;3vT1…(16 carateres)
```
Os ficheiros são gravados primeiro como `.tmp`, com fsync, e depois renomeados (`ATOMIC_MOVE`), para nunca ficar em `selados/` um ficheiro com o nome final incompleto.

## 8. Comandos (só no canal #arquivo)
| Comando | Parâmetros | Quem pode usar |
|---|---|---|
| `/registar` | `texto` (máx. 1500 carateres) | todos |
| `/rajada` | `n` (≥ 1), `intervalo_ms` (≥ 0) | `admin-arquivo` |
| `/estado` | — | todos |
| `/recuperar` | `de`, `ate` (≥ 0, `de` ≤ `ate`) | todos |
| `/config r` | `n` (≥ 1) | `admin-arquivo` |
| `/replica-token` | — | `admin-arquivo` |
| `/replica-remover` | `id` | `admin-arquivo` |

O `intervaloMs` da issue chama-se `intervalo_ms` porque o Discord só aceita nomes de parâmetros em minúsculas.

`/registar`, as mensagens do `#arquivo` e o `/rajada` passam todos pelo mesmo método `synchronized LeaderBot.registar(autor, canal, texto)`. Mensagens de bots e de outros canais são ignoradas.

`/rajada` responde logo (o Discord só espera 3 s) e injeta os `n` registos numa thread própria, para não bloquear a thread de eventos do JDA nem a thread do `selador`. No fim escreve no canal o intervalo de LSN.

## 9. Testes (`test/tpf/ChunkCryptoTest.java`)
```
javac -cp "Sprints/E2-tpf-lider/bin;Sprints/E2-tpf-lider/lib/junit-platform-console-standalone-1.11.3.jar" -d Sprints/E2-tpf-lider/bin-test Sprints/E2-tpf-lider/test/tpf/*.java
java -jar Sprints/E2-tpf-lider/lib/junit-platform-console-standalone-1.11.3.jar -cp "Sprints/E2-tpf-lider/bin;Sprints/E2-tpf-lider/bin-test" --select-class tpf.ChunkCryptoTest
```
(No IntelliJ: botão verde ao lado de `class ChunkCryptoTest`.) Cobrem: round-trip (memória e disco), padding múltiplo de 4096, sem texto em claro, byte alterado no `.bin`, salt / nonce / keyVersion diferentes e outra master key.

## 10. Verificar os critérios (QA)
1. `/registar ola` → responde `Registado com LSN x` e a linha `x;…` já está em `registos.log`.
2. Parar e voltar a arrancar → o próximo LSN é `x+1`.
3. Um registo → ~5 s depois aparece `SELADO` em `eventos-lider.txt` e um par `.bin`/`.hdr` em `selados/`.
4. `/rajada 500 0` → vários `SELADO` com `bytes=69632` (múltiplo de 4096) e um último, mais pequeno, por tempo.
5. `grep -r rajada Sprints/E2-tpf-lider/selados/` → não encontra nada. No Git Bash: `sha256sum selados/<id>.bin` dá o próprio `<id>`.
6. `java -cp "Sprints/E2-tpf-lider/bin" tpf.AbrirSelados` → abre todos os chunks e mostra os registos de cada intervalo de LSN do evento `SELADO`.

## 11. Questões de Reflexão

1. `Porque é que o token é necessário, se a réplica já se autentica com Ed25519? O que acontece se um token for intercetado nos 10 minutos de validade?`

A autenticação Ed25519 prova apenas que o cliente possui a chave privada correspondente à chave pública que apresentou, mas não prova que essa réplica está autorizada pelo administrador a entrar no sistema. Sem o token, qualquer atacante poderia gerar um par de chaves Ed25519 e registar-se livremente. O token de uso único funciona como autorização de entrada (bootstrapping de confiança) para o primeiro registo.
Se um token for intercetado durante os 10 minutos de validade e antes de ser usado, um atacante pode usá-lo para registar a sua própria chave pública antes da réplica legítima (que depois verá o token recusado por já ter sido consumido). O impacto fica limitado à janela de 10 minutos e a uma única réplica, e o administrador pode revogá-la de imediato com /replica-remover <id>.

2. `Porque é que a réplica assina o id e um prefixo juntamente com o nonce, e não apenas o nonce?`

Incluir o prefixo de domínio ("tpf-registo|") impede ataques de confusão entre protocolos (cross-protocol replay), garantindo que uma assinatura produzida neste desafio não pode ser reutilizada noutro contexto ou mensagem que use a mesma chave. Incluir o id vincula criptograficamente a identidade declarada ao desafio daquela sessão, impedindo que uma assinatura válida para um id seja reaproveitada ou substituída por outro id durante o registo.

3. `Porque é que o líder usa o id autenticado da ligação, e não o <id> escrito no ACK?`

O campo <id> dentro do payload do ACK é texto enviado livremente pelo cliente e pode ser forjado (uma réplica comprometida podia enviar um ACK com o id de outra réplica para falsificar cópias ou enganar o catálogo). O id associado à ligação WebSocket foi verificado criptograficamente por Ed25519 durante o desafio-resposta e mantido no servidor; ao exigir que o <id> do ACK coincida com o id autenticado da ligação, impede-se a falsificação de identidade (spoofing).

4. `Porque é que a réplica só envia o ACK depois do ATOMIC_MOVE?`

O ACK é a garantia que a réplica dá ao líder de que a cópia existe e sobrevive a uma falha. Se o ACK fosse enviado antes de o ficheiro estar completo no disco, e a réplica falhasse a meio da escrita, o líder contaria uma cópia que não existe (ou que está incompleta), e podia marcar como DURAVEL um chunk que só tem uma cópia real. Com ficheiro temporário + fsync + ATOMIC_MOVE, o ficheiro com o nome final ou não existe ou está completo; por isso, quando o ACK sai, a cópia é verdadeira.

5. `Porque é que a escolha e a reserva têm de estar na mesma secção sincronizada?`

Se a escolha e a reserva estivessem em passos separados, dois chunks selados ao mesmo tempo podiam ler o mesmo espaço livre, ambos achar que a réplica tem espaço e ambos reservar nela, ultrapassando a quota (condição de corrida "verificar e depois agir"). Com `reserveAndChoose` `synchronized`, o 2.º chunk só escolhe depois de o 1.º já ter somado o seu tamanho aos `reservados`, por isso vê o espaço livre real. O `RegistryCheck` mostra isto com 50 threads em simultâneo: nenhuma réplica passa a quota.

6. `Qual é o efeito de α?`

α diz quanto o espaço livre pesa na pontuação `livre^α / −ln(u)`. Com α = 0 todas as réplicas elegíveis têm a mesma probabilidade (≈ 25 % cada); com α = 1 a probabilidade é proporcional ao espaço livre (8 MB → ≈ 40 %, 2 MB → ≈ 10 %); com α = 2 as réplicas com mais espaço são ainda mais favorecidas (2 MB → ≈ 3 %). Como `u` vem de um hash do chunkId e do id da réplica, a escolha é sempre a mesma para o mesmo chunk e o mesmo estado.

7. `Porque é que um chunk é DURAVEL com max(W_MIN, ⌊R/2⌋+1) ACKs?`

A maioria (⌊R/2⌋+1) garante que mais de metade das cópias pedidas existem, por isso o chunk aguenta a falha de uma parte das réplicas. O W_MIN = 2 cobre os casos em que R é pequeno: com R = 1 ou R = 2 a maioria podia ser só 1, e com uma única cópia a falha de uma réplica perdia o chunk. Assim, uma cópia nunca chega para ser durável.

8. `Porque é que aqui não é preciso quórum de leitura?`

Só o líder escreve, e um chunk depois de selado nunca muda. O chunkId é o SHA-256 do próprio conteúdo, por isso não podem existir versões diferentes do mesmo chunk em réplicas diferentes. Qualquer cópia cujo SHA-256 seja igual ao chunkId é a cópia correta, por isso basta ler de uma única réplica e verificar o hash.

## 12. Réplicas (Sprint E2-03)

### Mensagens
| Mensagem | Sentido | Significado |
|---|---|---|
| `OLA;<id>;<pubB64>;<token>` | réplica → hub | 1.º registo (chave pública Ed25519 + token) |
| `OLA;<id>` | réplica → hub | réplica já registada |
| `DESAFIO;<nonceB64>` | hub → réplica | nonce de 32 bytes, novo em cada ligação |
| `PROVA;<id>;<assinaturaB64>` | réplica → hub | assinatura Ed25519 de `tpf-registo|<id>|<nonceB64>` |
| `SUB;<tópico>` | réplica → hub | só `tpf-r-<id>` e `tpf-ctl` |
| `PUB;tpf-lider;HB;<id>;<usados>;<quota>` | réplica → líder | heartbeat a cada 2 s |
| `PUB;tpf-lider;INVENTARIO;<id>;<chunkIds>` | réplica → líder | depois de cada ligação |
| `STORE;<chunkId>;<hdrB64>;<binB64>` | líder → `tpf-r-<id>` | chunk cifrado a guardar |
| `PUB;tpf-lider;ACK;<id>;<chunkId>;<sha256>` | réplica → líder | chunk gravado (depois do ATOMIC_MOVE) |

### Lançar N réplicas
1. No `#arquivo`, `/replica-token` uma vez por réplica nova (cada token só serve uma vez).
2. Compilar a réplica uma vez, a partir da raiz do repositório:
```
javac -encoding UTF-8 -cp "Sprints/E2-tpf-lider/lib/*" -d Sprints/E2-tpf-replica/bin Sprints/E2-tpf-replica/src/tpf/*.java
```
3. Para cada réplica, um terminal na sua própria pasta (a réplica cria `dados-<id>/` e `eventos-<id>.txt` na pasta onde corre):
```
cd Sprints/E2-tpf-replica
mkdir r1; cd r1
java -cp "../bin;../../E2-tpf-lider/lib/*" tpf.ReplicaService r1 ws://localhost:8765 8000000 <token>
```
Para r2, r3, … repetir com outra pasta e outro id. Nos arranques seguintes o token já não é preciso.

## 13. Concorrência
| Estrutura partilhada | Threads que a usam | Sincronização |
|---|---|---|
| `chunkAberto` (LeaderBot) | JDA, `rajada`, selador | métodos `synchronized` do LeaderBot |
| `ReplicaRegistry` (estado, usados, reservados) | hub (HB), `monitor-replicas`, selador (reserveAndChoose), `rondas`, JDA (/estado) | todos os métodos `synchronized`; escolher + reservar é uma só secção |
| `Catalog` (+ `catalogo.txt`) | selador (adicionar), hub (ACK), JDA (/estado) | métodos `synchronized`; ficheiro reescrito com ATOMIC_MOVE |
| `envios` (EscritaReplicada) | selador (enviar), hub (ACK), `rondas` (fim da ronda) | métodos `synchronized` |
| subscrições, ligações, tokens (PubSubHub) | hub, JDA (/replica-token, /replica-remover) | `ConcurrentHashMap` e métodos `synchronized` |

## 14. Experiências (E2-03)
| Exp. | O que se fez | Resultado |
|---|---|---|
| 4 | 3 réplicas e `/rajada 50 0` | (preencher) |
| 6 | só 2 réplicas vivas; depois só 1 | (preencher) |
| 7 | réplica com quota de 100000 bytes | (preencher) |
| 8 | ACK com o hash errado | (preencher) |
| 9 | ACK com o id de outra réplica | (preencher) |

---

# Sprint E2-04 — Manutenção da replicação, manifesto e recuperação

## 15. Ficheiros novos ou alterados
| Ficheiro | Onde | Conteúdo |
|---|---|---|
| `manifesto-versao.txt` | líder | última versão do manifesto publicada (escrita atómica) |
| `desafios.txt` | líder | `chunkId;inicio;comprimento;nonce;esperado`, `DESAFIOS_POR_CHUNK` desafios por chunk, calculados na selagem |
| `dados-<id>/manifesto.bin` | réplica | último `MANIFESTO` recebido (a mensagem inteira), só se a versão for superior à guardada |
| `eventos-lider.txt` | líder | eventos novos: `SUBREPLICADO`, `REPARACAO`, `EXCESSO`, `REMOVIDO`, `REGRESSO`, `MANIFESTO`, `POSSE_FALHOU`, `INTEGRIDADE`, `CONFIG`, `RECUPERACAO`, `MANIFESTO_IGNORADO`, `MANIFESTO_ACEITE`, `RECUPERADO` |
| `eventos-<id>.txt` | réplica | eventos novos: `INICIO` (com a quota, lido pelo ArquivoCheck), `REMOVIDO` |

## 16. Formato do manifesto
O manifesto é o catálogo completo, cifrado como se fosse um chunk (`ChunkCrypto.seal`: mesmo HKDF, AES-256-GCM e `aad`). O seu `chunkId` é o SHA-256 do texto cifrado.

Texto em claro (`Catalog.paraManifesto(versao)`), UTF-8:
```
tpf-manifesto-v1;<versao>
<chunkId>;<lsnDe>;<lsnAte>;<tamanho>;<replicas>;<estado>      (uma linha por chunk, igual ao catalogo.txt)
```
A **versão vai duas vezes**: no campo `<versao>` da mensagem (em claro, para a réplica decidir se guarda) e **dentro do texto cifrado** (1.ª linha). Só a de dentro está protegida pela tag GCM. Na recuperação total, o líder exige que as duas sejam iguais: assim uma réplica não consegue pegar num manifesto antigo (que autentica) e anunciá-lo com uma versão mais alta (`MANIFESTO_IGNORADO;…;forjado`).

A versão é um inteiro crescente: `nova = max(versão guardada, maior versão anunciada nos HB) + 1`, gravada em `manifesto-versao.txt` antes de ser enviada (`Reconciler.publicarManifesto`).

## 17. Mensagens novas (E2-04)
Texto, campos separados por `;`, bytes em Base64. `<pedido>` é gerado pelo líder e serve para associar a resposta ao pedido e descartar respostas atrasadas. Em `tpf-lider` o hub só aceita `DATA`, `INVENTARIO` e `POSSE` cujo `<replica>` seja o id autenticado da ligação.

| Mensagem | Sentido | Significado |
|---|---|---|
| `FETCH;<pedido>;<chunkId>` | líder → `tpf-r-<id>` | pede um chunk |
| `DATA;<replica>;<pedido>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>` | réplica → líder | resposta ao FETCH (sem resposta se não tiver o chunk) |
| `DELETE;<chunkId>` | líder → `tpf-r-<id>` | apaga `.bin` e `.hdr` |
| `MANIFESTO;<versao>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>` | líder → `tpf-r-<id>`; réplica → líder | manifesto cifrado; a réplica devolve-o tal como o guardou |
| `MANIFESTO?;<pedido>` | líder → `tpf-ctl` | pede o manifesto guardado (recuperação total) |
| `INVENTARIO?;<pedido>` | líder → `tpf-r-<id>` / `tpf-ctl` | pede a lista de chunks |
| `INVENTARIO;<replica>;<pedido>;<n>;<chunkId>,…` | réplica → líder | lista de chunks (`<pedido>` = `-` no envio espontâneo depois de cada ligação) |
| `POSSE?;<pedido>;<chunkId>;<inicio>;<comprimento>;<nonce>` | líder → `tpf-r-<id>` | desafio de posse |
| `POSSE;<replica>;<pedido>;<sha256hex>` | réplica → líder | `SHA-256(nonce ‖ bytes[inicio, inicio+comprimento))` |
| `HB;<replica>;<usados>;<quota>;<versaoManifesto>` | réplica → líder | o HB passa a levar a versão do manifesto guardado |

## 18. Parâmetros novos
| Constante | Valor | Propriedade `-D` |
|---|---|---|
| `RECONCILIACAO_MS` | 5000 | `tpf.reconciliacao` |
| `MANIFESTO_MS` | 30000 | `tpf.manifesto` |
| `ESPERA_MANIFESTO_MS` | 10000 | `tpf.esperaManifesto` |
| `REPARACOES_POR_RONDA` | 20 | `tpf.reparacoes` |
| `DESAFIOS_POR_CHUNK` / `DESAFIO_BYTES` | 8 / 1024 | — |
| Falhas 1–6 | desligadas | `tpf.falha1` … `tpf.falha6` (`=true`) |

**Porque `MANIFESTO_MS` = 30 s.** O manifesto é publicado **sempre que o catálogo muda** (na ronda seguinte, ou seja, até `RECONCILIACAO_MS` = 5 s depois). Por isso `MANIFESTO_MS` não decide quanto do catálogo se perde numa falha do líder: serve só para refrescar as réplicas que não estavam vivas na última publicação (as que regressam ou acabaram de entrar). Cada publicação custa um `seal` do catálogo inteiro e uma mensagem do tamanho do catálogo por réplica viva, e gasta uma versão. Com 30 s, uma réplica que regressa fica atualizada em ≤ 30 s, o custo é baixo, e 30 s está bem abaixo do tempo que normalmente passa até uma falha do líder. Um valor muito menor (p. ex. 1 s) só gastava rede e versões sem ganho de durabilidade; um valor muito maior deixava réplicas que regressaram com manifestos antigos durante muito tempo.

## 19. Janela de durabilidade
Um registo só sobrevive à perda total do disco do líder se o seu chunk já for `DURAVEL` (está em ≥ `max(W_MIN, ⌊R/2⌋+1)` réplicas) e esse estado já estiver num manifesto guardado nas réplicas. Até lá, só existe no `registos.log` do líder:

| Fase | Duração máxima (valores por omissão) |
|---|---|
| chunk aberto até ser selado (por tempo) | `SELAGEM_MS` = 5 s |
| selado, à espera dos ACK da 1.ª ronda | `ACK_TIMEOUT_MS` = 4 s |
| **total (caso normal)** | **≈ 9 s** |
| pior caso, com réplicas a falhar (até `MAX_RONDAS` rondas) | 5 + 3 × 4 = 17 s |
| + publicação do manifesto com o chunk DURAVEL | ≤ `RECONCILIACAO_MS` = 5 s |

Na prática, com as réplicas vivas o ACK chega em milissegundos e a janela é ≈ `SELAGEM_MS`. No 11(e) os registos perdidos são os do chunk aberto mais os de um chunk selado que ainda esperava ACK.

## 20. Recuperação total (`Recovery.recuperarTudo`, Pessoa D)
**Quando:** no arranque do `LeaderBot`, se existe `master.key` mas não existe `catalogo.txt` (`LeaderBot.main`, decidido **antes** de `MasterKey.carregarOuGerar`, que criaria uma chave nova). Corre antes de ligar ao Discord, por isso ninguém consegue registar durante a recuperação.

**Passos (e onde estão no código):**
1. `new LeaderBot(mk, log, true)`: arranca o hub (aceita as réplicas de `replicas.txt`) mas **não** inicia o reconciliador. Se o iniciasse, o `onInventario` mandava `DELETE` de tudo o que as réplicas têm, porque o catálogo ainda está vazio.
2. Espera pelo 1.º HB (as réplicas religam-se com backoff) e depois, durante `ESPERA_MANIFESTO_MS`, publica `MANIFESTO?` em `tpf-ctl` (repetido a cada `PERIODO_HB_MS`, para apanhar réplicas que se liguem a meio). Cada `MANIFESTO` que chega vai para `Recovery.onManifesto` (via `LeaderBot.onMensagemLider`, `case "MANIFESTO"`), que guarda um por réplica.
3. Abre **todos** com a master key (`abrirManifesto` → `ChunkCrypto.open`: SHA-256 = chunkId, depois tag GCM) e confirma a versão cifrada (`Catalog.versaoDoManifesto`). Regista `MANIFESTO_IGNORADO;<réplica>;v<n>;<motivo>` com motivo `adulterado`, `forjado`, `antigo` ou `mesma versão`.
4. Aceita o válido com a **versão mais alta** (`MANIFESTO_ACEITE`). Com `-Dtpf.falha5=true` aceita o **primeiro que chegou** e autentica (Falha 5).
5. `catalog.deManifesto` (reescreve `catalogo.txt` de forma atómica) → `reconciler.garantirVersaoAcimaDe(v)` (a próxima versão fica acima da recuperada) → `reconciler.iniciar()` → `INVENTARIO?` em `tpf-ctl`; cada resposta vai para `Reconciler.onInventario`.
6. `pedirChunk` (Pessoa C: hash antes de decifrar, uma réplica de cada vez) para todos os chunks do catálogo, por ordem de LSN.
7. `RegistoLog.substituir` reescreve `registos.log` (temporário + fsync + ATOMIC_MOVE) e põe o próximo LSN a seguir ao maior LSN do catálogo (nunca reutiliza um LSN). Regista `RECUPERADO;<lsnDe>;<lsnAte>;<n>`.

**O que se perde:** os registos que ainda não estavam num chunk DURAVEL publicado num manifesto (§19), ou seja, o chunk aberto e os selados sem `DURAVEL`. Também se perdem `selados/` (a reparação passa a usar `FETCH`) e `desafios.txt` (os chunks antigos deixam de ser desafiados; os novos voltam a ter desafios).

**Teste sem Discord:** `tpf.RecuperacaoCheck` arranca o líder real (sem JDA) com réplicas reais. Os resultados que obtivemos:

| Caso | Resultado |
|---|---|
| normal (3 réplicas, 90 registos) | `MANIFESTO_ACEITE v2`, `RECUPERADO;1;90;90`, `registos.log` idêntico byte a byte, próximo LSN 91 |
| variante: `manifesto.bin` antigo (v2) em r1 | v2 `antigo` ignorado, aceite v3, 90/90 |
| forjado: v999 declarada com conteúdo v2 / um byte mudado | `forjado (versão cifrada = 2)` e `adulterado (não autentica)`, aceite v3, 90/90 |
| Falha 5, manifesto antigo (v1) em 2 réplicas | aceita v1 → só recupera LSN 1–45; os chunks 46–90 não estão no catálogo e as réplicas recebem `DELETE` (`REMOVIDO`): **perda permanente** |

## 21. ArquivoCheck
Lê só ficheiros (pode correr depois de tudo parado):
```
java -Dref=<cópia da pasta do líder antes de a apagar> -cp Sprints/E2-tpf-lider/bin tpf.ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]
```
- `<pastaReplica>`: `dados-<id>/`, a pasta onde a réplica correu (ex.: `Sprints/E2-tpf-replica/r1`), ou a pasta com todas (ex.: `Sprints/E2-tpf-replica`).
- `falhas.txt`: uma linha `<replica>;<instante>` por falha injetada (instante ISO-8601 em UTC, como nos eventos, ex.: `r1;2026-12-08T11:25:06Z`). Escreve-se à mão no momento do `kill`, por exemplo com `echo "r1;$(date -u +%Y-%m-%dT%H:%M:%SZ)" >> falhas.txt` no Git Bash.
- `-Dref`: execução de referência. Antes de apagar o disco do líder (11(a), 11(e)), **copiar a pasta do líder** (`cp -r Sprints/E2-tpf-lider ref-11e`). Sem `-Dref`, a referência é a própria pasta do líder.
- `-Dtpf.r=<R>` se R não for 3; `-Dquota.<id>=<bytes>` se faltar o evento `INICIO`.
- Termina com código 1 se houver registos DURAVEL perdidos ou texto em claro nas réplicas.

| Secção | O que mostra |
|---|---|
| 1. Durabilidade | LSN da referência que faltam no `registos.log` final, separados em nunca selados, selados sem `DURAVEL`, DURAVEL sem manifesto publicado (ficou DURAVEL depois do último `MANIFESTO` da referência, ver §19) e DURAVEL e publicado (este tem de ser 0) |
| 2. Replicação final | por chunk, as réplicas que o têm **de facto** (`.bin` na pasta) e as do catálogo; contagens < R, = R, > R; chunks órfãos |
| 3. Ocupação | por réplica, bytes usados (soma dos `.bin`), quota (evento `INICIO`) e %; desvio-padrão das % |
| 4. Reparações | por falha do `falhas.txt`: tempo até `MORTA`, até ao 1.º `REPARACAO` e até ao último `ACK` dessas reparações; nº de chunks reparados |
| 5. Zero-knowledge | procura em todos os ficheiros das réplicas qualquer sequência de 9 bytes (> 8 carateres) de um texto do `registos.log` |
| 6. Integridade | `INTEGRIDADE` e `POSSE_FALHOU` por réplica |

## 22. Concorrência (E2-04)
| Estrutura partilhada | Threads que a usam | Mecanismo |
|---|---|---|
| `Catalog` (+ `catalogo.txt`) | hub (ACK, INVENTARIO), `reconciliador`, selador, JDA (`/estado`, `/recuperar`), arranque (`deManifesto`) | todos os métodos `synchronized`; cada alteração reescreve o ficheiro de forma atómica dentro do lock |
| `Reconciler.versao`, `alteracoesPublicadas` | `reconciliador`, JDA (`/estado`), arranque (`garantirVersaoAcimaDe`) | métodos `synchronized` |
| `Recovery.pendentes` (FETCH à espera de DATA) | quem chama `pedirChunk` (JDA, `reconciliador`, arranque), hub (`onData`) | `ConcurrentHashMap` + `CompletableFuture` (o `remove` faz com que cada resposta seja entregue uma só vez; respostas atrasadas são descartadas) |
| `Recovery.manifestosRecebidos` | hub (`onManifesto`), arranque (`recuperarTudo`) | `ConcurrentHashMap.putIfAbsent` + flag `volatile aRecolherManifestos` |
| `Reconciler.possesPendentes` | `reconciliador`, hub (`onPosse`) | `ConcurrentHashMap` + `CompletableFuture.orTimeout` |
| `RegistoLog` (LSN, `registos.log`) | JDA, `rajada`, arranque (`substituir`) | métodos `synchronized` |
| `Wire.R` | JDA (`/config r`), todas as outras | `volatile` |

**Como o reconciliador não lê o catálogo a meio de um ACK.** O `onAck` (thread do hub) altera o catálogo com `catalog.confirmar`, que é `synchronized` e faz tudo de uma vez: acrescenta a réplica, muda para `DURAVEL` e grava o ficheiro. O reconciliador nunca percorre o mapa interno: chama `catalog.todos()`, também `synchronized`, que devolve cópias imutáveis (`Catalog.Info`). Por isso vê cada linha ou antes ou depois do ACK, nunca a meio. O `publicarManifesto` lê `catalog.alteracoes()` antes de serializar: se um ACK chegar entre as duas chamadas, o contador já mudou e o manifesto é publicado outra vez na ronda seguinte. O `copiasNaoMortas` copia as réplicas com o lock do catálogo e só depois consulta o `ReplicaRegistry`, para nunca segurar dois locks ao mesmo tempo (sem risco de deadlock).

## 23. Experiências da parte D
Em todas: compilar líder e réplicas, lançar as réplicas cada uma na sua pasta (§12) e **guardar no fim as pastas e o `falhas.txt`**.

**11(a) Figura 4.** Arrancar o líder com `-Dtpf.selagemMs=60000` (para os LSN 91–95 ficarem no chunk aberto). 4 réplicas (A = r1). `/rajada 90 0` → esperar ~65 s (selado, DURAVEL, manifesto v1 em todas) → `kill -9` da r1 e anotar em `falhas.txt` → esperar a reparação (`REPARACAO` + `ACK`) → `/rajada 5 0` → logo a seguir parar o líder (`Ctrl+C`), `cp -r Sprints/E2-tpf-lider ref-11a`, apagar tudo menos `master.key` e `replicas.txt` → arrancar o líder **e** a r1 → esperado: `MANIFESTO_IGNORADO;r1;v1;antigo`, `RECUPERADO;1;90;90`, `EXCESSO`/`REMOVIDO` (DELETE da cópia a mais de r1), ArquivoCheck mostra LSN 91–95 em "nunca selados".

**11(e) Falha do líder.** `/rajada 300 100` e a meio `kill -9` do líder → `cp -r` da pasta → apagar tudo menos `master.key` e `replicas.txt` → arrancar → contar os registos perdidos (`ArquivoCheck -Dref=…`) e confirmar que são os do chunk aberto ou de um chunk à espera de ACK (§19).

**11(e) variante.** Guardar a meio da experiência uma cópia de `dados-r1/manifesto.bin`; antes de recuperar, pôr essa cópia antiga no lugar da atual → esperado: `MANIFESTO_IGNORADO;r1;v<antiga>;antigo` e aceite a mais alta.

**Falha 5.** Igual à variante, mas com o manifesto antigo em todas as réplicas menos uma e o líder com `-Dtpf.falha5=true` → aceita o antigo, recupera menos registos e os chunks que não estão nesse catálogo recebem `DELETE`.

**Verificação final:** ArquivoCheck sobre as pastas de todas as experiências: 0 registos duráveis perdidos e 0 texto em claro (exceto na Falha 5, onde a perda é o objetivo).

## 24. Resultados (tabelas da secção 13 da issue)

As experiências 11(a), 11(e), 11(e) variante e Falha 5 são da Pessoa D. As falhas 2, 3 e 6 foram corridas sem Discord: `tpf.RecuperacaoCheck fase1` com 4 réplicas novas, 60 registos e `SELAGEM_MS` = 3 s, numa pasta isolada. As restantes vêm dos relatórios das Pessoas B e C.

**Métricas de desempenho**
| Métrica | Valor | Experiência |
|---|---|---|
| Tempo de deteção (falha → `MORTA`) | 9,2 s (`SUSPEITA` a +5,2 s) | 11(a), falha da réplica A |
| Tempo até à 1.ª reparação (falha → 1.º `REPARACAO`) | 9,3 s (na mesma ronda da `MORTA`) | 11(a) |
| Tempo até repor R (falha → último `ACK`) | 9,3 s | 11(a) |
| Chunks reparados | 1 (11(a)); 11(c): 7, 7 e 20 chunks nas réplicas A, B e C, todos repostos até R | 11(a), 11(c) |
| Tempo da recuperação total (arranque → `RECUPERADO`) | 21,7 s (11(e)); 20,9 s (11(a)) | 11(e), 11(a) |
| Registos recuperados / perdidos | 181 / 67 (11(e)); 90 / 5 (11(a)) | 11(e), 11(a) |
| Desvio-padrão da ocupação (α = 0 / 1 / 2) | 19,8 / 13,5 / 7,3 pontos (ocupação média 75,1 / 82,5 / 90,8 %) | 11(b) |
| Chunks com 3 cópias antes do 1.º `SUBREPLICADO` (α = 0 / 1 / 2) | 34 / 41 / 43 | 11(b) |
| Tempo de convergência após `/config r` | `/config r 2`: 1.º `EXCESSO` a 0,76 s, último `REMOVIDO` a 1,75 s (14 chunks, 42 → 28 cópias) | 11(d) |

**Cenários de falha**
| Cenário | Escritas aceites durante a falha | Menor nº de cópias de um chunk | Registos perdidos | Quem detetou e quando | Reposição automática? |
|---|---|---|---|---|---|
| 11(a) Figura 4 | 5 (LSN 91–95, com A MORTA) | 2 (A morta, antes da reparação) | 5 (LSN 91–95, nunca selados) | réplica A: líder (HB) → MORTA a +9,2 s; líder: recuperação total no arranque (`RECUPERADO` 20,9 s depois) | sim: reparação para B a +9,3 s; v4 de A ignorado; excesso removido de A |
| 11(c) falha de réplica | sim (carga contínua `/rajada 300 100` durante as 3 falhas) | 2 (uma réplica MORTA de cada vez, até à reparação) | 0 | líder (heartbeat): `SUSPEITA` → `MORTA`, sucessivamente em A, B e C | sim: `REPARACAO` até R; no regresso, `REGRESSO` + `EXCESSO`/`REMOVIDO`; fim com 28 DURAVEL, 0 < R, 0 > R (manifesto v47) |
| 11(e) falha do líder | 0 (sem líder não há escritas; o `/rajada 300 100` parou no LSN 248) | 3 (todos os chunks com R cópias) | 67: 22 nunca selados (227–248) + 45 DURAVEL sem manifesto (182–226) | recuperação total no arranque: `RECUPERADO;1;181;181` 21,7 s depois | sim: manifesto v17 aceite, catálogo e `registos.log` reconstruídos, próximo LSN 249 |
| 11(e) variante | 0 (só arranque) | 3 | 0: `RECUPERADO;1;181;181`, igual à referência | recuperação total: `MANIFESTO_IGNORADO;B;v11;antigo` (o `manifesto.bin` de B foi trocado pela cópia v11) | sim: aceite a v20 de D, as três cópias de cada chunk mantidas |
| 11(f) adulteração | — (adulteração feita depois de `/rajada 300 50`) | 2 cópias válidas nos chunks atingidos, até à reparação | 0 (`/recuperar 1 300` devolve os 300) | B (1 byte mudado num `.bin`): `INTEGRIDADE` no `/recuperar`; C (dois `.bin` trocados): 2 `POSSE_FALHOU`; D (3 chunks apagados): 3 `POSSE_FALHOU` | sim: a leitura passa à réplica seguinte; `REPARACAO` dos 5 chunks de C e D |
| Falha 1 (sem reserva) | iguais às do 11(b) α = 1 | 2 (6 chunks com 2/3, como sem a falha) | 0 | — (sem diferença mensurável: 0 rejeições por quota, nenhuma réplica acima de 100 %) | — | 
| Falha 2 (chunkId sobre o claro) | 60 (no `registos.log` do líder) | **0**: as 4 réplicas recusam todos os STORE (`ERRO;STORE … recusado: SHA-256 do .bin é …`) | 0 enquanto o líder vive, **todos (60)** se o líder perder o disco: os 2 chunks ficam SELADO, nunca DURAVEL | réplicas (ao receber o STORE) e líder (15 `SUBREPLICADO`, 4 `RONDA`) | não: a reparação também falha, porque o hash dos bytes não confere com o chunkId (`ERRO`) |
| Falha 3 (ACK antes de gravar) | 60 | **1 real**: o ACK falso de C foi o 1.º, e o chunk ficou `DURAVEL` com "2 cópias" quando só A o tinha (durante 5 ms, até ao ACK de D) | 0 (A, D e depois B tinham-no) | líder: `POSSE_FALHOU;…;C` 7,6 s depois do ACK falso; C → `MORTA` a +9,5 s | sim: cópia retirada do catálogo, `REPARACAO` para B a +13,6 s (a 1.ª foi para a própria C, ainda `SUSPEITA`) |
| Falha 4 (conta só VIVA) | — | 3 (A só esteve ~3,9 s `SUSPEITA`, sem chegar a `MORTA`) | 0 | o reconciliador trata `SUSPEITA` como indisponível: 2 `SUBREPLICADO` | sim, mas desnecessária: 2 `REPARACAO` antecipadas e, no regresso de A, 2 `EXCESSO`/`REMOVIDO` |
| Falha 5 (primeiro manifesto) | 0 (só arranque) | 0 para os chunks 91–136 e 137–181 (apagados de todas as réplicas) | **91 DURAVEL (LSN 91–181), permanentes** | ninguém: com `-Dtpf.falha5=true` o líder aceitou a v11 de B (1.ª a chegar) e registou `MANIFESTO_IGNORADO;D;v21;mais recente, não escolhido`; só o ArquivoCheck deteta a perda | não: o `onInventario` mandou `DELETE` dos 2 chunks que a v11 não conhece (6 `REMOVIDO`); `RECUPERADO;1;90;90` |
| Falha 6 (nonce a zero) | 60 | 3 | 0 | ninguém em funcionamento: tudo DURAVEL, 0 texto em claro; só se vê nos `.hdr` (nonce `AAAAAAAAAAAAAAAA` em todos os chunks) | — (ver nota abaixo) |

**Nota sobre a Falha 6.** Aqui o nonce fixo não se torna explorável porque cada chunk tem um `salt` aleatório de 32 bytes, e por isso uma chave própria (`DEK = HKDF(MK, salt)`): o par (chave, nonce) continua a não se repetir. Com uma chave fixa por chunk, ou com o salt também fixo, dois chunks cifrados com a mesma chave e o mesmo nonce teriam o mesmo keystream do CTR. O XOR dos dois textos cifrados dava o XOR dos textos em claro, e a chave de autenticação do GCM ficava exposta, o que permitia forjar tags. A defesa em profundidade (salt por chunk) é o que salva o sistema desta falha.

**Mais pormenores das experiências das Pessoas B e C**

| 11(b) colocação (quotas 4 / 1 / 2 / 3 MB, `/rajada 400 50` até ao 1.º `SUBREPLICADO`) | α = 0 | α = 1 | α = 2 |
|---|---|---|---|
| Rajada do 1.º `SUBREPLICADO` | 5.ª | 6.ª | 7.ª |
| Chunks com 3 cópias antes dele | 34 | 41 | 43 |
| Ocupação A / B / C / D | 50,2 / 93,4 / 95,5 / 61,3 % | 61,6 / 93,4 / 95,3 / 79,8 % | 78,8 / 91,0 / 96,5 / 97,0 % |
| Média / desvio-padrão | 75,1 % / 19,8 | 82,5 % / 13,5 | 90,8 % / 7,3 |
| Pior caso de subreplicação | 2/3 | 2/3 | 1/3 (3 chunks só SELADO) |

Quanto maior o α, mais a escolha favorece as réplicas com mais espaço livre: A e D recebem mais enquanto B e C ainda têm espaço, e cabem mais dados antes de faltar uma 3.ª réplica. Em contrapartida, com α = 2 as réplicas enchem quase ao mesmo tempo, e no fim só A é elegível (3 chunks com 1 cópia, abaixo do mínimo DURAVEL).

**11(d).** `/config r 2` com 14 chunks: 14 `EXCESSO` + 14 `REMOVIDO` em 1,75 s, todos em B (6) e C (8), as réplicas com menos espaço livre. Depois entrou a réplica E (10 MB) com R = 2: recebeu 13 dos 14 chunks novos (92,9 %), porque tinha ~55 % do espaço livre total. Os chunks antigos não foram movidos para E (não há rebalanceamento).

## 25. Questões de reflexão (E2-04)

1. **Porque é que é o catálogo, e não as réplicas, que torna os dados recuperáveis? O que se perdia se só existissem os chunks?**
   Os chunks nas réplicas são só bytes cifrados com nome = hash. Sem o catálogo não se sabe que LSN tem cada chunk, por que ordem vêm, se um chunk é atual ou lixo (já devia ter sido apagado), nem quantas cópias devia haver. Também não se distinguiria um chunk legítimo de um que uma réplica inventou e cifrou com outra chave. O catálogo (guardado nas réplicas dentro do manifesto, cifrado e autenticado) é o índice que transforma "um monte de ficheiros" num registo ordenado de LSN 1..n: é com ele que o `recuperarTudo` sabe o que pedir e por que ordem.

2. **Na Figura 4, o que acontece a c1 quando A regressa em t = 62 s com o manifesto v1? Porque é ignorado o v1 e o que impede uma réplica de fazer passar um manifesto falso?**
   Na nossa 11(a): A tinha c1 (LSN 1–90) e o manifesto v4. Morreu, c1 foi reparado para B (v5) e, na recuperação total, chegaram v7 de B, C e D e v4 de A. Resultado: `MANIFESTO_IGNORADO;A;v4;antigo`, `MANIFESTO_ACEITE;B;v7`, `RECUPERADO;1;90;90`, depois `EXCESSO;c1;4` e `REMOVIDO;c1;A` (A apagou o chunk, `usados=0`), e o catálogo final ficou com `B,C,D`. As outras réplicas têm uma versão mais alta, por isso o `recuperarTudo` aceita a mais alta que autentica e regista o antigo como `MANIFESTO_IGNORADO;<réplica>;v<n>;antigo`. Quando A envia o `INVENTARIO`, o `onInventario` acrescenta A às cópias de c1. c1 fica com R + 1 cópias e o `removerExcesso` envia `DELETE` à réplica com menos espaço livre. Um manifesto falso não passa por três razões. Primeiro, só quem tem a master key consegue produzir um texto cifrado cuja tag GCM confira. Segundo, o `chunkId` tem de ser o SHA-256 do texto cifrado. Terceiro, a versão está dentro do texto cifrado e tem de ser igual à declarada (`forjado`). Uma réplica pode, quando muito, devolver um manifesto antigo verdadeiro, e esse perde para a versão mais alta das outras.

3. **Que informação dá o manifesto v3 a uma réplica que o guarde?** (modelo zero-knowledge)
   Só metadados: a versão (em claro), o tamanho aproximado do catálogo (o tamanho do texto cifrado cresce com o número de chunks) e quando é que o catálogo mudou (quando chega uma versão nova). Não sabe que chunks existem, onde estão, nem os LSN, porque isso está cifrado com AES-256-GCM e uma chave derivada da master key, que a réplica não tem.

4. **Porque é que o `chunkId` é calculado sobre o texto cifrado? (Falha 2)**
   Por três razões. Primeiro, porque **a réplica tem de o conseguir verificar sem a chave**: quando recebe um STORE, calcula o SHA-256 do `.bin` e compara-o com o `chunkId` antes de enviar o ACK. Com o hash do texto cifrado, qualquer pessoa verifica a integridade dos bytes sem saber o que lá está. É isto que torna possíveis o ACK com hash, o `FETCH` verificado antes de decifrar e o `INTEGRIDADE` do `/recuperar`. Segundo, por **zero-knowledge**: um hash do texto em claro seria uma impressão digital do conteúdo. Uma réplica que adivinhe um registo podia confirmar o palpite, e dois chunks com o mesmo conteúdo teriam o mesmo nome. Terceiro, porque o nome passa a ser **autocertificado**: não pode haver duas versões do mesmo chunk.
   A Falha 2 confirma isto na prática. Com `-Dtpf.falha2=true`, as 4 réplicas recusaram todos os STORE (`ERRO;STORE … recusado: SHA-256 do .bin é …`), nenhum ACK chegou e os 2 chunks ficaram SELADO, com 0 cópias e nunca DURAVEL (15 `SUBREPLICADO`). A reparação também falhou, porque o líder verifica o hash antes de reenviar. Os 60 registos ficaram só no disco do líder.

5. **Mostrar no código onde é construído o `aad`, onde se verifica o hash antes de decifrar e como o `recuperarTudo` escolhe a versão mais alta.**
- `aad`: `ChunkCrypto.aad(keyVersion, salt, nonce)` = `"tpf-v1" ‖ keyVersion ‖ salt ‖ nonce`, usado em `seal` e `open` (`c.updateAAD(...)`).
- Hash antes de decifrar: `Recovery.pedirChunkDetalhado` chama `hashConfere` (SHA-256 dos dados = chunkId) **antes** de `ChunkCrypto.open`. Se falhar, regista `INTEGRIDADE` e passa à réplica seguinte. O próprio `ChunkCrypto.open` volta a verificar o hash antes do `doFinal`.
- Versão mais alta: `Recovery.recuperarTudo` ordena os manifestos recebidos por versão decrescente, abre todos com `abrirManifesto`, descarta os que não autenticam ou cuja versão cifrada (`Catalog.versaoDoManifesto`) é diferente da declarada, e aceita o primeiro válido. Com a Falha 5 ordena por ordem de chegada.

6. **Que inconsistência podia haver se o reconciliador lesse o catálogo durante um `ACK`?**
   No líder há pelo menos duas threads a mexer no catálogo ao mesmo tempo: a do hub, que trata dos ACK (acrescenta a cópia e marca DURAVEL), e a do reconciliador (conta cópias, remove o excesso e serializa o manifesto). Sem sincronização podia acontecer:
   - uma `ConcurrentModificationException` a meio da ronda;
   - uma contagem a meio de ser atualizada (por exemplo, a cópia já acrescentada e o estado ainda SELADO), que levava a reparar ou remover uma cópia que não devia;
   - um manifesto que não corresponde a nenhum estado real do catálogo.

   Evitámos isto de cinco maneiras. Todos os métodos do `Catalog` são `synchronized` sobre o mesmo objeto, o que dá exclusão mútua e *happens-before* entre threads, e o `confirmar` faz numa só operação o "acrescentar + DURAVEL + gravar o ficheiro". O `todos()` devolve cópias imutáveis (`Info`), e o reconciliador percorre-as sem segurar o lock, por isso os ACK não ficam bloqueados durante a ronda. O `paraManifesto()` serializa dentro do lock. O `alteracoes()` é lido antes de serializar: se chegar um ACK entre as duas chamadas, o manifesto volta a ser publicado na ronda seguinte. O `copiasNaoMortas` copia as réplicas com o lock do catálogo e só depois consulta o `ReplicaRegistry`, por isso nunca segura dois locks ao mesmo tempo (sem deadlock). Por fim, as rondas são periódicas e idempotentes: uma decisão tomada com uma cópia ligeiramente desatualizada é corrigida na ronda seguinte.

7. **Porque é que as cópias em réplicas `SUSPEITA` contam? (Falha 4)**
   `SUSPEITA` é uma janela de tolerância: a réplica falhou heartbeats durante `SUSPEITA_MS`, mas pode ser só um atraso (GC, rede, carga). Os seus chunks continuam no disco. Se o reconciliador reparasse logo, criava cópias a mais que teria de apagar quando a réplica voltasse, e gastava rede e disco para nada. Na experiência com `-Dtpf.falha4=true`, a réplica A esteve ~3,9 s `SUSPEITA` sem chegar a `MORTA`. Sem a falha não houve reparações. Com a falha houve 2 `SUBREPLICADO` e 2 `REPARACAO` antecipadas, e, no regresso de A, 2 `EXCESSO` e 2 `REMOVIDO`. O preço de contar `SUSPEITA` é que, se a réplica estiver mesmo morta, a reparação só começa em `MORTA_MS` (10 s): na 11(a), a `REPARACAO` saiu a +9,3 s da falha.

8. **Quantos registos se perderam no 11(e)? Coincidem com o chunk aberto ou com o que esperava `ACK`?**
   Perderam-se **67 registos (LSN 182–248)** de 248. O líder foi morto às 12:25:03, a meio do `/rajada 300 100`. O ArquivoCheck separa-os em duas partes.
- **22 "nunca selados" (227–248)**: o chunk aberto. Com 10 registos/s e `SELAGEM_MS` = 5 s, os chunks tinham ~45 registos, e este ia em 22 (2,2 s).
- **45 "DURAVEL sem manifesto publicado" (182–226)**: o chunk foi selado e ficou DURAVEL às 12:25:00.6, mas o último manifesto (v17) tinha saído às 12:25:00.0, 0,6 s antes. O seguinte só sairia na ronda das 12:25:05. Na recuperação, a v17 não conhece este chunk, por isso o `onInventario` mandou apagá-lo às réplicas (`REMOVIDO` em A, B e C).

Nenhum registo de um chunk já publicado num manifesto se perdeu. As perdas coincidem com a janela de durabilidade da §19, e mostram que essa janela não acaba no `DURAVEL`: acaba quando sai o manifesto seguinte (até `RECONCILIACAO_MS` = 5 s depois). Pior caso: 5 s (chunk aberto) + 4 s (ACK) + 5 s (manifesto) ≈ 14 s. Há duas melhorias possíveis. A primeira é publicar o manifesto logo que um chunk passa a DURAVEL. A segunda é, no `recuperarTudo`, em vez de apagar os chunks desconhecidos, pedi-los às réplicas e aceitá-los se autenticarem com a master key.

9. **Porque é que o líder pré-calcula os desafios de posse e porque não podem ser reutilizados?**
   **Pré-calcula** porque, na selagem, é a única altura em que o líder tem os bytes do chunk sem ter de os ir buscar. Depois, os `selados/` podem perder-se (na recuperação total perdem-se mesmo), e pedir o chunk a uma réplica para calcular a resposta esperada não serve, porque seria confiar na réplica que se está a testar. Assim, para cada chunk ficam guardados `DESAFIOS_POR_CHUNK` = 8 desafios de `DESAFIO_BYTES` = 1024 bytes, com `inicio` e `nonce` aleatórios e o `esperado` = SHA-256(nonce ‖ bytes), e o líder só precisa de guardar uns poucos bytes por chunk.
   **Não podem ser reutilizados** porque, depois de a réplica responder a um desafio, ela fica a saber o `(inicio, comprimento, nonce)` e a resposta. Uma réplica desonesta podia guardar essas respostas e apagar o chunk, e passaria em todos os desafios repetidos sem ter os dados. O nonce novo em cada desafio obriga a ler os bytes atuais do `.bin`. Por isso o `DesafiosStore.consumir` retira cada desafio de vez da fila (e do `desafios.txt`). Quando acabam, o chunk deixa de ser desafiado. A deteção é periódica (1 desafio por ronda), por isso é complementada pela verificação do hash na leitura (`INTEGRIDADE`). Na Falha 3, um desafio apanhou a cópia falsa de C 7,6 s depois do ACK (`POSSE_FALHOU`). Na 11(f), apanhou os `.bin` trocados e apagados de C e D.

10. **Que problema novo surge se trocarmos o líder único por um conjunto de candidatos que partilham a master key?**
    Passa a poder haver dois líderes ao mesmo tempo (por exemplo depois de uma partição de rede), cada um a dar LSN e a publicar manifestos. Os LSN podem repetir-se com registos diferentes, e as versões do manifesto podem ser iguais com conteúdos diferentes, de modo que a "versão mais alta" deixa de identificar o catálogo correto. Uma réplica podia aceitar o manifesto de um e apagar (`DELETE` no `onInventario`) os chunks do outro. É preciso eleição com termos/épocas (como no RAFT do E1-COMINDIR05): a versão passa a ser `(termo, versão)`, e só quem tem maioria escreve. Partilhar a master key também aumenta a superfície de ataque, porque basta comprometer um dos candidatos.

## 26. Limitações conhecidas (observadas nas experiências)

1. **Destino de reparação `SUSPEITA`.** O `reserveAndChoose` só exclui réplicas `MORTA`, como pede a especificação ("excluindo quem já tem o chunk"). Quando um `POSSE_FALHOU` retira a cópia de uma réplica que acabou de morrer e ainda está `SUSPEITA`, a ronda seguinte pode escolhê-la como destino da reparação. Esse STORE perde-se e a reparação só se faz na ronda seguinte (≈ +5 s). Aconteceu na Falha 3 (`REPARACAO;…;lider;C` com C `SUSPEITA`, e depois `REPARACAO;…;lider;B`). Não houve perda de dados. **Correção possível**, que não aplicámos para não mudar o comportamento especificado depois das experiências: em `Reconciler.repararSubreplicados`, juntar ao `exclude` as réplicas que não estão `VIVA`. Assim, uma réplica `SUSPEITA` continua a **contar** como cópia, mas deixa de ser **escolhida** como destino.
2. **Janela entre `DURAVEL` e o manifesto seguinte.** Um chunk DURAVEL só sobrevive à perda do disco do líder depois de entrar num manifesto publicado, o que pode demorar até `RECONCILIACAO_MS`. No 11(e) perderam-se assim 45 registos (ver reflexão 8). **Correções possíveis:** publicar o manifesto logo que um chunk passa a DURAVEL, ou, no `recuperarTudo`, adotar os chunks que as réplicas têm e o manifesto não conhece, se autenticarem com a master key, em vez de os apagar.
3. **Reutilização de LSN depois de uma recuperação total.** O líder retoma no LSN a seguir ao maior recuperado. Os LSN que se perderam (por exemplo 91–95 no 11(a)) voltam a ser usados por registos novos, embora o Discord já tenha respondido "Registado com LSN 91" ao registo antigo.
