# tpf-lider - LeaderBot (Sprint E2-03)

Bot líder em Java (JDA). Cada `/registar` e cada mensagem do `#arquivo` recebe um LSN e é gravada em `registos.log` com fsync antes da resposta. Os registos juntam-se num chunk aberto, que é selado por tamanho ou por tempo, cifrado com AES-256-GCM e gravado em `selados/`.

No sprint E2-03, o líder também corre um hub WebSocket (porta 8765). As réplicas (projeto `tpf-replica`) ligam-se a este hub, provam a sua identidade com Ed25519 e enviam heartbeats. Cada chunk selado é enviado para R réplicas, e passa a `DURAVEL` quando chegam ACKs suficientes.

`/config` e `/recuperar` continuam com respostas provisórias (próximos sprints).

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