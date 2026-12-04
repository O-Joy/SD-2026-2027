# Parte C — ReplicaRegistry, HeartbeatMonitor, Placement e /estado

## Ficheiros
| Ficheiro | O que faz |
|---|---|
| `src/tpf/HeartbeatMonitor.java` | detetor de falhas de **uma** réplica: `VIVA → SUSPEITA (6 s) → MORTA (10 s)`, um HB volta a `VIVA`; regista `ESTADO <id> <antigo> -> <novo>` |
| `src/tpf/ReplicaRegistry.java` | por réplica: estado (via monitor), `quota`, `usados` (do último HB), `reservados`, último HB. `livre = quota − usados − reservados`. Métodos `onHeartbeat`, `atualizarEstados`, `reserveAndChoose`, `confirmarReserva`, `libertar`, `remover`, `snapshot` — todos `synchronized` |
| `src/tpf/Placement.java` | HRW ponderado: elegível se `livre ≥ tamanho + MARGEM_BYTES`; `u = (v + 0.5)/2^53` com `v` = 53 primeiros bits de `SHA-256(chunkId + "\|" + replicaId)`; pontuação `livre^ALFA / −ln(u)`; devolve até `count` por ordem decrescente |
| `src/tpf/Experiencia5.java` | experiência 5 (10 000 chunkIds, 8/2/4/6 MB, α = 0, 1, 2) |
| `src/tpf/RegistryCheck.java` | testes sem Discord: estados, atomicidade com 50 threads, confirmar/libertar, MORTA e exclude |
| `src/tpf/LeaderBot.java` | ligação: `case "HB"` → `onHeartbeat`, thread `monitor-replicas` (a cada 1 s chama `atualizarEstados`), `/estado` real, `/replica-remover` também remove do registry |

## Onde acontece cada coisa (no `LeaderBot`)
- **Chega um HB**: `PubSubHub.onMessage` (thread do WebSocket) → `handlerLider` → `LeaderBot.onMensagemLider` → `onHeartbeat(idAutenticado, msg)`. Aqui verifica-se que o `<id>` do HB é o mesmo da ligação autenticada; se não for, regista `ERRO`. Depois → `replicaRegistry.onHeartbeat(...)`.
- **Prazos de 6 s / 10 s**: thread `monitor-replicas` (`scheduleAtFixedRate` no construtor do `LeaderBot`) → `replicaRegistry.atualizarEstados(agora)` → `HeartbeatMonitor.atualizarEstado(agora)` de cada réplica.
- **Evento ESTADO**: o monitor chama o `Consumer<String>` → `LeaderBot.eventoEstado` → `registoLog.registarEvento(..., "ESTADO", "<id> <antigo> -> <novo>")` em `eventos-lider.txt`.
- **/estado**: `textoEstado()` usa `replicaRegistry.snapshot()` (cópia feita dentro do lock). A contagem de chunks vem de `contarChunks(id)`, que devolve 0 até o D ligar o `Catalog`.
- **Para o D**: depois do `selar()`, chamar `getReplicaRegistry().reserveAndChoose(chunkId, tamanho, Wire.R, Set.of())`; no ACK válido `confirmarReserva(id, tamanho)`; no timeout `libertar(id, tamanho)`.

## Como testar
A partir da raiz do repositório (funciona igual em Windows, Linux e macOS):
```
javac -encoding UTF-8 -cp "Sprints/E2-tpf-lider/lib/*" -d Sprints/E2-tpf-lider/bin Sprints/E2-tpf-lider/src/tpf/*.java
java -cp Sprints/E2-tpf-lider/bin tpf.RegistryCheck
java -cp Sprints/E2-tpf-lider/bin tpf.Experiencia5
```

## Resultado da experiência 5 (10 000 chunkIds)
| α | 8 MB | 2 MB | 4 MB | 6 MB |
|---|---|---|---|---|
| 0 | 25.1 % | 24.6 % | 25.2 % | 25.1 % |
| 1 | 39.4 % | 9.8 % | 20.7 % | 30.0 % |
| 2 | 52.5 % | 3.4 % | 13.6 % | 30.4 % |

Com α = 1 a probabilidade de ser a 1.ª escolha é proporcional ao livre (8/20 = 40 %, 2/20 = 10 %). Com α = 2 é proporcional a livre² (64/120 ≈ 53 %, 4/120 ≈ 3 %).

## Questões de reflexão (C)

**Porque é que a escolha e a reserva têm de estar na mesma secção sincronizada?**
Se a escolha e a reserva estivessem em passos separados, dois chunks selados ao mesmo tempo podiam ler o mesmo `livre`, ambos achar que a réplica tem espaço e ambos reservar nela. A soma ultrapassava a quota (é uma condição de corrida do tipo *check-then-act*). Com `reserveAndChoose` `synchronized`, o 2.º chunk só constrói os candidatos depois de o 1.º já ter somado o seu tamanho aos `reservados`, por isso vê o livre real. O `RegistryCheck` mostra isto: 50 threads ao mesmo tempo e réplicas com espaço para 3 chunks dão exatamente 9 cópias e nenhuma réplica passa a quota. Os `reservados` também resolvem o intervalo entre o STORE e o ACK: o HB seguinte ainda não conta o chunk em `usados`, mas o espaço já está bloqueado.

**Qual é o efeito de α?**
α diz quanto o espaço livre pesa na pontuação `livre^α / −ln(u)`. Com α = 0 todas as réplicas elegíveis têm a mesma probabilidade (≈ 25 % cada), como no HRW sem pesos; o espaço livre só conta no filtro `livre ≥ tamanho + MARGEM_BYTES`. Com α = 1 a probabilidade é proporcional ao livre, por isso as réplicas enchem a um ritmo parecido em percentagem. Com α > 1 as réplicas com mais espaço são ainda mais favorecidas (a de 2 MB quase nunca é escolhida). Como `u` vem de um hash do `chunkId` e do `replicaId`, a escolha continua determinística, e quando uma réplica entra ou sai só mudam os chunks em que ela estava em 1.º lugar.
