# Parte A — Wire, Mensagens Novas e Réplica (Sprint E2-04)

## Ficheiros alterados
| Ficheiro | O que mudou |
|---|---|
| `E2-tpf-lider/src/tpf/Wire.java` | Constantes do sprint 4; propriedades das falhas 2 e 6; classes das mensagens novas (`Fetch`, `Data`, `Delete`, `Manifesto`, `PedidoManifesto`, `PedidoInventario`, `Inventario`, `PedidoPosse`, `Posse`, `Hb`), cada uma com `encode()` e `decode(String)`; `Wire.tipo(msg)` |
| `E2-tpf-replica/src/tpf/Wire.java` | As mesmas classes de mensagens (cópia exata) e a propriedade da falha 3 |
| `E2-tpf-replica/src/tpf/ReplicaService.java` | FETCH → DATA, DELETE, POSSE? → POSSE, MANIFESTO, MANIFESTO?, INVENTARIO?; HB com a versão do manifesto; INVENTARIO no formato novo; falha 3 |
| `E2-tpf-lider/src/tpf/PubSubHub.java` | Descarta DATA, INVENTARIO e POSSE cujo `<replica>` não é o id autenticado da ligação (regista ERRO) |
| `E2-tpf-lider/src/tpf/LeaderBot.java` | `onHeartbeat` lê o HB novo com `Wire.Hb` (guarda a versão do manifesto de cada réplica em `getVersoesManifesto()`); DATA, MANIFESTO e POSSE chegam ao `onMensagemLider` |
| `E2-tpf-lider/src/tpf/ChunkCrypto.java` | Falhas 2 e 6 (só ativas com a propriedade) |

## Constantes (Wire do líder)
| Constante | Valor | Propriedade |
|---|---|---|
| `RECONCILIACAO_MS` | 5000 | `tpf.reconciliacao` |
| `MANIFESTO_MS` | 30000 (**provisório**: o grupo decide e justifica no README) | `tpf.manifesto` |
| `ESPERA_MANIFESTO_MS` | 10000 | `tpf.esperaManifesto` |
| `REPARACOES_POR_RONDA` | 20 | `tpf.reparacoes` |
| `DESAFIOS_POR_CHUNK` | 8 | — |
| `DESAFIO_BYTES` | 1024 | — |

## Formato das mensagens
Texto, campos separados por `;`, bytes em Base64.

```
FETCH;<pedido>;<chunkId>                                               líder → tpf-r-<id>
DATA;<replica>;<pedido>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>  réplica → tpf-lider
DELETE;<chunkId>                                                        líder → tpf-r-<id>
MANIFESTO;<versao>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>       líder → tpf-r-<id> | réplica → tpf-lider
MANIFESTO?;<pedido>                                                     líder → tpf-ctl
INVENTARIO?;<pedido>                                                    líder → tpf-r-<id> | tpf-ctl
INVENTARIO;<replica>;<pedido>;<n>;<chunkId>,<chunkId>,...               réplica → tpf-lider
POSSE?;<pedido>;<chunkId>;<inicio>;<comprimento>;<nonce>                líder → tpf-r-<id>
POSSE;<replica>;<pedido>;<sha256(nonce || bytes)>                       réplica → tpf-lider
HB;<replica>;<usados>;<quota>;<versaoManifesto>                         réplica → tpf-lider
```

Decisões:
- No **INVENTARIO espontâneo** (depois de cada ligação) o `<pedido>` é `-` (`Wire.PEDIDO_ESPONTANEO`). Com a lista vazia fica `INVENTARIO;r1;-;0;`.
- No **DATA**, `<salt>`, `<nonce>` e `<versaoChave>` vêm do `.hdr` da réplica e `<dados>` é o `.bin` inteiro (com a tag GCM).
- A resposta ao **MANIFESTO?** é a mensagem `MANIFESTO;...` tal como a réplica a recebeu. Não tem `<pedido>` nem `<replica>`: o líder sabe de que réplica veio pelo id autenticado da ligação.
- O **HB** passou a ter 5 campos. `Wire.Hb.decode` aceita também o HB de 4 campos da E2-03 (versão 0).
- `decode` lança `IllegalArgumentException` se o tipo, o número de campos, um número ou um Base64 estiverem errados. No INVENTARIO, também se `<n>` não for o número de chunkIds.

## Réplica (o que faz com cada mensagem)
| Recebe | Faz |
|---|---|
| `FETCH` | Lê `<chunkId>.bin` e `.hdr` e responde `DATA`. Se não existir, **não responde**. Não verifica o conteúdo |
| `DELETE` | Apaga `.bin` e `.hdr`, subtrai o tamanho aos usados, regista `REMOVIDO` |
| `POSSE?` | Lê `<comprimento>` bytes a partir de `<inicio>` do `.bin` e responde `SHA-256(nonce ‖ bytes)`. Sem o chunk, não responde |
| `MANIFESTO` | Guarda em `dados-<id>/manifesto.bin` (temporário + fsync + `ATOMIC_MOVE`) **só se a versão for superior** à guardada. A versão vai no HB |
| `MANIFESTO?` | Responde com o manifesto guardado. Sem manifesto, não responde |
| `INVENTARIO?` | Responde `INVENTARIO` com o `<pedido>` recebido |

- O `manifesto.bin` **não é um chunk**: a réplica só conta como chunks os `.bin` cujo nome é um chunkId (64 hex). Não entra nos usados nem no INVENTARIO.
- A versão do manifesto é lida do `manifesto.bin` no arranque, por isso sobrevive a um reinício.
- Um chunkId que não seja 64 hex é recusado com ERRO (evita nomes de ficheiro como `../x`).
- Uma mensagem mal formada regista ERRO e a réplica continua a funcionar.

## Para as pessoas B, C e D
- Mensagens vindas das réplicas chegam a `LeaderBot.onMensagemLider(idAutenticado, mensagem)`. Para cada tipo, `Wire.<Tipo>.decode(mensagem)`.
  - `INVENTARIO` e `MANIFESTO` → pessoa B (`onInventario`) e pessoa D (recuperação total).
  - `DATA` e `POSSE` → pessoa C (`pedirChunk`, `desafiarPosse`).
  - Por agora só são escritas na consola (marcado no código).
- Para enviar: `hub.publish("tpf-r-" + id, new Wire.Fetch(pedido, chunkId).encode())`, `hub.publish("tpf-ctl", new Wire.PedidoManifesto(pedido).encode())`, etc.
- A versão do manifesto de cada réplica (do último HB) está em `LeaderBot.getVersoesManifesto()`.
- O hub já descarta DATA, INVENTARIO e POSSE com `<replica>` diferente do id da ligação. HB e ACK continuam verificados no líder (como na E2-03), para manter o evento `ACK-REJEITADO`.

## Falhas injetadas (desligadas por omissão)
| Falha | Propriedade | Onde | Efeito |
|---|---|---|---|
| 2 | `-Dtpf.falha2=true` (líder) | `ChunkCrypto.seal` | chunkId = SHA-256 do texto **em claro**. As réplicas recusam o STORE (hash ≠ chunkId) e o `open` falha na verificação do hash |
| 3 | `-Dtpf.falha3=true` (réplica) | `ReplicaService.tratarStore` | Envia o ACK **antes** de gravar e termina logo a seguir (`halt`). O líder conta uma cópia que não existe |
| 6 | `-Dtpf.falha6=true` (líder) | `ChunkCrypto.seal` | Nonce sempre a zeros. Continua a abrir, mas o par (DEK, nonce) deixa de ser único |

## Testes
Testado fora do repositório, com o `PubSubHub` verdadeiro e a réplica real: STORE→ACK; FETCH→DATA (hash certo e abre com a master key; também com um chunk de 69 648 bytes); FETCH de chunk inexistente sem resposta; POSSE com o hash certo; MANIFESTO v2 guardado e v1 ignorado; MANIFESTO? em tpf-ctl devolve a v2; HB anuncia a versão; INVENTARIO? com o pedido e sem contar o manifesto.bin; DELETE apaga e atualiza os usados; versão do manifesto mantida depois de reiniciar; hub descarta DATA com id de outra réplica; falha 3 envia ACK e termina sem `.bin`.

Com o líder e a réplica a correr, já se vê no líder o HB novo (`HB;r1;0;8000000;0`) e o INVENTARIO novo (`INVENTARIO;r1;-;0;`). FETCH, DELETE, POSSE? e MANIFESTO só se veem quando o código das pessoas B, C e D os enviar.
