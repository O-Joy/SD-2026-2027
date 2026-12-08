package tpf;

import java.io.IOException;
import java.security.GeneralSecurityException;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Recuperação parcial (/recuperar) e obtenção verificada de chunks a partir das réplicas.
 * Nunca lê selados/ nem registos.log.
 */
public class Recovery {

    public record OrigemSealed(Sealed sealed, String replica) {}

    public record ResultadoChunk(byte[] textoClaro, String replicaUsada, List<String> falhasIntegridade) {
        public boolean sucesso() { return textoClaro != null; }
    }

    public record ResultadoRecuperacao(
            List<Registo> registos,
            Set<String> replicasUsadas,
            List<String> falhasIntegridade,
            List<String> intervalosEmFalta
    ) {}

    private final byte[] masterKey;
    private final Catalog catalog;
    private final ReplicaRegistry registry;
    private final PubSubHub hub;
    private final RegistoLog registoLog;

    private final AtomicLong seqPedido = new AtomicLong(1);
    private final Map<String, CompletableFuture<Wire.Data>> pendentes = new ConcurrentHashMap<>();

    public Recovery(byte[] masterKey, Catalog catalog, ReplicaRegistry registry,
                    PubSubHub hub, RegistoLog registoLog) {
        this.masterKey = masterKey;
        this.catalog = catalog;
        this.registry = registry;
        this.hub = hub;
        this.registoLog = registoLog;
    }

    // ------------------------------------------------------------------ entrada DATA

    /** Chamado pelo LeaderBot quando chega DATA em tpf-lider (id já autenticado pelo hub). */
    public void onData(String idAutenticado, String mensagem) {
        Wire.Data data;
        try {
            data = Wire.Data.decode(mensagem);
        } catch (IllegalArgumentException e) {
            evento("ERRO", "DATA mal formado de " + idAutenticado + ": " + e.getMessage());
            return;
        }
        if (!data.replica().equals(idAutenticado)) {
            evento("ERRO", "DATA com replica=" + data.replica() + " na ligação de " + idAutenticado);
            return;
        }
        CompletableFuture<Wire.Data> futuro = pendentes.remove(data.pedido());
        if (futuro != null) {
            futuro.complete(data);
        }
        // se futuro == null, a resposta chegou atrasada e é descartada
    }

    // ------------------------------------------------------------------ /recuperar

    public List<Registo> recuperar(long lsnDe, long lsnAte) {
        return recuperarDetalhado(lsnDe, lsnAte).registos();
    }

    public ResultadoRecuperacao recuperarDetalhado(long lsnDe, long lsnAte) {
        List<Catalog.Info> chunks = catalog.chunksEntre(lsnDe, lsnAte);

        List<Registo> registos = new ArrayList<>();
        Set<String> replicasUsadas = new LinkedHashSet<>();
        List<String> falhasIntegridade = new ArrayList<>();
        List<String> intervalosEmFalta = new ArrayList<>();

        for (Catalog.Info info : chunks) {
            ResultadoChunk res = pedirChunkDetalhado(info.chunkId());
            falhasIntegridade.addAll(res.falhasIntegridade());

            if (!res.sucesso()) {
                long de = Math.max(lsnDe, info.lsnDe());
                long ate = Math.min(lsnAte, info.lsnAte());
                String intervalo = de + "-" + ate;
                intervalosEmFalta.add(intervalo);
                evento("ERRO", "recuperar sem cópia válida para " + info.chunkId() + " (LSN " + intervalo + ")");
                continue;
            }

            replicasUsadas.add(res.replicaUsada());

            try {
                Chunk chunk = Chunk.ler(res.textoClaro());
                for (Registo r : chunk.getRegistos()) {
                    if (r.lsn() >= lsnDe && r.lsn() <= lsnAte) {
                        registos.add(r);
                    }
                }
            } catch (IOException e) {
                evento("ERRO", "desserializar chunk " + info.chunkId() + ": " + e.getMessage());
                long de = Math.max(lsnDe, info.lsnDe());
                long ate = Math.min(lsnAte, info.lsnAte());
                intervalosEmFalta.add(de + "-" + ate);
            }
        }

        registos.sort(Comparator.comparingLong(Registo::lsn));
        return new ResultadoRecuperacao(registos, replicasUsadas, falhasIntegridade, intervalosEmFalta);
    }

    // ------------------------------------------------------------------ pedirChunk (usado por C e D)

    /** Obtém e decifra um chunk a partir das réplicas, ou devolve null se nenhuma cópia for válida. */
    public byte[] pedirChunk(String chunkId) {
        return pedirChunkDetalhado(chunkId).textoClaro();
    }

    public ResultadoChunk pedirChunkDetalhado(String chunkId) {
        List<String> candidatas = candidatasOrdenadas(chunkId, false);
        List<String> falhas = new ArrayList<>();

        for (String replica : candidatas) {
            Wire.Data data = enviarFetch(replica, chunkId);
            if (data == null) {
                // sem resposta em ACK_TIMEOUT_MS -> tenta a seguinte SEM registar INTEGRIDADE
                continue;
            }

            // 1. Verificar SHA-256(dados) == chunkId ANTES de decifrar
            if (!hashConfere(chunkId, data)) {
                evento("INTEGRIDADE", chunkId + ";" + replica);
                falhas.add(chunkId + " em " + replica + " (hash inválido)");
                continue;
            }

            // 2. Só depois abrir com ChunkCrypto.open (versão de chave, aad, tag GCM)
            Sealed sealed = new Sealed(chunkId, data.versaoChave(), data.salt(), data.nonce(), data.dados());
            try {
                byte[] claro = ChunkCrypto.open(masterKey, sealed);
                return new ResultadoChunk(claro, replica, falhas);
            } catch (GeneralSecurityException e) {
                evento("INTEGRIDADE", chunkId + ";" + replica);
                falhas.add(chunkId + " em " + replica + " (autenticação GCM falhou)");
            }
        }

        return new ResultadoChunk(null, null, falhas);
    }

    /**
     * Obtém um chunk cifrado por FETCH a uma réplica VIVA (usado pelo Reconciler quando
     * o ficheiro não existe em selados/). Verifica o hash antes de devolver.
     */
    public OrigemSealed pedirChunkCifrado(String chunkId) {
        List<String> vivas = candidatasOrdenadas(chunkId, true);

        for (String replica : vivas) {
            Wire.Data data = enviarFetch(replica, chunkId);
            if (data == null) continue;

            if (!hashConfere(chunkId, data)) {
                evento("INTEGRIDADE", chunkId + ";" + replica);
                continue;
            }

            Sealed sealed = new Sealed(chunkId, data.versaoChave(), data.salt(), data.nonce(), data.dados());
            return new OrigemSealed(sealed, replica);
        }
        return null;
    }

    // ------------------------------------------------------------------ recuperarTudo (Pessoa D)

    /** Um MANIFESTO recebido durante a recolha, com a réplica que o enviou e a ordem de chegada. */
    private record ManifestoRecebido(String replica, Wire.Manifesto manifesto, long ordem) {}

    public record ResultadoTotal(boolean recuperou, long versao, long lsnDe, long lsnAte, int registos,
                                 List<String> intervalosEmFalta) {}

    // só aceita MANIFESTO enquanto recolhe; uma resposta por réplica (a primeira)
    private volatile boolean aRecolherManifestos = false;
    private final Map<String, ManifestoRecebido> manifestosRecebidos = new ConcurrentHashMap<>();
    private final AtomicLong ordemChegada = new AtomicLong();

    /** Chamado pelo LeaderBot quando chega MANIFESTO em tpf-lider (id já autenticado pelo hub). */
    public void onManifesto(String idAutenticado, String mensagem) {
        if (!aRecolherManifestos) {
            System.out.println("[MANIFESTO] de " + idAutenticado + " ignorado: não há recuperação total em curso");
            return;
        }
        Wire.Manifesto m;
        try {
            m = Wire.Manifesto.decode(mensagem);
        } catch (IllegalArgumentException e) {
            evento("ERRO", "MANIFESTO mal formado de " + idAutenticado + ": " + e.getMessage());
            return;
        }
        boolean novo = manifestosRecebidos.putIfAbsent(idAutenticado,
                new ManifestoRecebido(idAutenticado, m, ordemChegada.incrementAndGet())) == null;
        if (novo) {
            System.out.println("[MANIFESTO] v" + m.versao() + " recebido de " + idAutenticado);
        }
    }

    /**
     * Recuperação total: reconstrói o líder a partir das réplicas, quando existe master.key mas
     * não catalogo.txt. Corre no arranque, antes de o bot aceitar registos do Discord.
     *
     *  1. espera que alguma réplica de replicas.txt se ligue e publica MANIFESTO? em tpf-ctl,
     *     recolhendo as respostas durante ESPERA_MANIFESTO_MS;
     *  2. abre cada manifesto com a master key e aceita a versão mais alta que autentica
     *     (com a Falha 5, a primeira que chegou e autentica);
     *  3. deManifesto -> catalogo.txt; inicia o reconciliador e publica INVENTARIO? (cada resposta
     *     vai para Reconciler.onInventario);
     *  4. pedirChunk para todos os chunks do catálogo; reescreve registos.log de forma atómica,
     *     retoma no LSN seguinte e regista RECUPERADO;<lsnDe>;<lsnAte>;<n>.
     */
    public ResultadoTotal recuperarTudo(Reconciler reconciler, RegistoLog log) throws IOException {
        evento("RECUPERACAO", "início: master.key existe e catalogo.txt não");
        manifestosRecebidos.clear();
        aRecolherManifestos = true;
        Wire.Manifesto escolhido;
        byte[] textoEscolhido;
        try {
            // 1a. as réplicas religam-se com backoff: esperar pelo 1.º HB antes de abrir a janela
            long limiteLigacao = System.currentTimeMillis() + Wire.BACKOFF_MAX_MS + Wire.ESPERA_MANIFESTO_MS;
            while (registry.snapshot().isEmpty() && System.currentTimeMillis() < limiteLigacao) {
                dormir(200);
            }
            if (registry.snapshot().isEmpty()) {
                evento("ERRO", "recuperação total: nenhuma réplica se ligou");
            }

            // 1b. janela de ESPERA_MANIFESTO_MS; o MANIFESTO? é repetido a cada PERIODO_HB_MS
            //     para chegar também às réplicas que se ligam a meio da janela
            String pedido = "m-" + seqPedido.getAndIncrement();
            long fim = System.currentTimeMillis() + Wire.ESPERA_MANIFESTO_MS;
            while (System.currentTimeMillis() < fim) {
                hub.publish("tpf-ctl", new Wire.PedidoManifesto(pedido).encode());
                dormir(Math.min(Wire.PERIODO_HB_MS, Math.max(1, fim - System.currentTimeMillis())));
            }
        } finally {
            aRecolherManifestos = false;
        }

        // 2. escolher o manifesto
        List<ManifestoRecebido> lista = new ArrayList<>(manifestosRecebidos.values());
        if (Wire.FALHA5_PRIMEIRO_MANIFESTO) {
            lista.sort(Comparator.comparingLong(ManifestoRecebido::ordem));            // Falha 5
        } else {
            lista.sort(Comparator.comparingLong((ManifestoRecebido x) -> x.manifesto().versao()).reversed()
                    .thenComparingLong(ManifestoRecebido::ordem));
        }
        evento("RECUPERACAO", lista.size() + " manifesto(s) recebido(s)"
                + (Wire.FALHA5_PRIMEIRO_MANIFESTO ? " (FALHA5: aceita o primeiro)" : ""));

        // 2a. abrir TODOS com a master key, para o relatório dizer porque é que cada um foi ignorado
        record Valido(ManifestoRecebido r, byte[] texto) {}
        List<Valido> validos = new ArrayList<>();
        for (ManifestoRecebido r : lista) {
            Wire.Manifesto m = r.manifesto();
            byte[] texto = abrirManifesto(m);
            if (texto == null) {
                evento("MANIFESTO_IGNORADO", r.replica() + ";v" + m.versao() + ";adulterado (não autentica)");
                continue;
            }
            long versaoInterna = Catalog.versaoDoManifesto(texto);
            if (versaoInterna != m.versao()) {
                evento("MANIFESTO_IGNORADO", r.replica() + ";v" + m.versao() + ";forjado (versão cifrada = "
                        + versaoInterna + ")");
                continue;
            }
            validos.add(new Valido(r, texto));
        }

        // 2b. a lista já está ordenada (versão mais alta primeiro; com a Falha 5, por ordem de chegada):
        //     aceita o primeiro válido e regista os restantes como ignorados
        escolhido = null;
        textoEscolhido = null;
        String origem = null;
        for (Valido v : validos) {
            Wire.Manifesto m = v.r().manifesto();
            if (escolhido == null) {
                escolhido = m;
                textoEscolhido = v.texto();
                origem = v.r().replica();
            } else {
                evento("MANIFESTO_IGNORADO", v.r().replica() + ";v" + m.versao() + ";"
                        + (m.versao() < escolhido.versao() ? "antigo"
                        : m.versao() == escolhido.versao() ? "mesma versão" : "mais recente, não escolhido (Falha 5)"));
            }
        }

        if (escolhido == null) {
            evento("ERRO", "recuperação total: nenhum manifesto autentica; o líder arranca vazio");
            reconciler.iniciar();
            return new ResultadoTotal(false, 0, 0, 0, 0, List.of());
        }
        evento("MANIFESTO_ACEITE", origem + ";v" + escolhido.versao());

        // 3. catálogo, versão do manifesto e inventários
        catalog.deManifesto(textoEscolhido);                  // reescreve catalogo.txt (atómico)
        reconciler.garantirVersaoAcimaDe(escolhido.versao());
        reconciler.iniciar();                                 // a partir daqui onInventario é aplicado
        hub.publish("tpf-ctl", new Wire.PedidoInventario("i-" + seqPedido.getAndIncrement()).encode());
        dormir(Wire.ACK_TIMEOUT_MS);                          // dá tempo aos INVENTARIO de chegarem

        // 4. obter todos os chunks a partir das réplicas
        List<Catalog.Info> chunks = new ArrayList<>(catalog.todos());
        chunks.sort(Comparator.comparingLong(Catalog.Info::lsnDe));
        List<Registo> registos = new ArrayList<>();
        List<String> emFalta = new ArrayList<>();
        long maxLsnCatalogo = 0;
        for (Catalog.Info info : chunks) {
            maxLsnCatalogo = Math.max(maxLsnCatalogo, info.lsnAte());
            byte[] claro = pedirChunk(info.chunkId());
            if (claro == null) {
                emFalta.add(info.lsnDe() + "-" + info.lsnAte());
                evento("ERRO", "recuperação total sem cópia válida de " + info.chunkId()
                        + " (LSN " + info.lsnDe() + "-" + info.lsnAte() + ")");
                continue;
            }
            try {
                registos.addAll(Chunk.ler(claro).getRegistos());
            } catch (IOException e) {
                emFalta.add(info.lsnDe() + "-" + info.lsnAte());
                evento("ERRO", "desserializar chunk " + info.chunkId() + ": " + e.getMessage());
            }
        }
        registos.sort(Comparator.comparingLong(Registo::lsn));

        long lsnDe = registos.isEmpty() ? 0 : registos.get(0).lsn();
        long lsnAte = registos.isEmpty() ? 0 : registos.get(registos.size() - 1).lsn();
        // nunca reutilizar um LSN que já foi dado, mesmo de um chunk que não se conseguiu obter
        long ultimo = Math.max(lsnAte, maxLsnCatalogo);
        log.substituir(registos, ultimo);
        evento("RECUPERADO", lsnDe + ";" + lsnAte + ";" + registos.size());
        if (!emFalta.isEmpty()) {
            evento("ERRO", "recuperação total: LSN em falta " + String.join(", ", emFalta));
        }
        return new ResultadoTotal(true, escolhido.versao(), lsnDe, lsnAte, registos.size(), emFalta);
    }

    // abre um manifesto com a master key; null se o hash ou a tag GCM não conferirem
    private byte[] abrirManifesto(Wire.Manifesto m) {
        Sealed s = new Sealed(m.chunkId(), m.versaoChave(), m.salt(), m.nonce(), m.dados());
        try {
            return ChunkCrypto.open(masterKey, s);            // verifica SHA-256 = chunkId e depois a tag
        } catch (GeneralSecurityException e) {
            return null;
        }
    }

    private static void dormir(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // ------------------------------------------------------------------ auxiliares

    private List<String> candidatasOrdenadas(String chunkId, boolean apenasVivas) {
        Catalog.Info info = catalog.obter(chunkId);
        if (info == null) return List.of();

        long agora = System.currentTimeMillis();
        List<String> candidatas = new ArrayList<>();
        for (String id : info.replicas()) {
            HeartbeatMonitor.Estado st = registry.estado(id);
            if (st == null || st == HeartbeatMonitor.Estado.MORTA) continue;
            if (apenasVivas && st != HeartbeatMonitor.Estado.VIVA) continue;
            candidatas.add(id);
        }

        // ordena pelo tempo de resposta dos últimos heartbeats (mais rápida primeiro)
        candidatas.sort(Comparator
                .comparingLong((String id) -> registry.tempoRespostaMs(id, agora))
                .thenComparing(Comparator.naturalOrder()));
        return candidatas;
    }

    private Wire.Data enviarFetch(String replica, String chunkId) {
        String pedido = "f-" + seqPedido.getAndIncrement();
        CompletableFuture<Wire.Data> futuro = new CompletableFuture<>();
        pendentes.put(pedido, futuro);

        hub.publish("tpf-r-" + replica, new Wire.Fetch(pedido, chunkId).encode());
        try {
            return futuro.get(Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        } catch (ExecutionException e) {
            return null;
        } finally {
            pendentes.remove(pedido);
        }
    }

    private boolean hashConfere(String chunkId, Wire.Data data) {
        if (!chunkId.equals(data.chunkId())) return false;
        try {
            return ChunkCrypto.sha256Hex(data.dados()).equals(chunkId);
        } catch (GeneralSecurityException e) {
            return false;
        }
    }

    private void evento(String tipo, String detalhe) {
        System.out.println("[" + tipo + "] " + detalhe);
        try {
            registoLog.registarEvento(Instant.now().toString(), tipo, detalhe);
        } catch (IOException e) {
            System.err.println("Erro ao registar evento " + tipo + ": " + e.getMessage());
        }
    }
}