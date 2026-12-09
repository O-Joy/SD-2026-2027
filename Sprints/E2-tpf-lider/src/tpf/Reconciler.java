package tpf;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.GeneralSecurityException;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * Reconciliador (Sprint E2-04): mantém as R cópias de cada chunk ao longo do tempo.
 *
 * ronda() corre a cada RECONCILIACAO_MS, na thread "reconciliador", e faz por esta ordem:
 *   1. repararSubreplicados()  - Pessoa C
 *   2. removerExcesso()        - Pessoa B
 *   3. desafiarPosse()         - Pessoa C
 *   4. publicarManifesto()     - Pessoa B
 */
public class Reconciler {

    private final Catalog catalog;
    private final ReplicaRegistry registry;
    private final PubSubHub hub;
    private final RegistoLog registoLog;
    private final byte[] masterKey;
    private final Path ficheiroVersao;                             // manifesto-versao.txt
    private final Supplier < Map< String, Long > > versoesAnunciadas;   // versão do manifesto de cada réplica (HB)

    // Pessoa C: reparação e desafios de posse
    private final Path pastaSelados;
    private final EscritaReplicada escrita;
    private final DesafiosStore desafios;
    private final Recovery recovery;
    private final Random random = new Random();
    private final AtomicLong seqPosse = new AtomicLong(1);
    private final Map<String, CompletableFuture<String>> possesPendentes = new ConcurrentHashMap<>();

    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "reconciliador");
        t.setDaemon(true);
        return t;
    });

    private volatile boolean iniciado = false;

    // estado do manifesto (só alterado em publicarManifesto, que é synchronized)
    private long versao;                                           // última versão publicada (persistida)
    private long alteracoesPublicadas = -1;                        // catalog.alteracoes() da última publicação
    private long ultimaPublicacaoMs = 0;

    public Reconciler(Catalog catalog, ReplicaRegistry registry, PubSubHub hub, RegistoLog registoLog,
                      byte[] masterKey, Path ficheiroVersao, Supplier< Map< String, Long > > versoesAnunciadas,
                      Path pastaSelados, EscritaReplicada escrita, DesafiosStore desafios, Recovery recovery)
            throws IOException {
        this.catalog = catalog;
        this.registry = registry;
        this.hub = hub;
        this.registoLog = registoLog;
        this.masterKey = masterKey;
        this.ficheiroVersao = ficheiroVersao;
        this.versoesAnunciadas = versoesAnunciadas;
        this.pastaSelados = pastaSelados;
        this.escrita = escrita;
        this.desafios = desafios;
        this.recovery = recovery;
        this.versao = Files.exists(ficheiroVersao)
                ? Long.parseLong(Files.readString(ficheiroVersao, StandardCharsets.UTF_8).trim())
                : 0;
    }

    /** Começa as rondas e passa a aceitar INVENTARIO. */
    public void iniciar() {
        if (iniciado) return;
        iniciado = true;
        executor.scheduleAtFixedRate(this::ronda, Wire.RECONCILIACAO_MS, Wire.RECONCILIACAO_MS, TimeUnit.MILLISECONDS);
    }

    // ------------------------------------------------------------------ ronda

    void ronda() {
        // cada passo tem o seu try: um erro num passo não impede os outros nem mata a thread
        try { repararSubreplicados(); } catch (RuntimeException e) { erro("repararSubreplicados", e); }
        try { removerExcesso(); }       catch (RuntimeException e) { erro("removerExcesso", e); }
        try { desafiarPosse(); }        catch (RuntimeException e) { erro("desafiarPosse", e); }
        try { publicarManifesto(); }    catch (RuntimeException e) { erro("publicarManifesto", e); }
    }

    // ------------------------------------------------------------------ ponto 9: reparação

    /**
     * Conta as cópias em réplicas não MORTA (VIVA e SUSPEITA; com Falha 4 conta só VIVA).
     * Se houver menos de R: regista SUBREPLICADO, ordena numa fila de prioridade (menos cópias
     * primeiro) e repara no máximo REPARACOES_POR_RONDA chunks nesta ronda.
     */
    void repararSubreplicados() {
        int r = Wire.R;
        Map<String, HeartbeatMonitor.Estado> estados = new HashMap<>();
        for (ReplicaRegistry.Vista v : registry.snapshot()) {
            estados.put(v.id(), v.estado());
        }

        record Item(Catalog.Info info, int copias) {}
        PriorityQueue<Item> fila = new PriorityQueue<>(
                Comparator.comparingInt(Item::copias).thenComparingLong(it -> it.info().lsnDe()));

        for (Catalog.Info c : catalog.todos()) {
            int copias = contarCopiasValidas(c, estados);
            if (copias < r) {
                evento("SUBREPLICADO", c.chunkId() + ";" + copias);
                fila.add(new Item(c, copias));
            }
        }

        int reparados = 0;
        while (!fila.isEmpty() && reparados < Wire.REPARACOES_POR_RONDA) {
            Item item = fila.poll();
            Catalog.Info c = item.info();

            Set<String> pendentes = escrita.pendentesDe(c.chunkId());
            int emFalta = r - item.copias() - pendentes.size();
            if (emFalta <= 0) continue;

            // exclui quem já tem o chunk no catálogo ou já está com envio/reparação pendente
            Set<String> exclude = new HashSet<>(c.replicas());
            exclude.addAll(pendentes);

            List<String> destinos = registry.reserveAndChoose(c.chunkId(), c.tamanho(), emFalta, exclude);
            if (destinos.isEmpty()) continue;

            // obtém de selados/ ou, se não estiver lá, via FETCH a uma réplica VIVA (hash verificado)
            Recovery.OrigemSealed origem = obterBytesParaReparacao(c.chunkId());
            if (origem == null) {
                // liberta reservas feitas porque não foi possível obter os bytes
                for (String d : destinos) registry.libertar(d, c.tamanho());
                evento("ERRO", "reparação sem fonte válida para " + c.chunkId());
                continue;
            }

            for (String destino : destinos) {
                escrita.enviarReparacao(origem.sealed(), destino);
                evento("REPARACAO", c.chunkId() + ";" + origem.replica() + ";" + destino);
            }
            reparados++;
        }
    }

    private int contarCopiasValidas(Catalog.Info c, Map<String, HeartbeatMonitor.Estado> estados) {
        int n = 0;
        for (String id : c.replicas()) {
            HeartbeatMonitor.Estado st = estados.get(id);
            if (st == null || st == HeartbeatMonitor.Estado.MORTA) continue;
            // Falha 4: conta apenas réplicas VIVA (ignora SUSPEITA)
            if (Wire.FALHA4_SO_VIVA && st != HeartbeatMonitor.Estado.VIVA) continue;
            n++;
        }
        return n;
    }

    private Recovery.OrigemSealed obterBytesParaReparacao(String chunkId) {
        Path bin = pastaSelados.resolve(chunkId + ".bin");
        Path hdr = pastaSelados.resolve(chunkId + ".hdr");
        if (Files.exists(bin) && Files.exists(hdr)) {
            try {
                Sealed s = Sealed.ler(pastaSelados, chunkId);
                if (ChunkCrypto.sha256Hex(s.ciphertext()).equals(chunkId)) {
                    return new Recovery.OrigemSealed(s, "lider");
                }
            } catch (IOException | GeneralSecurityException e) {
                System.err.println("Falha ao ler " + chunkId + " de selados/, a tentar FETCH: " + e.getMessage());
            }
        }
        return recovery.pedirChunkCifrado(chunkId);
    }

    // ------------------------------------------------------------------ ponto 10: desafios de posse

    /**
     * Envia 1 POSSE? por ronda a uma réplica VIVA e a um chunk ao acaso, usando um desafio
     * pré-calculado ainda não usado. Se falhar ou der timeout em ACK_TIMEOUT_MS, regista
     * POSSE_FALHOU e retira a cópia do catálogo (a reparação ocorre na ronda seguinte).
     */
    void desafiarPosse() {
        record Par(String chunkId, String replica) {}
        List<Par> candidatos = new ArrayList<>();

        Map<String, HeartbeatMonitor.Estado> estados = new HashMap<>();
        for (ReplicaRegistry.Vista v : registry.snapshot()) {
            estados.put(v.id(), v.estado());
        }

        for (Catalog.Info c : catalog.todos()) {
            if (!desafios.temDesafios(c.chunkId())) continue;
            for (String rep : c.replicas()) {
                if (estados.get(rep) == HeartbeatMonitor.Estado.VIVA) {
                    candidatos.add(new Par(c.chunkId(), rep));
                }
            }
        }

        if (candidatos.isEmpty()) return;

        Par alvo = candidatos.get(random.nextInt(candidatos.size()));
        DesafiosStore.Desafio d;
        try {
            d = desafios.consumir(alvo.chunkId());
        } catch (IOException e) {
            erro("consumir desafio de " + alvo.chunkId(), e);
            return;
        }
        if (d == null) return;

        String pedido = "p-" + seqPosse.getAndIncrement();
        CompletableFuture<String> futuro = new CompletableFuture<>();
        possesPendentes.put(pedido, futuro);

        String msg = new Wire.PedidoPosse(pedido, d.chunkId(), d.inicio(), d.comprimento(), d.nonce()).encode();
        hub.publish("tpf-r-" + alvo.replica(), msg);

        futuro.orTimeout(Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS)
                .whenComplete((resposta, ex) -> {
                    possesPendentes.remove(pedido);
                    boolean ok = (ex == null && resposta != null && d.esperadoHex().equalsIgnoreCase(resposta));
                    if (!ok) {
                        evento("POSSE_FALHOU", alvo.chunkId() + ";" + alvo.replica());
                        try {
                            catalog.removerReplica(alvo.chunkId(), alvo.replica());
                        } catch (IOException e) {
                            erro("remover cópia após POSSE_FALHOU", e);
                        }
                    }
                });
    }

    /** Chamado pelo LeaderBot quando chega POSSE em tpf-lider (id já autenticado pelo hub). */
    public void onPosse(String idAutenticado, String mensagem) {
        Wire.Posse posse;
        try {
            posse = Wire.Posse.decode(mensagem);
        } catch (IllegalArgumentException e) {
            evento("ERRO", "POSSE mal formado de " + idAutenticado + ": " + e.getMessage());
            return;
        }
        if (!posse.replica().equals(idAutenticado)) {
            evento("ERRO", "POSSE com replica=" + posse.replica() + " na ligação de " + idAutenticado);
            return;
        }
        CompletableFuture<String> futuro = possesPendentes.remove(posse.pedido());
        if (futuro != null) {
            futuro.complete(posse.sha256());
        }
    }

    // ------------------------------------------------------------------ excesso (Pessoa B)

    void removerExcesso() {
        int r = Wire.R;
        Map<String, ReplicaRegistry.Vista> vistas = new HashMap<>();
        for (ReplicaRegistry.Vista v : registry.snapshot()) vistas.put(v.id(), v);

        for (Catalog.Info c : catalog.todos()) {
            int naoMortas = 0;
            List<ReplicaRegistry.Vista> vivas = new ArrayList<>();
            for (String id : c.replicas()) {
                ReplicaRegistry.Vista v = vistas.get(id);
                if (v == null || v.estado() == HeartbeatMonitor.Estado.MORTA) continue;
                naoMortas++;
                if (v.estado() == HeartbeatMonitor.Estado.VIVA) vivas.add(v);
            }
            int excesso = naoMortas - r;
            if (excesso <= 0) continue;

            evento("EXCESSO", c.chunkId() + ";" + naoMortas);
            vivas.sort(Comparator.comparingLong(ReplicaRegistry.Vista::livre).thenComparing(ReplicaRegistry.Vista::id));
            for (int i = 0; i < excesso && i < vivas.size(); i++) {
                String id = vivas.get(i).id();
                hub.publish("tpf-r-" + id, new Wire.Delete(c.chunkId()).encode());
                try {
                    catalog.removerReplica(c.chunkId(), id);
                } catch (IOException e) {
                    erro("catálogo ao remover " + c.chunkId() + " de " + id, e);
                }
                evento("REMOVIDO", c.chunkId() + ";" + id);
            }
        }
    }

    // ------------------------------------------------------------------ manifesto (Pessoa B)

    synchronized void publicarManifesto() {
        long agora = System.currentTimeMillis();
        long alteracoes = catalog.alteracoes();              // lido ANTES de serializar
        boolean mudou = alteracoes != alteracoesPublicadas;
        if (!mudou && agora - ultimaPublicacaoMs < Wire.MANIFESTO_MS) return;

        List<String> vivas = new ArrayList<>();
        for (ReplicaRegistry.Vista v : registry.snapshot()) {
            if (v.estado() == HeartbeatMonitor.Estado.VIVA) vivas.add(v.id());
        }
        if (vivas.isEmpty()) return;                         // ninguém para o guardar: não gasta uma versão

        // a versão nova é escolhida ANTES de cifrar, porque vai dentro do texto cifrado
        long maiorAnunciada = 0;
        for (long v : versoesAnunciadas.get().values()) maiorAnunciada = Math.max(maiorAnunciada, v);
        long nova = Math.max(versao, maiorAnunciada) + 1;

        Sealed s;
        try {
            s = ChunkCrypto.seal(masterKey, catalog.paraManifesto(nova));
        } catch (GeneralSecurityException e) {
            erro("cifrar o manifesto", e);
            return;
        }

        try {
            gravarVersao(nova);
        } catch (IOException e) {
            erro("gravar manifesto-versao.txt", e);
            return;
        }
        versao = nova;

        String msg = new Wire.Manifesto(nova, s.chunkId(), s.keyVersion(), s.salt(), s.nonce(), s.ciphertext()).encode();
        for (String id : vivas) {
            hub.publish("tpf-r-" + id, msg);
        }
        alteracoesPublicadas = alteracoes;
        ultimaPublicacaoMs = agora;
        evento("MANIFESTO", String.valueOf(nova));
    }

    public synchronized long versaoManifesto() {
        return versao;
    }

    /**
     * Recuperação total (Pessoa D): garante que a próxima versão publicada fica acima da versão
     * mais alta recuperada. Persiste em manifesto-versao.txt e força uma publicação na próxima ronda.
     */
    public synchronized void garantirVersaoAcimaDe(long recuperada) throws IOException {
        if (recuperada > versao) {
            gravarVersao(recuperada);
            versao = recuperada;
        }
        alteracoesPublicadas = -1;                           // o catálogo foi reconstruído: publicar já
    }

    // ------------------------------------------------------------------ inventário (Pessoa B)

    public void onInventario(String replica, List<String> chunkIds) {
        if (!iniciado) {
            System.out.println("[INVENTARIO] de " + replica + " ignorado: o reconciliador ainda não começou");
            return;
        }
        if (registry.estado(replica) == HeartbeatMonitor.Estado.MORTA) {
            evento("REGRESSO", replica);
        }
        for (String chunkId : chunkIds) {
            if (catalog.contem(chunkId)) {
                try {
                    if (catalog.adicionarReplica(chunkId, replica)) {
                        System.out.println("[INVENTARIO] " + chunkId + " em " + replica + " acrescentado ao catálogo");
                    }
                } catch (IOException e) {
                    erro("catálogo ao acrescentar " + chunkId + " de " + replica, e);
                }
            } else {
                hub.publish("tpf-r-" + replica, new Wire.Delete(chunkId).encode());
                evento("REMOVIDO", chunkId + ";" + replica);
            }
        }
    }

    // ------------------------------------------------------------------ auxiliares

    private void gravarVersao(long v) throws IOException {
        Path tmp = ficheiroVersao.resolveSibling(ficheiroVersao.getFileName() + ".tmp");
        try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE,
                StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
            ByteBuffer buf = ByteBuffer.wrap((v + "\n").getBytes(StandardCharsets.UTF_8));
            while (buf.hasRemaining()) ch.write(buf);
            ch.force(true);
        }
        try {
            Files.move(tmp, ficheiroVersao, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (java.nio.file.AtomicMoveNotSupportedException e) {
            Files.move(tmp, ficheiroVersao, StandardCopyOption.REPLACE_EXISTING);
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

    private void erro(String onde, Exception e) {
        evento("ERRO", "reconciliador (" + onde + "): " + e.getMessage());
    }
}