package tpf;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Catálogo dos chunks selados: onde está cada chunk e se já é durável.
 *
 * catalogo.txt tem uma linha por chunk:
 *   chunkId;lsnDe;lsnAte;tamanho;replicas;estado
 *   - replicas: ids das réplicas que enviaram um ACK válido, separados por vírgulas (vazio se nenhuma)
 *   - estado:   SELADO ou DURAVEL
 *
 * O ficheiro é reescrito de forma atómica (temporário + fsync + ATOMIC_MOVE) a cada alteração
 * e é carregado quando o líder arranca.
 *
 * Todos os métodos são synchronized: o catálogo é alterado pela thread que sela (adicionar),
 * pela thread do hub que recebe os ACK (confirmar) e lido pelo /estado (thread do JDA).
 */
public class Catalog {

    public enum Estado { SELADO, DURAVEL }

    /** Uma linha do catálogo. */
    public static final class EntradaCatalogo {
        final String chunkId;
        final long lsnDe;
        final long lsnAte;
        final long tamanho;                                   // bytes do .bin
        final Set<String> replicas = new LinkedHashSet<>();   // réplicas com ACK válido
        Estado estado = Estado.SELADO;

        EntradaCatalogo(String chunkId, long lsnDe, long lsnAte, long tamanho) {
            this.chunkId = chunkId;
            this.lsnDe = lsnDe;
            this.lsnAte = lsnAte;
            this.tamanho = tamanho;
        }

        String linha() {
            return chunkId + ";" + lsnDe + ";" + lsnAte + ";" + tamanho + ";"
                    + String.join(",", replicas) + ";" + estado;
        }

        static EntradaCatalogo deLinha(String linha) {
            String[] p = linha.split(";", -1);                 // -1: mantém o campo replicas vazio
            if (p.length != 6) throw new IllegalArgumentException("linha mal formada: " + linha);
            EntradaCatalogo e = new EntradaCatalogo(p[0], Long.parseLong(p[1]), Long.parseLong(p[2]),
                    Long.parseLong(p[3]));
            if (!p[4].isEmpty()) e.replicas.addAll(List.of(p[4].split(",")));
            e.estado = Estado.valueOf(p[5]);
            return e;
        }
    }

    private final Path ficheiro;
    private final Map<String, EntradaCatalogo> entradas = new LinkedHashMap<>();   // pela ordem de selagem

    public Catalog(Path ficheiro) throws IOException {
        this.ficheiro = ficheiro;
        if (Files.exists(ficheiro)) {
            for (String linha : Files.readAllLines(ficheiro, StandardCharsets.UTF_8)) {
                if (linha.isBlank()) continue;
                EntradaCatalogo e = EntradaCatalogo.deLinha(linha.trim());
                entradas.put(e.chunkId, e);
            }
        }
    }

    /** Um chunk acabado de selar entra no catálogo como SELADO, ainda sem réplicas. */
    public synchronized void adicionar(String chunkId, long lsnDe, long lsnAte, long tamanho) throws IOException {
        entradas.put(chunkId, new EntradaCatalogo(chunkId, lsnDe, lsnAte, tamanho));
        gravarAtomico();
    }

    /**
     * Regista uma cópia confirmada por um ACK válido.
     * Devolve true se, com esta cópia, o chunk passou agora a DURAVEL.
     */
    public synchronized boolean confirmar(String chunkId, String replicaId) throws IOException {
        EntradaCatalogo e = entradas.get(chunkId);
        if (e == null) return false;
        if (!e.replicas.add(replicaId)) return false;          // ACK repetido: a cópia já contava

        boolean passouADuravel = false;
        if (e.estado == Estado.SELADO && e.replicas.size() >= Wire.minAcksParaDuravel(Wire.R)) {
            e.estado = Estado.DURAVEL;
            passouADuravel = true;
        }
        gravarAtomico();
        return passouADuravel;
    }

    /** Número de cópias confirmadas (ACK válidos) de um chunk. */
    public synchronized int copias(String chunkId) {
        EntradaCatalogo e = entradas.get(chunkId);
        return e == null ? 0 : e.replicas.size();
    }

    /** Número de chunks guardados numa réplica (para o /estado). */
    public synchronized int contarChunks(String replicaId) {
        int n = 0;
        for (EntradaCatalogo e : entradas.values()) {
            if (e.replicas.contains(replicaId)) n++;
        }
        return n;
    }

    /** Número de chunks num estado (SELADO ou DURAVEL), para o /estado. */
    public synchronized int contarEstado(Estado estado) {
        int n = 0;
        for (EntradaCatalogo e : entradas.values()) {
            if (e.estado == estado) n++;
        }
        return n;
    }

    /** Número de chunks com menos de R cópias, para o /estado. */
    public synchronized int contarSubreplicados() {
        int n = 0;
        for (EntradaCatalogo e : entradas.values()) {
            if (e.replicas.size() < Wire.R) n++;
        }
        return n;
    }

    /** Cópia imutável de uma linha do catálogo, para quem lê o catálogo fora do lock (reconciliador, recuperação). */
    public record Info(String chunkId, long lsnDe, long lsnAte, long tamanho, Set<String> replicas, Estado estado) {}

    private static Info info(EntradaCatalogo e) {
        return new Info(e.chunkId, e.lsnDe, e.lsnAte, e.tamanho,
                Collections.unmodifiableSet(new LinkedHashSet<>(e.replicas)), e.estado);
    }

    // número de alterações gravadas: o reconciliador compara-o para saber se o catálogo mudou
    private long alteracoes = 0;

    public synchronized long alteracoes() {
        return alteracoes;
    }

    /** Fotografia de todo o catálogo, tirada com o lock: nunca apanha uma linha a meio de um ACK. */
    public synchronized List<Info> todos() {
        List<Info> lista = new ArrayList<>();
        for (EntradaCatalogo e : entradas.values()) lista.add(info(e));
        return lista;
    }

    public synchronized boolean contem(String chunkId) {
        return entradas.containsKey(chunkId);
    }

    /** Informação imutável de um chunk específico, ou null se não existir. */
    public synchronized Info obter(String chunkId) {
        EntradaCatalogo e = entradas.get(chunkId);
        return e == null ? null : info(e);
    }

    /**
     * Acrescenta uma cópia de um chunk conhecido (INVENTARIO ou reparação).
     * Devolve true se a cópia ainda não estava no catálogo.
     */
    public synchronized boolean adicionarReplica(String chunkId, String replica) throws IOException {
        EntradaCatalogo e = entradas.get(chunkId);
        if (e == null || !e.replicas.add(replica)) return false;
        if (e.estado == Estado.SELADO && e.replicas.size() >= Wire.minAcksParaDuravel(Wire.R)) {
            e.estado = Estado.DURAVEL;
        }
        gravarAtomico();
        return true;
    }

    /** Retira uma cópia (DELETE do excesso, POSSE_FALHOU). Devolve true se a cópia estava no catálogo. */
    public synchronized boolean removerReplica(String chunkId, String replica) throws IOException {
        EntradaCatalogo e = entradas.get(chunkId);
        if (e == null || !e.replicas.remove(replica)) return false;
        gravarAtomico();
        return true;
    }

    /** Chunks que têm pelo menos um LSN em [lsnDe, lsnAte], ordenados por LSN. */
    public synchronized List<Info> chunksEntre(long lsnDe, long lsnAte) {
        List<Info> lista = new ArrayList<>();
        for (EntradaCatalogo e : entradas.values()) {
            if (e.lsnAte >= lsnDe && e.lsnDe <= lsnAte) lista.add(info(e));
        }
        lista.sort(Comparator.comparingLong(Info::lsnDe));
        return lista;
    }

    /**
     * Cópias de um chunk em réplicas que não estão MORTA (VIVA e SUSPEITA contam).
     * Uma réplica que o registry ainda não conhece (ainda sem HB) não conta.
     * As réplicas são copiadas com o lock do catálogo e o registry só é consultado depois de o
     * largar: assim nunca se fica com os dois locks ao mesmo tempo.
     */
    public int copiasNaoMortas(String chunkId, ReplicaRegistry registry) {
        List<String> reps;
        synchronized (this) {
            EntradaCatalogo e = entradas.get(chunkId);
            if (e == null) return 0;
            reps = new ArrayList<>(e.replicas);
        }
        int n = 0;
        for (String id : reps) {
            HeartbeatMonitor.Estado estado = registry.estado(id);
            if (estado != null && estado != HeartbeatMonitor.Estado.MORTA) n++;
        }
        return n;
    }

    // ---- manifesto: o catálogo completo em texto (é este texto que vai cifrado) ----
    // 1.ª linha: "tpf-manifesto-v1;<versao>"; depois uma linha por chunk, no formato do catalogo.txt.
    // A versão vai DENTRO do texto cifrado: assim fica protegida pela tag GCM e uma réplica não
    // consegue pegar num manifesto antigo (que autentica) e anunciá-lo com uma versão mais alta.
    private static final String CABECALHO_MANIFESTO = "tpf-manifesto-v1";

    /** Serializa o catálogo completo com a versão do manifesto (texto UTF-8, ainda por cifrar). */
    public synchronized byte[] paraManifesto(long versao) {
        StringBuilder sb = new StringBuilder(CABECALHO_MANIFESTO).append(';').append(versao).append('\n');
        for (EntradaCatalogo e : entradas.values()) sb.append(e.linha()).append('\n');
        return sb.toString().getBytes(StandardCharsets.UTF_8);
    }

    /**
     * Versão escrita dentro de um manifesto já decifrado (1.ª linha "tpf-manifesto-v1;<versao>"),
     * ou -1 se o cabeçalho não tiver versão ou estiver mal formado.
     */
    public static long versaoDoManifesto(byte[] texto) {
        String s = new String(texto, StandardCharsets.UTF_8);
        int fim = s.indexOf('\n');
        String cab = (fim < 0 ? s : s.substring(0, fim)).trim();
        String prefixo = CABECALHO_MANIFESTO + ";";
        if (!cab.startsWith(prefixo)) return -1;
        try {
            return Long.parseLong(cab.substring(prefixo.length()));
        } catch (NumberFormatException e) {
            return -1;
        }
    }

    /** Reconstrói o catálogo a partir de um manifesto já decifrado e reescreve catalogo.txt. */
    public synchronized void deManifesto(byte[] texto) throws IOException {
        String[] linhas = new String(texto, StandardCharsets.UTF_8).split("\n");
        String cab = linhas.length == 0 ? "" : linhas[0].trim();
        if (!cab.equals(CABECALHO_MANIFESTO) && !cab.startsWith(CABECALHO_MANIFESTO + ";")) {
            throw new IOException("manifesto sem o cabeçalho " + CABECALHO_MANIFESTO);
        }
        Map<String, EntradaCatalogo> novas = new LinkedHashMap<>();
        for (int i = 1; i < linhas.length; i++) {
            if (linhas[i].isBlank()) continue;
            try {
                EntradaCatalogo e = EntradaCatalogo.deLinha(linhas[i].trim());
                novas.put(e.chunkId, e);
            } catch (IllegalArgumentException ex) {
                throw new IOException("linha do manifesto mal formada: " + linhas[i], ex);
            }
        }
        entradas.clear();
        entradas.putAll(novas);
        gravarAtomico();
    }

    /** Reescreve catalogo.txt: temporário + fsync + ATOMIC_MOVE. */
    private void gravarAtomico() throws IOException {
        List<String> linhas = new ArrayList<>();
        for (EntradaCatalogo e : entradas.values()) linhas.add(e.linha());
        byte[] bytes = (String.join("\n", linhas) + "\n").getBytes(StandardCharsets.UTF_8);
        alteracoes++;

        Path tmp = ficheiro.resolveSibling(ficheiro.getFileName() + ".tmp");
        try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE,
                StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
            ByteBuffer buf = ByteBuffer.wrap(bytes);
            while (buf.hasRemaining()) ch.write(buf);
            ch.force(true);
        }
        try {
            Files.move(tmp, ficheiro, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (java.nio.file.AtomicMoveNotSupportedException e) {
            Files.move(tmp, ficheiro, StandardCopyOption.REPLACE_EXISTING);
        }
    }
}