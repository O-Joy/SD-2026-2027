package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.stream.Stream;

/**
 * Verificação final das pastas de uma experiência (Pessoa D). Só lê ficheiros: não precisa do
 * líder nem das réplicas a correr.
 *
 *   java [-Dref=<pastaLiderAntes>] [-Dtpf.r=3] [-Dquota.<id>=<bytes>] tpf.ArquivoCheck
 *        <pastaLider> <pastaReplica>... [falhas.txt]
 *
 *   <pastaLider>    pasta do líder no fim da experiência (registos.log, catalogo.txt, eventos-lider.txt)
 *   <pastaReplica>  pasta dados-<id>/ de uma réplica, a pasta onde a réplica correu (que a contém),
 *                   ou uma pasta com várias dessas (p. ex. Sprints/E2-tpf-replica com r1/, r2/, ...).
 *                   O eventos-<id>.txt está ao lado de dados-<id>/.
 *   falhas.txt      opcional: uma linha <replica>;<instante> por falha injetada (instante ISO-8601,
 *                   como nos eventos, ou em milissegundos desde 1970). Linhas com # são ignoradas.
 *   -Dref=<pasta>   execução de referência: cópia da pasta do líder tirada ANTES de a apagar
 *                   (11(a) e 11(e)). Sem -Dref, a referência é a própria <pastaLider>.
 *   -Dquota.<id>    quota de uma réplica, se o eventos-<id>.txt não tiver o evento INICIO.
 *
 * Secções: 1 Durabilidade, 2 Replicação final, 3 Ocupação, 4 Reparações, 5 Zero-knowledge,
 * 6 Integridade. Termina com código 1 se houver registos DURAVEL perdidos ou texto em claro
 * nas réplicas (os dois critérios da verificação final), senão 0.
 */
public final class ArquivoCheck {

    /** Uma linha instante;TIPO;detalhe de um ficheiro de eventos. */
    record Evento(Instant instante, String tipo, String detalhe) {}

    /** Uma réplica: id, pasta dados-<id>/ e ficheiro de eventos. */
    record Replica(String id, Path dados, Path eventos) {}

    private static final int JANELA_ZK = 9;      // "mais de 8 caracteres"

    private final Path pastaLider;
    private final Path pastaRef;
    private final List<Replica> replicas;
    private final Path falhas;
    private final int r;

    private final List<Evento> eventosLider;     // referência + final, sem repetidos, por instante
    private boolean durabilidadeFalhou = false;
    private boolean zeroKnowledgeFalhou = false;

    ArquivoCheck(Path pastaLider, Path pastaRef, List<Replica> replicas, Path falhas, int r) throws IOException {
        this.pastaLider = pastaLider;
        this.pastaRef = pastaRef;
        this.replicas = replicas;
        this.falhas = falhas;
        this.r = r;
        LinkedHashSet<String> linhas = new LinkedHashSet<>();
        linhas.addAll(lerLinhas(pastaRef.resolve("eventos-lider.txt")));
        linhas.addAll(lerLinhas(pastaLider.resolve("eventos-lider.txt")));
        List<Evento> lista = new ArrayList<>();
        for (String l : linhas) {
            Evento e = parseEvento(l);
            if (e != null) lista.add(e);
        }
        lista.sort(Comparator.comparing(Evento::instante));
        this.eventosLider = lista;
    }

    public static void main(String[] args) throws IOException {
        if (args.length < 2) {
            System.err.println("Uso: java [-Dref=<pastaLiderAntes>] tpf.ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]");
            System.exit(2);
        }
        Path lider = Path.of(args[0]);
        Path falhas = null;
        List<Replica> reps = new ArrayList<>();
        for (int i = 1; i < args.length; i++) {
            Path p = Path.of(args[i]);
            if (i == args.length - 1 && Files.isRegularFile(p)) {
                falhas = p;
            } else {
                reps.addAll(encontrarReplicas(p));
            }
        }
        String ref = System.getProperty("ref");
        int r = Integer.getInteger("tpf.r", 3);
        ArquivoCheck c = new ArquivoCheck(lider, ref == null ? lider : Path.of(ref), reps, falhas, r);
        System.exit(c.correr() ? 0 : 1);
    }

    boolean correr() throws IOException {
        System.out.println("ArquivoCheck: líder " + pastaLider + (pastaRef.equals(pastaLider) ? "" : ", referência " + pastaRef)
                + ", réplicas " + replicas.stream().map(Replica::id).toList() + ", R=" + r);
        durabilidade();
        replicacaoFinal();
        ocupacao();
        reparacoes();
        zeroKnowledge();
        integridade();
        System.out.println();
        System.out.println("== Resultado: "
                + (durabilidadeFalhou ? "FALHA (registos DURAVEL perdidos)" : "0 registos duráveis perdidos")
                + " | " + (zeroKnowledgeFalhou ? "FALHA (texto em claro nas réplicas)" : "0 texto em claro"));
        return !durabilidadeFalhou && !zeroKnowledgeFalhou;
    }

    // ================================================================== 1. Durabilidade

    void durabilidade() throws IOException {
        titulo("1. Durabilidade");
        Map<Long, String> finais = lerRegistos(pastaLider.resolve("registos.log"));

        // LSN da execução de referência: registos.log de referência + eventos REGISTO
        Map<Long, String> refLog = lerRegistos(pastaRef.resolve("registos.log"));
        TreeSet<Long> referencia = new TreeSet<>(refLog.keySet());
        for (Evento e : eventosLider) {
            if (e.tipo().equals("REGISTO")) {
                Long lsn = campoLong(e.detalhe(), "lsn=");
                if (lsn != null) referencia.add(lsn);
            }
        }

        // SELADO: chunkId=<id> lsn=<a>-<b> ... ; DURAVEL: <chunkId> copias=...
        Map<String, long[]> selados = new HashMap<>();
        Set<String> duraveis = new HashSet<>();
        Map<String, Instant> quandoDuravel = new HashMap<>();
        for (Evento e : eventosLider) {
            if (e.tipo().equals("SELADO")) {
                String id = campo(e.detalhe(), "chunkId=");
                String lsn = campo(e.detalhe(), "lsn=");
                if (id != null && lsn != null && lsn.contains("-")) {
                    String[] ab = lsn.split("-");
                    selados.put(id, new long[]{Long.parseLong(ab[0]), Long.parseLong(ab[1])});
                }
            } else if (e.tipo().equals("DURAVEL")) {
                String id = e.detalhe().split(" ")[0];
                duraveis.add(id);
                quandoDuravel.putIfAbsent(id, e.instante());
            }
        }
        // MANIFESTO publicados pelo líder da referência (antes da falha). Um chunk DURAVEL só sobrevive
        // à perda do disco do líder se algum manifesto publicado DEPOIS de ficar DURAVEL o incluir.
        List<Instant> manifestosRef = new ArrayList<>();
        for (String l : lerLinhas(pastaRef.resolve("eventos-lider.txt"))) {
            Evento e = parseEvento(l);
            if (e != null && e.tipo().equals("MANIFESTO")) manifestosRef.add(e.instante());
        }
        // um chunk que está no catálogo da referência ou no final como DURAVEL também conta
        // (p. ex. chunks selados numa execução anterior, cujo SELADO já não está nos eventos)
        List<String[]> catalogos = new ArrayList<>(lerCatalogo(pastaRef.resolve("catalogo.txt")));
        catalogos.addAll(lerCatalogo(pastaLider.resolve("catalogo.txt")));
        for (String[] c : catalogos) {
            if (c[5].equals("DURAVEL")) duraveis.add(c[0]);
            selados.putIfAbsent(c[0], new long[]{Long.parseLong(c[1]), Long.parseLong(c[2])});
        }

        List<Long> nuncaSelados = new ArrayList<>(), semDuravel = new ArrayList<>(), duraveisPerdidos = new ArrayList<>();
        List<Long> duravelSemManifesto = new ArrayList<>();
        for (long lsn : referencia) {
            if (finais.containsKey(lsn)) continue;
            String chunk = null;
            for (Map.Entry<String, long[]> s : selados.entrySet()) {
                if (lsn >= s.getValue()[0] && lsn <= s.getValue()[1]) { chunk = s.getKey(); break; }
            }
            if (chunk == null) nuncaSelados.add(lsn);
            else if (!duraveis.contains(chunk)) semDuravel.add(lsn);
            else {
                Instant t = quandoDuravel.get(chunk);
                boolean publicado = t == null || manifestosRef.stream().anyMatch(m -> m.isAfter(t));
                if (publicado) duraveisPerdidos.add(lsn);
                else duravelSemManifesto.add(lsn);
            }
        }
        // registos presentes nos dois mas com texto diferente (só se houver registos.log de referência)
        List<Long> diferentes = new ArrayList<>();
        for (Map.Entry<Long, String> e : refLog.entrySet()) {
            String f = finais.get(e.getKey());
            if (f != null && !f.equals(e.getValue())) diferentes.add(e.getKey());
        }

        long maxRef = referencia.isEmpty() ? 0 : referencia.last();
        System.out.printf("LSN na referência: %d (1-%d) | no registos.log final: %d%n", referencia.size(), maxRef, finais.size());
        System.out.println("Em falta, nunca selados (chunk aberto):      " + resumoLsn(nuncaSelados));
        System.out.println("Em falta, selados sem DURAVEL:               " + resumoLsn(semDuravel));
        System.out.println("Em falta, DURAVEL sem manifesto publicado:   " + resumoLsn(duravelSemManifesto)
                + (duravelSemManifesto.isEmpty() ? "" : "  (ficou DURAVEL depois do último MANIFESTO: janela §19)"));
        System.out.println("Em falta, DURAVEL e publicado (não devia):   " + resumoLsn(duraveisPerdidos));
        if (!refLog.isEmpty()) System.out.println("Presentes mas com conteúdo diferente:        " + resumoLsn(diferentes));
        if (!duraveisPerdidos.isEmpty() || !diferentes.isEmpty()) durabilidadeFalhou = true;
    }

    // ================================================================== 2. Replicação final

    void replicacaoFinal() throws IOException {
        titulo("2. Replicação final");
        Map<String, Set<String>> real = new TreeMap<>();          // chunkId -> réplicas que o têm de facto
        for (Replica rep : replicas) {
            for (String id : chunksNaPasta(rep.dados())) real.computeIfAbsent(id, k -> new TreeSet<>()).add(rep.id());
        }
        List<String[]> catalogo = lerCatalogo(pastaLider.resolve("catalogo.txt"));
        int abaixo = 0, igual = 0, acima = 0, divergentes = 0;
        System.out.println("chunk (LSN)                    | real            | catálogo        | cópias");
        Set<String> noCatalogo = new HashSet<>();
        for (String[] c : catalogo) {
            String id = c[0];
            noCatalogo.add(id);
            Set<String> temReal = real.getOrDefault(id, Set.of());
            Set<String> temCat = c[4].isEmpty() ? Set.of() : new TreeSet<>(List.of(c[4].split(",")));
            int n = temReal.size();
            if (n < r) abaixo++; else if (n == r) igual++; else acima++;
            boolean diverge = !temReal.equals(temCat);
            if (diverge) divergentes++;
            System.out.printf("%s… (%s-%s)%s | %-15s | %-15s | %d%s%n", id.substring(0, 12), c[1], c[2],
                    " ".repeat(Math.max(0, 14 - c[1].length() - c[2].length())),
                    String.join(",", temReal), String.join(",", temCat), n,
                    (n < r ? "  < R" : n > r ? "  > R" : "") + (diverge ? "  (catálogo diferente)" : ""));
        }
        List<String> orfaos = new ArrayList<>();
        for (Map.Entry<String, Set<String>> e : real.entrySet()) {
            if (!noCatalogo.contains(e.getKey())) orfaos.add(e.getKey().substring(0, 12) + "… em " + e.getValue());
        }
        System.out.printf("Chunks: %d | < R: %d | = R: %d | > R: %d | catálogo diferente do real: %d%n",
                catalogo.size(), abaixo, igual, acima, divergentes);
        System.out.println("Chunks nas réplicas que o catálogo não conhece: " + (orfaos.isEmpty() ? "0" : orfaos));
    }

    // ================================================================== 3. Ocupação

    void ocupacao() throws IOException {
        titulo("3. Ocupação");
        List<Double> pcts = new ArrayList<>();
        for (Replica rep : replicas) {
            long usados = 0;
            for (String id : chunksNaPasta(rep.dados())) usados += Files.size(rep.dados().resolve(id + ".bin"));
            Long quota = quotaDe(rep);
            if (quota == null || quota <= 0) {
                System.out.printf("%-6s usados %10d B | quota desconhecida (usa -Dquota.%s=<bytes>)%n", rep.id(), usados, rep.id());
                continue;
            }
            double pct = 100.0 * usados / quota;
            pcts.add(pct);
            System.out.printf("%-6s usados %10d B | quota %10d B | %6.2f %%%n", rep.id(), usados, quota, pct);
        }
        if (!pcts.isEmpty()) {
            double media = pcts.stream().mapToDouble(d -> d).average().orElse(0);
            double var = pcts.stream().mapToDouble(d -> (d - media) * (d - media)).sum() / pcts.size();
            System.out.printf("Média %.2f %% | desvio-padrão das percentagens %.2f pontos%n", media, Math.sqrt(var));
        }
    }

    // ================================================================== 4. Reparações

    void reparacoes() throws IOException {
        titulo("4. Reparações");
        if (falhas == null) {
            System.out.println("(sem falhas.txt)");
            return;
        }
        List<String[]> lista = new ArrayList<>();
        for (String l : lerLinhas(falhas)) {
            l = l.trim();
            if (l.isEmpty() || l.startsWith("#")) continue;
            String[] p = l.split(";");
            if (p.length < 2) { System.out.println("linha ignorada: " + l); continue; }
            lista.add(new String[]{p[0].trim(), p[1].trim()});
        }
        lista.sort(Comparator.comparing(f -> parseInstante(f[1])));
        System.out.println("réplica | falha (instante)            | MORTA    | 1.º REPARACAO | último ACK | chunks reparados");
        for (int i = 0; i < lista.size(); i++) {
            String id = lista.get(i)[0];
            Instant t0 = parseInstante(lista.get(i)[1]);
            Instant limite = i + 1 < lista.size() ? parseInstante(lista.get(i + 1)[1]) : Instant.MAX;

            Instant morta = null;
            for (Evento e : eventosLider) {
                if (e.instante().isBefore(t0)) continue;
                if (e.tipo().equals("ESTADO") && e.detalhe().startsWith(id + " ") && e.detalhe().endsWith("-> MORTA")) {
                    morta = e.instante();
                    break;
                }
            }
            Instant primeiraRep = null, ultimoAck = null;
            Set<String> reparados = new TreeSet<>();
            if (morta != null) {
                // REPARACAO;<chunkId>;<origem>;<destino> depois da MORTA e antes da falha seguinte
                Map<String, Instant> enviados = new HashMap<>();        // chunkId|destino -> instante
                for (Evento e : eventosLider) {
                    if (e.instante().isBefore(morta) || !e.instante().isBefore(limite)) continue;
                    if (e.tipo().equals("REPARACAO")) {
                        String[] p = e.detalhe().split(";");
                        if (p.length < 3) continue;
                        if (primeiraRep == null) primeiraRep = e.instante();
                        enviados.putIfAbsent(p[0] + "|" + p[2], e.instante());
                    } else if (e.tipo().equals("ACK")) {
                        // ACK;<chunkId> de <destino> copias=...
                        String[] p = e.detalhe().split(" ");
                        if (p.length >= 3 && enviados.containsKey(p[0] + "|" + p[2])) {
                            ultimoAck = e.instante();
                            reparados.add(p[0]);
                        }
                    }
                }
            }
            System.out.printf("%-7s | %-27s | %8s | %13s | %10s | %d%n", id, t0,
                    rel(t0, morta), rel(t0, primeiraRep), rel(t0, ultimoAck), reparados.size());
        }
        System.out.println("(tempos em segundos desde o instante da falha)");
    }

    // ================================================================== 5. Zero-knowledge

    void zeroKnowledge() throws IOException {
        titulo("5. Zero-knowledge");
        // todas as sequências de 9 bytes dos textos dos registos (líder final + referência)
        Set<String> janelas = new HashSet<>();
        Map<Long, String> textos = new HashMap<>(lerRegistos(pastaRef.resolve("registos.log")));
        textos.putAll(lerRegistos(pastaLider.resolve("registos.log")));
        for (String t : textos.values()) {
            String b = new String(t.getBytes(StandardCharsets.UTF_8), StandardCharsets.ISO_8859_1);
            for (int i = 0; i + JANELA_ZK <= b.length(); i++) janelas.add(b.substring(i, i + JANELA_ZK));
        }
        if (janelas.isEmpty()) {
            System.out.println("(registos.log sem textos com mais de 8 carateres: nada a procurar)");
            return;
        }
        int ficheiros = 0, violacoes = 0;
        for (Replica rep : replicas) {
            List<Path> lista = new ArrayList<>();
            try (Stream<Path> s = Files.walk(rep.dados())) {
                s.filter(Files::isRegularFile).forEach(lista::add);
            }
            if (Files.exists(rep.eventos())) lista.add(rep.eventos());
            int violRep = 0;
            for (Path f : lista) {
                ficheiros++;
                String b = new String(Files.readAllBytes(f), StandardCharsets.ISO_8859_1);
                for (int i = 0; i + JANELA_ZK <= b.length(); i++) {
                    String w = b.substring(i, i + JANELA_ZK);
                    if (janelas.contains(w)) {
                        violRep++;
                        if (violRep <= 3) System.out.println("  TEXTO EM CLARO em " + f + " posição " + i + ": \"" + w + "\"");
                        i += JANELA_ZK - 1;
                    }
                }
            }
            violacoes += violRep;
            System.out.printf("%-6s %d ficheiro(s) | ocorrências de texto em claro: %d%n", rep.id(), lista.size(), violRep);
        }
        System.out.println("Textos procurados: " + textos.size() + " registos (" + janelas.size()
                + " sequências de 9 bytes) em " + ficheiros + " ficheiros | ocorrências: " + violacoes);
        if (violacoes > 0) zeroKnowledgeFalhou = true;
    }

    // ================================================================== 6. Integridade

    void integridade() {
        titulo("6. Integridade");
        Map<String, int[]> porReplica = new TreeMap<>();            // [INTEGRIDADE, POSSE_FALHOU]
        Map<String, Set<String>> chunks = new TreeMap<>();
        for (Evento e : eventosLider) {
            int k = e.tipo().equals("INTEGRIDADE") ? 0 : e.tipo().equals("POSSE_FALHOU") ? 1 : -1;
            if (k < 0) continue;
            String[] p = e.detalhe().split(";");                     // <chunkId>;<replica>
            String rep = p.length >= 2 ? p[1] : "?";
            porReplica.computeIfAbsent(rep, x -> new int[2])[k]++;
            chunks.computeIfAbsent(rep, x -> new TreeSet<>()).add(p[0].length() > 12 ? p[0].substring(0, 12) + "…" : p[0]);
        }
        for (Replica rep : replicas) porReplica.putIfAbsent(rep.id(), new int[2]);
        System.out.println("réplica | INTEGRIDADE | POSSE_FALHOU | chunks");
        for (Map.Entry<String, int[]> e : porReplica.entrySet()) {
            System.out.printf("%-7s | %11d | %12d | %s%n", e.getKey(), e.getValue()[0], e.getValue()[1],
                    chunks.getOrDefault(e.getKey(), Set.of()));
        }
    }

    // ================================================================== auxiliares

    static List<Replica> encontrarReplicas(Path p) throws IOException {
        List<Replica> lista = new ArrayList<>();
        Path abs = p.toAbsolutePath().normalize();
        if (abs.getFileName() != null && abs.getFileName().toString().startsWith("dados-")) {
            String id = abs.getFileName().toString().substring("dados-".length());
            lista.add(new Replica(id, abs, abs.resolveSibling("eventos-" + id + ".txt")));
            return lista;
        }
        if (Files.isDirectory(abs)) {
            try (Stream<Path> s = Files.list(abs)) {
                s.filter(Files::isDirectory).filter(d -> d.getFileName().toString().startsWith("dados-"))
                        .sorted().forEach(d -> {
                            String id = d.getFileName().toString().substring("dados-".length());
                            lista.add(new Replica(id, d, abs.resolve("eventos-" + id + ".txt")));
                        });
            }
        }
        if (lista.isEmpty() && Files.isDirectory(abs)) {
            // pasta com as pastas de trabalho das réplicas (p. ex. reps/r1, reps/r2, ...)
            try (Stream<Path> s = Files.list(abs)) {
                for (Path d : s.filter(Files::isDirectory).sorted().toList()) {
                    try (Stream<Path> s2 = Files.list(d)) {
                        if (s2.anyMatch(x -> x.getFileName().toString().startsWith("dados-"))) {
                            lista.addAll(encontrarReplicas(d));
                        }
                    }
                }
            }
        }
        if (lista.isEmpty()) System.err.println("Aviso: nenhuma pasta dados-<id>/ em " + p);
        return lista;
    }

    // chunkIds (64 hex) com .bin numa pasta dados-<id>/; o manifesto.bin não conta
    static List<String> chunksNaPasta(Path dados) throws IOException {
        List<String> ids = new ArrayList<>();
        if (!Files.isDirectory(dados)) return ids;
        try (Stream<Path> s = Files.list(dados)) {
            s.map(f -> f.getFileName().toString())
                    .filter(n -> n.matches("[0-9a-f]{64}\\.bin"))
                    .forEach(n -> ids.add(n.substring(0, 64)));
        }
        Collections.sort(ids);
        return ids;
    }

    Long quotaDe(Replica rep) throws IOException {
        Long q = Long.getLong("quota." + rep.id());
        if (q != null) return q;
        Long ultima = null;
        for (String l : lerLinhas(rep.eventos())) {
            Evento e = parseEvento(l);
            if (e != null && e.tipo().equals("INICIO")) ultima = campoLong(e.detalhe(), "quota=");
        }
        return ultima;
    }

    // registos.log: lsn;instante;autor;canal;textoB64 -> lsn -> texto
    static Map<Long, String> lerRegistos(Path f) throws IOException {
        Map<Long, String> m = new TreeMap<>();
        for (String l : lerLinhas(f)) {
            String[] p = l.trim().split(";", -1);
            if (p.length != 5) continue;
            try {
                m.put(Long.parseLong(p[0]), new String(Base64.getDecoder().decode(p[4]), StandardCharsets.UTF_8));
            } catch (IllegalArgumentException e) {
                // linha estragada: ignorada
            }
        }
        return m;
    }

    // catalogo.txt: chunkId;lsnDe;lsnAte;tamanho;replicas;estado
    static List<String[]> lerCatalogo(Path f) throws IOException {
        List<String[]> l = new ArrayList<>();
        for (String linha : lerLinhas(f)) {
            String[] p = linha.trim().split(";", -1);
            if (p.length == 6) l.add(p);
        }
        return l;
    }

    static List<String> lerLinhas(Path f) throws IOException {
        if (f == null || !Files.isRegularFile(f)) return List.of();
        return Files.readAllLines(f, StandardCharsets.UTF_8);
    }

    static Evento parseEvento(String l) {
        String[] p = l.split(";", 3);
        if (p.length < 3) return null;
        try {
            return new Evento(Instant.parse(p[0]), p[1], p[2]);
        } catch (RuntimeException e) {
            return null;
        }
    }

    static Instant parseInstante(String s) {
        try {
            return Instant.parse(s);
        } catch (RuntimeException e) {
            return Instant.ofEpochMilli(Long.parseLong(s));
        }
    }

    // valor depois de "chave" até ao próximo espaço
    static String campo(String detalhe, String chave) {
        int i = detalhe.indexOf(chave);
        if (i < 0) return null;
        int f = detalhe.indexOf(' ', i);
        return detalhe.substring(i + chave.length(), f < 0 ? detalhe.length() : f);
    }

    static Long campoLong(String detalhe, String chave) {
        String v = campo(detalhe, chave);
        try {
            return v == null ? null : Long.parseLong(v);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    static String rel(Instant t0, Instant t) {
        return t == null ? "—" : String.format("%.1f s", Duration.between(t0, t).toMillis() / 1000.0);
    }

    static String resumoLsn(List<Long> lsns) {
        if (lsns.isEmpty()) return "0";
        StringBuilder sb = new StringBuilder(lsns.size() + " (");
        long ini = lsns.get(0), ant = ini;
        List<String> partes = new ArrayList<>();
        for (int i = 1; i <= lsns.size(); i++) {
            if (i < lsns.size() && lsns.get(i) == ant + 1) { ant = lsns.get(i); continue; }
            partes.add(ini == ant ? String.valueOf(ini) : ini + "-" + ant);
            if (i < lsns.size()) { ini = lsns.get(i); ant = ini; }
        }
        return sb.append(String.join(", ", partes)).append(")").toString();
    }

    static void titulo(String t) {
        System.out.println();
        System.out.println("== " + t);
    }
}
