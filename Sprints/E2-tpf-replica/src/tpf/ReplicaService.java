package tpf;

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.MessageDigest;
import java.security.PrivateKey;
import java.security.Signature;
import java.security.spec.PKCS8EncodedKeySpec;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Serviço de réplica: guarda chunks cifrados enviados pelo líder.
 *
 *   java tpf.ReplicaService <id> <url> <quotaBytes> [token]
 *   ex.: java tpf.ReplicaService r1 ws://localhost:8765 8000000 <token do /replica-token>
 *
 * Pasta dados-<id>/ (relativa à pasta de trabalho):
 *   privada.pk8          chave privada Ed25519 (PKCS#8), só o dono lê
 *   publica.x509         chave pública Ed25519 (X.509), só o dono lê
 *   registada            marca: o 1.º registo já foi aceite (as ligações seguintes enviam só OLA;<id>)
 *   <chunkId>.bin/.hdr   chunks recebidos por STORE
 *   manifesto.bin        (sprint 4) último MANIFESTO recebido do líder, guardado tal como chegou
 *                        (a mensagem inteira, em texto), só se a versão for superior à guardada.
 *                        Não é um chunk: não conta nos usados nem no INVENTARIO.
 * Eventos: eventos-<id>.txt (instante;EVENTO;detalhe), ao lado da pasta dados-<id>/.
 *
 * Concorrência: tudo o que mexe no estado (ligação, usados, ficheiros) corre numa única thread,
 * a do executor 'replica'. As callbacks do WebSocket (threads do HttpClient) só passam o trabalho
 * para essa thread. Assim não há duas mensagens enviadas ao mesmo tempo nem corridas sobre 'usados'.
 */
public final class ReplicaService {

    private static final Pattern ID_VALIDO = Pattern.compile("[A-Za-z0-9_-]+");
    private static final Pattern CHUNK_ID_VALIDO = Pattern.compile("[0-9a-f]{64}");
    private static final long TIMEOUT_ENVIO_MS = 5000;

    // ---- configuração ----
    private final String id;
    private final URI url;
    private final long quota;
    private final String token;              // só usado no 1.º registo
    private final Path pasta;                // dados-<id>/
    private final Path eventos;              // eventos-<id>.txt
    private final Path marcaRegistada;       // dados-<id>/registada
    private final Path manifestoPath;        // dados-<id>/manifesto.bin
    private final PrivateKey privada;
    private final String publicaB64;

    // ---- estado: só lido e alterado na thread 'replica' ----
    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(
            r -> new Thread(r, "replica"));
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private WebSocket ws;                    // ligação atual (null se desligada)
    private int geracao;                     // número da ligação atual: ignora callbacks de ligações antigas
    private long instanteProva = -1;         // quando foi enviada a PROVA nesta ligação (-1: ainda não)
    private boolean ligacaoConfirmada;       // a ligação sobreviveu à autenticação
    private long backoffMs = Wire.BACKOFF_MIN_MS;
    private long usados;                     // soma dos .bin dos chunks da pasta
    private long versaoManifesto;            // versão do manifesto guardado (0: nenhum); vai no HB

    public static void main(String[] args) throws Exception {
        if (args.length < 3 || args.length > 4) {
            System.err.println("Uso: java tpf.ReplicaService <id> <url> <quotaBytes> [token]");
            System.exit(2);
        }
        String id = args[0];
        if (!ID_VALIDO.matcher(id).matches()) {
            System.err.println("id inválido (só letras, dígitos, '-' e '_'): " + id);
            System.exit(2);
        }
        long quota = Long.parseLong(args[2]);
        String token = args.length == 4 ? args[3] : null;
        new ReplicaService(id, URI.create(args[1]), quota, token).iniciar();
    }

    public ReplicaService(String id, URI url, long quota, String token) throws IOException, GeneralSecurityException {
        this.id = id;
        this.url = url;
        this.quota = quota;
        this.token = token;
        this.pasta = Path.of("dados-" + id);
        this.eventos = Path.of("eventos-" + id + ".txt");
        this.marcaRegistada = pasta.resolve("registada");
        this.manifestoPath = pasta.resolve("manifesto.bin");

        Files.createDirectories(pasta);
        KeyPair par = carregarOuGerarChaves();
        this.privada = par.getPrivate();
        this.publicaB64 = Base64.getEncoder().encodeToString(par.getPublic().getEncoded());
        this.usados = calcularUsados();
        this.versaoManifesto = lerVersaoManifesto();
    }

    private void iniciar() {
        System.out.println("Réplica " + id + ": quota " + quota + " bytes, usados " + usados
                + " bytes, líder " + url);
        // a quota não fica em nenhum ficheiro: este evento é o que o ArquivoCheck lê para a Ocupação
        evento("INICIO", "quota=" + quota + " usados=" + usados);
        executor.execute(this::ligar);
        executor.scheduleAtFixedRate(this::enviarHeartbeat,
                Wire.PERIODO_HB_MS, Wire.PERIODO_HB_MS, TimeUnit.MILLISECONDS);
    }

    // =====================================================================
    // Ponto 6: chaves Ed25519 e espaço usado
    // =====================================================================

    // lê o par de chaves de dados-<id>/ ou, se não existir, cria-o (só o dono pode ler)
    private KeyPair carregarOuGerarChaves() throws IOException, GeneralSecurityException {
        Path privPath = pasta.resolve("privada.pk8");
        Path pubPath = pasta.resolve("publica.x509");
        KeyFactory kf = KeyFactory.getInstance("Ed25519");

        if (Files.exists(privPath) && Files.exists(pubPath)) {
            PrivateKey priv = kf.generatePrivate(new PKCS8EncodedKeySpec(Files.readAllBytes(privPath)));
            var pub = kf.generatePublic(new java.security.spec.X509EncodedKeySpec(Files.readAllBytes(pubPath)));
            return new KeyPair(pub, priv);
        }
        if (Files.exists(privPath) || Files.exists(pubPath)) {
            throw new IOException("falta uma das chaves em " + pasta + " (privada.pk8 / publica.x509)");
        }

        KeyPair par = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        Files.write(privPath, par.getPrivate().getEncoded(), StandardOpenOption.CREATE_NEW);   // PKCS#8
        Files.write(pubPath, par.getPublic().getEncoded(), StandardOpenOption.CREATE_NEW);     // X.509
        soDono(privPath);
        soDono(pubPath);
        System.out.println("Par de chaves Ed25519 criado em " + pasta);
        return par;
    }

    private static void soDono(Path p) throws IOException {
        try {
            Files.setPosixFilePermissions(p, PosixFilePermissions.fromString("rw-------"));
        } catch (UnsupportedOperationException e) {     // Windows
            File f = p.toFile();
            f.setReadable(false, false);
            f.setWritable(false, false);
            f.setReadable(true, true);
            f.setWritable(true, true);
        }
    }

    // soma o tamanho de todos os .bin de chunks da pasta
    private long calcularUsados() throws IOException {
        long total = 0;
        for (Path bin : listarBins()) {
            total += Files.size(bin);
        }
        return total;
    }

    // só os <chunkId>.bin: o manifesto.bin (sprint 4) não é um chunk
    private List<Path> listarBins() throws IOException {
        try (Stream<Path> s = Files.list(pasta)) {
            return s.filter(p -> {
                String nome = p.getFileName().toString();
                return nome.endsWith(".bin")
                        && CHUNK_ID_VALIDO.matcher(nome.substring(0, nome.length() - 4)).matches();
            }).sorted().toList();
        }
    }

    // versão do manifesto guardado em manifesto.bin, ou 0 se não houver (ou se estiver ilegível)
    private long lerVersaoManifesto() {
        if (!Files.exists(manifestoPath)) {
            return 0;
        }
        try {
            String texto = Files.readString(manifestoPath, StandardCharsets.UTF_8);
            return Wire.Manifesto.decode(texto).versao();
        } catch (IOException | IllegalArgumentException e) {
            System.err.println("manifesto.bin ilegível, ignorado: " + e.getMessage());
            return 0;
        }
    }

    // =====================================================================
    // Ponto 7: ligação, autenticação e religação com backoff exponencial
    // =====================================================================

    private void ligar() {
        int minhaGeracao = ++geracao;
        try {
            ws = http.newWebSocketBuilder()
                    .buildAsync(url, new Ouvinte(minhaGeracao))
                    .get(10, TimeUnit.SECONDS);
        } catch (Exception e) {
            ws = null;
            evento("ERRO", "ligação a " + url + " falhou: " + causa(e));
            agendarReligacao();
            return;
        }
        instanteProva = -1;
        ligacaoConfirmada = false;
        evento("LIGADO", url.toString());

        // 1.º registo: OLA com chave e token; seguintes: só OLA;<id>
        boolean primeiro = !Files.exists(marcaRegistada);
        if (primeiro && token != null) {
            enviar("OLA;" + id + ";" + publicaB64 + ";" + token);
        } else {
            if (primeiro) {
                evento("ERRO", "1.º registo sem token: o hub vai recusar (use /replica-token)");
            }
            enviar("OLA;" + id);
        }
    }

    private void agendarReligacao() {
        long espera = backoffMs;
        evento("RELIGAR", String.valueOf(espera));
        backoffMs = Math.min(backoffMs * 2, Wire.BACKOFF_MAX_MS);      // 1, 2, 4, 8, 16, 30, 30, ... s
        executor.schedule(this::ligar, espera, TimeUnit.MILLISECONDS);
    }

    // a ligação fechou ou deu erro (corre na thread 'replica')
    private void ligacaoTerminou(int g, String motivo) {
        if (g != geracao || ws == null) {
            return;                                     // callback de uma ligação antiga, ou já tratada
        }
        ws = null;
        evento("DESLIGADO", motivo);
        agendarReligacao();
    }

    // trata uma mensagem completa recebida do hub (corre na thread 'replica')
    private void tratarMensagem(int g, String msg) {
        if (g != geracao || ws == null) {
            return;
        }
        if (msg.startsWith("DESAFIO;")) {
            tratarDesafio(msg.substring("DESAFIO;".length()).trim());
            return;
        }
        try {
            switch (Wire.tipo(msg)) {
                case "STORE"       -> tratarStore(msg);
                // sprint 4
                case "FETCH"       -> tratarFetch(Wire.Fetch.decode(msg));
                case "DELETE"      -> tratarDelete(Wire.Delete.decode(msg));
                case "POSSE?"      -> tratarPosse(Wire.PedidoPosse.decode(msg));
                case "MANIFESTO"   -> tratarManifesto(msg, Wire.Manifesto.decode(msg));
                case "MANIFESTO?"  -> tratarPedidoManifesto(Wire.PedidoManifesto.decode(msg));
                case "INVENTARIO?" -> enviarInventario(Wire.PedidoInventario.decode(msg).pedido());
                default            -> evento("ERRO", "mensagem desconhecida: " + resumo(msg));
            }
        } catch (IllegalArgumentException e) {           // decode falhou: campos, números ou Base64
            evento("ERRO", "mensagem mal formada: " + e.getMessage());
        }
    }

    // DESAFIO;<nonceB64> -> PROVA, SUB e INVENTARIO
    private void tratarDesafio(String nonceB64) {
        try {
            Signature s = Signature.getInstance("Ed25519");
            s.initSign(privada);
            s.update(("tpf-registo|" + id + "|" + nonceB64).getBytes(StandardCharsets.UTF_8));
            String assinatura = Base64.getEncoder().encodeToString(s.sign());

            enviar("PROVA;" + id + ";" + assinatura);
            instanteProva = System.currentTimeMillis();
            enviar("SUB;" + Wire.topicoReplica(id));
            enviar("SUB;" + Wire.TOPICO_CTL);
            enviarInventario();
        } catch (GeneralSecurityException e) {
            evento("ERRO", "assinatura falhou: " + e.getMessage());
        }
    }

    // =====================================================================
    // Ponto 8: heartbeat e inventário
    // =====================================================================

    // corre de PERIODO_HB_MS em PERIODO_HB_MS na thread 'replica'
    private void enviarHeartbeat() {
        if (ws == null || instanteProva < 0) {
            return;                                     // desligada ou ainda não autenticada
        }
        // sprint 4: o 5.º campo é a versão do manifesto guardado (0 se não houver)
        enviar("PUB;" + Wire.TOPICO_LIDER + ";" + new Wire.Hb(id, usados, quota, versaoManifesto).encode());

        // Se a PROVA fosse recusada, o hub fechava a ligação logo a seguir. Se a ligação continua
        // aberta pelo menos 1 s depois da PROVA, considera-se bem-sucedida: o backoff volta ao mínimo
        // e o 1.º registo fica marcado (as ligações seguintes já não enviam chave nem token).
        if (!ligacaoConfirmada && ws != null && System.currentTimeMillis() - instanteProva >= 1000) {
            ligacaoConfirmada = true;
            backoffMs = Wire.BACKOFF_MIN_MS;
            if (!Files.exists(marcaRegistada)) {
                try {
                    Files.writeString(marcaRegistada, Instant.now() + "\n");
                } catch (IOException e) {
                    evento("ERRO", "não foi possível criar " + marcaRegistada + ": " + e.getMessage());
                }
            }
        }
    }

    // INVENTARIO;<replica>;<pedido>;<n>;<chunkIds>. Sem pedido (depois de cada ligação) vai "-".
    private void enviarInventario() {
        enviarInventario(Wire.PEDIDO_ESPONTANEO);
    }

    private void enviarInventario(String pedido) {
        try {
            List<String> ids = listarBins().stream()
                    .map(p -> p.getFileName().toString().replace(".bin", ""))
                    .toList();
            enviar("PUB;" + Wire.TOPICO_LIDER + ";" + new Wire.Inventario(id, pedido, ids).encode());
        } catch (IOException e) {
            evento("ERRO", "inventário: " + e.getMessage());
        }
    }

    // =====================================================================
    // Ponto 9: STORE;<chunkId>;<hdrB64>;<binB64>
    // =====================================================================

    private void tratarStore(String msg) {
        String[] p = msg.split(";", 4);
        if (p.length != 4) {
            evento("ERRO", "STORE mal formado: " + resumo(msg));
            return;
        }
        String chunkId = p[1].trim();
        if (!CHUNK_ID_VALIDO.matcher(chunkId).matches()) {    // também impede nomes de ficheiro perigosos
            evento("ERRO", "STORE com chunkId inválido: " + resumo(chunkId));
            return;
        }
        byte[] hdr;
        byte[] bin;
        try {
            hdr = Base64.getDecoder().decode(p[2].trim());
            bin = Base64.getDecoder().decode(p[3].trim());
        } catch (IllegalArgumentException e) {
            evento("ERRO", "STORE " + chunkId + " com Base64 inválido");
            return;
        }

        try {
            Path binPath = pasta.resolve(chunkId + ".bin");
            Path hdrPath = pasta.resolve(chunkId + ".hdr");

            // já existe (e está íntegro): ACK sem reescrever
            if (Files.exists(binPath) && Files.exists(hdrPath)
                    && sha256Hex(Files.readAllBytes(binPath)).equals(chunkId)) {
                evento("STORE", chunkId + " já existe: ACK sem reescrever");
                enviarAck(chunkId);
                return;
            }

            // quota
            if (usados + bin.length > quota) {
                evento("QUOTA", chunkId + " " + bin.length + " bytes não cabe (usados=" + usados
                        + " quota=" + quota + ")");
                return;
            }

            // integridade: o nome tem de ser o SHA-256 do .bin
            String sha = sha256Hex(bin);
            if (!sha.equals(chunkId)) {
                evento("ERRO", "STORE " + chunkId + " recusado: SHA-256 do .bin é " + sha);
                return;
            }

            // Falha 3 (ensaio): envia o ACK ANTES de gravar e termina logo a seguir, como se a máquina
            // fosse abaixo. O líder conta uma cópia que não existe no disco desta réplica.
            if (Wire.FALHA3_ACK_ANTES) {
                enviar("PUB;" + Wire.TOPICO_LIDER + ";ACK;" + id + ";" + chunkId + ";" + sha);
                evento("ERRO", "FALHA3: ACK de " + chunkId + " enviado antes de gravar; a terminar");
                Runtime.getRuntime().halt(1);
            }

            // gravar .hdr e depois .bin (temporário + fsync + ATOMIC_MOVE); só depois o ACK
            boolean substitui = Files.exists(binPath);
            long antigo = substitui ? Files.size(binPath) : 0;
            gravarAtomico(hdrPath, hdr);
            gravarAtomico(binPath, bin);
            usados += bin.length - antigo;
            evento("STORE", chunkId + " " + bin.length + " bytes (usados=" + usados + ")");
            enviarAck(chunkId);
        } catch (IOException | GeneralSecurityException e) {
            evento("ERRO", "STORE " + chunkId + " falhou: " + e.getMessage());
        }
    }

    // =====================================================================
    // Sprint 4: FETCH, DELETE, POSSE?, MANIFESTO, MANIFESTO?
    // =====================================================================

    // FETCH;<pedido>;<chunkId> -> DATA com o .hdr e o .bin tal como estão no disco.
    // Se o chunk não existir, não responde. Não verifica o conteúdo: quem verifica é o líder.
    private void tratarFetch(Wire.Fetch f) {
        if (!CHUNK_ID_VALIDO.matcher(f.chunkId()).matches()) {
            evento("ERRO", "FETCH com chunkId inválido: " + resumo(f.chunkId()));
            return;
        }
        Path binPath = pasta.resolve(f.chunkId() + ".bin");
        Path hdrPath = pasta.resolve(f.chunkId() + ".hdr");
        if (!Files.exists(binPath) || !Files.exists(hdrPath)) {
            System.out.println("FETCH " + f.chunkId() + ": não existe, sem resposta");
            return;
        }
        try {
            String[] h = Files.readString(hdrPath, StandardCharsets.UTF_8).trim().split(";");
            if (h.length != 3) {
                evento("ERRO", "FETCH " + f.chunkId() + ": .hdr mal formado");
                return;
            }
            Wire.Data d = new Wire.Data(id, f.pedido(), f.chunkId(), Integer.parseInt(h[0]),
                    Base64.getDecoder().decode(h[1]), Base64.getDecoder().decode(h[2]),
                    Files.readAllBytes(binPath));
            enviar("PUB;" + Wire.TOPICO_LIDER + ";" + d.encode());
        } catch (IOException | IllegalArgumentException e) {
            evento("ERRO", "FETCH " + f.chunkId() + " falhou: " + e.getMessage());
        }
    }

    // DELETE;<chunkId> -> apaga .bin e .hdr, atualiza os usados e regista REMOVIDO
    private void tratarDelete(Wire.Delete d) {
        if (!CHUNK_ID_VALIDO.matcher(d.chunkId()).matches()) {
            evento("ERRO", "DELETE com chunkId inválido: " + resumo(d.chunkId()));
            return;
        }
        Path binPath = pasta.resolve(d.chunkId() + ".bin");
        Path hdrPath = pasta.resolve(d.chunkId() + ".hdr");
        try {
            long tamanho = Files.exists(binPath) ? Files.size(binPath) : 0;
            boolean apagou = Files.deleteIfExists(binPath);
            Files.deleteIfExists(hdrPath);
            if (apagou) {
                usados -= tamanho;
                evento("REMOVIDO", d.chunkId() + " " + tamanho + " bytes (usados=" + usados + ")");
            } else {
                System.out.println("DELETE " + d.chunkId() + ": já não existia");
            }
        } catch (IOException e) {
            evento("ERRO", "DELETE " + d.chunkId() + " falhou: " + e.getMessage());
        }
    }

    // POSSE?;<pedido>;<chunkId>;<inicio>;<comprimento>;<nonce> -> POSSE com SHA-256(nonce || bytes),
    // em que bytes são <comprimento> bytes do .bin a partir de <inicio>. Sem o chunk, não responde.
    private void tratarPosse(Wire.PedidoPosse p) {
        if (!CHUNK_ID_VALIDO.matcher(p.chunkId()).matches() || p.inicio() < 0 || p.comprimento() < 0) {
            evento("ERRO", "POSSE? inválido: " + resumo(p.chunkId()));
            return;
        }
        Path binPath = pasta.resolve(p.chunkId() + ".bin");
        if (!Files.exists(binPath)) {
            System.out.println("POSSE? " + p.chunkId() + ": não existe, sem resposta");
            return;
        }
        try (FileChannel ch = FileChannel.open(binPath, StandardOpenOption.READ)) {
            ByteBuffer buf = ByteBuffer.allocate(p.comprimento());
            long pos = p.inicio();
            while (buf.hasRemaining()) {
                int n = ch.read(buf, pos);
                if (n < 0) {
                    break;                             // fim do ficheiro: usa só os bytes que existem
                }
                pos += n;
            }
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            md.update(p.nonce());
            md.update(buf.array(), 0, buf.position());
            String resposta = HexFormat.of().formatHex(md.digest());
            enviar("PUB;" + Wire.TOPICO_LIDER + ";" + new Wire.Posse(id, p.pedido(), resposta).encode());
        } catch (IOException | GeneralSecurityException e) {
            evento("ERRO", "POSSE? " + p.chunkId() + " falhou: " + e.getMessage());
        }
    }

    // MANIFESTO vindo do líder: guarda em manifesto.bin só se a versão for superior à guardada
    // (escrita atómica). A réplica não decifra nem verifica o manifesto.
    private void tratarManifesto(String msg, Wire.Manifesto m) {
        if (m.versao() <= versaoManifesto) {
            System.out.println("MANIFESTO v" + m.versao() + " ignorado (guardada v" + versaoManifesto + ")");
            return;
        }
        try {
            gravarAtomico(manifestoPath, m.encode().getBytes(StandardCharsets.UTF_8));
            versaoManifesto = m.versao();
            System.out.println("MANIFESTO v" + m.versao() + " guardado");
        } catch (IOException e) {
            evento("ERRO", "MANIFESTO v" + m.versao() + " não gravado: " + e.getMessage());
        }
    }

    // MANIFESTO?;<pedido> -> responde com o manifesto guardado, tal como foi recebido. Sem manifesto, não responde.
    private void tratarPedidoManifesto(Wire.PedidoManifesto p) {
        if (!Files.exists(manifestoPath)) {
            System.out.println("MANIFESTO? " + p.pedido() + ": sem manifesto guardado");
            return;
        }
        try {
            String texto = Files.readString(manifestoPath, StandardCharsets.UTF_8).trim();
            enviar("PUB;" + Wire.TOPICO_LIDER + ";" + texto);
        } catch (IOException e) {
            evento("ERRO", "MANIFESTO? falhou: " + e.getMessage());
        }
    }

    private void enviarAck(String chunkId) throws IOException, GeneralSecurityException {
        String sha = sha256Hex(Files.readAllBytes(pasta.resolve(chunkId + ".bin")));   // do ficheiro gravado
        enviar("PUB;" + Wire.TOPICO_LIDER + ";ACK;" + id + ";" + chunkId + ";" + sha);
    }

    private static void gravarAtomico(Path destino, byte[] bytes) throws IOException {
        Path tmp = destino.resolveSibling(destino.getFileName() + ".tmp");
        try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE,
                StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
            ByteBuffer buf = ByteBuffer.wrap(bytes);
            while (buf.hasRemaining()) {
                ch.write(buf);
            }
            ch.force(true);
        }
        Files.move(tmp, destino, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    }

    private static String sha256Hex(byte[] dados) throws GeneralSecurityException {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(dados));
    }

    // =====================================================================
    // Envio, eventos (ponto 10) e auxiliares
    // =====================================================================

    // envia uma mensagem de texto; só é chamado na thread 'replica', por isso nunca há dois envios em curso
    private void enviar(String msg) {
        WebSocket atual = ws;
        if (atual == null) {
            return;
        }
        try {
            atual.sendText(msg, true).get(TIMEOUT_ENVIO_MS, TimeUnit.MILLISECONDS);
        } catch (Exception e) {
            evento("ERRO", "envio falhou: " + causa(e));
            atual.abort();
            ligacaoTerminou(geracao, "envio falhou");
        }
    }

    // instante;EVENTO;detalhe em eventos-<id>.txt (e na consola)
    private void evento(String tipo, String detalhe) {
        String linha = Instant.now() + ";" + tipo + ";" + detalhe;
        System.out.println(linha);
        try {
            Files.writeString(eventos, linha + "\n", StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            System.err.println("Falha ao escrever " + eventos + ": " + e.getMessage());
        }
    }

    private static String resumo(String s) {
        return s.length() <= 80 ? s : s.substring(0, 80) + "...";
    }

    private static String causa(Throwable e) {
        while (e.getCause() != null) {
            e = e.getCause();
        }
        return e.getClass().getSimpleName() + (e.getMessage() == null ? "" : ": " + e.getMessage());
    }

    // Callbacks do WebSocket (threads do HttpClient): só juntam os fragmentos e passam à thread 'replica'
    private final class Ouvinte implements WebSocket.Listener {
        private final int g;
        private final StringBuilder parcial = new StringBuilder();

        Ouvinte(int g) { this.g = g; }

        @Override
        public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
            parcial.append(data);                    // um STORE grande pode chegar em vários fragmentos
            if (last) {
                String msg = parcial.toString();
                parcial.setLength(0);
                executor.execute(() -> tratarMensagem(g, msg));
            }
            webSocket.request(1);
            return null;
        }

        @Override
        public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
            executor.execute(() -> ligacaoTerminou(g, "código " + statusCode
                    + (reason == null || reason.isEmpty() ? "" : " (" + reason + ")")));
            return null;
        }

        @Override
        public void onError(WebSocket webSocket, Throwable error) {
            executor.execute(() -> ligacaoTerminou(g, "erro: " + causa(error)));
        }
    }
}