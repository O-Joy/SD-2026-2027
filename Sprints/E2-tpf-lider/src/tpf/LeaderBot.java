package tpf;

import net.dv8tion.jda.api.JDA;
import net.dv8tion.jda.api.JDABuilder;
import net.dv8tion.jda.api.entities.Guild;
import net.dv8tion.jda.api.entities.channel.middleman.MessageChannel;
import net.dv8tion.jda.api.events.message.MessageReceivedEvent;
import net.dv8tion.jda.api.events.interaction.command.SlashCommandInteractionEvent;
import net.dv8tion.jda.api.hooks.ListenerAdapter;
import net.dv8tion.jda.api.interactions.commands.OptionType;
import net.dv8tion.jda.api.interactions.commands.build.Commands;
import net.dv8tion.jda.api.interactions.commands.build.OptionData;
import net.dv8tion.jda.api.interactions.commands.build.SubcommandData;
import net.dv8tion.jda.api.requests.GatewayIntent;
import net.dv8tion.jda.api.utils.FileUpload;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

public class LeaderBot extends ListenerAdapter {

    private static final Path PASTA_LIDER = Path.of("Sprints/E2-tpf-lider");
    private static final Path PASTA_SELADOS = PASTA_LIDER.resolve("selados");

    private final byte[] masterKey;
    private final RegistoLog registoLog;
    private final PubSubHub hub;
    private final Catalog catalog;
    private final EscritaReplicada escrita;
    private final DesafiosStore desafios;
    private final Recovery recovery;
    private final Reconciler reconciler;

    // estado das réplicas e colocação
    private final ReplicaRegistry replicaRegistry;
    private final ScheduledExecutorService monitor = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "monitor-replicas");
        t.setDaemon(true);
        return t;
    });

    // chunk aberto e selagem
    private Chunk chunkAberto = new Chunk();
    private final ScheduledExecutorService selador = Executors.newSingleThreadScheduledExecutor();
    private ScheduledFuture<?> selagemAgendada;          // selagem por tempo do chunk aberto

    public LeaderBot(byte[] masterKey, RegistoLog registoLog) throws IOException {
        this(masterKey, registoLog, false);
    }

    /**
     * @param recuperacaoTotal se true, o reconciliador só começa depois de recuperarTudo ter
     *        reconstruído o catálogo (senão o onInventario mandava apagar tudo o que as réplicas têm,
     *        porque o catálogo ainda está vazio)
     */
    public LeaderBot(byte[] masterKey, RegistoLog registoLog, boolean recuperacaoTotal) throws IOException {
        this.masterKey = masterKey;
        this.registoLog = registoLog;
        this.replicaRegistry = new ReplicaRegistry(this::eventoEstado);
        // a cada PERIODO_HB_MS / 2 (1 s) aplica SUSPEITA_MS e MORTA_MS a todas as réplicas
        long periodoVerificacao = Math.max(1, Wire.PERIODO_HB_MS / 2);
        monitor.scheduleAtFixedRate(() -> {
            try {
                replicaRegistry.atualizarEstados(System.currentTimeMillis());
            } catch (RuntimeException e) {
                System.err.println("Erro no monitor de réplicas: " + e.getMessage());
            }
        }, periodoVerificacao, periodoVerificacao, TimeUnit.MILLISECONDS);

        this.hub = new PubSubHub(
                Wire.PORTO,
                PASTA_LIDER.resolve("replicas.txt"),
                registoLog,
                this::onMensagemLider
        );
        this.hub.start();
        this.catalog = new Catalog(PASTA_LIDER.resolve("catalogo.txt"));
        this.escrita = new EscritaReplicada(catalog, replicaRegistry, hub, registoLog);
        this.desafios = new DesafiosStore(PASTA_LIDER.resolve("desafios.txt"));
        this.recovery = new Recovery(masterKey, catalog, replicaRegistry, hub, registoLog);
        this.reconciler = new Reconciler(
                catalog,
                replicaRegistry,
                hub,
                registoLog,
                masterKey,
                PASTA_LIDER.resolve("manifesto-versao.txt"),
                this::getVersoesManifesto,
                PASTA_SELADOS,
                escrita,
                desafios,
                recovery
        );
        if (!recuperacaoTotal) {
            this.reconciler.iniciar();
        }
    }

    /** Recuperação total (Pessoa D): ver Recovery.recuperarTudo. */
    public Recovery.ResultadoTotal recuperarTudo() throws IOException {
        Recovery.ResultadoTotal r = recovery.recuperarTudo(reconciler, registoLog);
        System.out.println("Recuperação total: " + (r.recuperou()
                ? "manifesto v" + r.versao() + ", LSN " + r.lsnDe() + "-" + r.lsnAte() + ", " + r.registos()
                + " registos" + (r.intervalosEmFalta().isEmpty() ? "" : ", em falta " + r.intervalosEmFalta())
                : "nenhum manifesto válido")
                + ". Próximo LSN: " + (registoLog.getUltimoLsn() + 1));
        return r;
    }

    public static void main(String[] args) {
        try {
            // 0. Recuperação total: o disco do líder foi perdido mas a master.key foi reposta.
            //    Tem de ser decidido ANTES de carregarOuGerar (que criaria uma master.key nova).
            boolean recuperacaoTotal = Files.exists(PASTA_LIDER.resolve("master.key"))
                    && !Files.exists(PASTA_LIDER.resolve("catalogo.txt"));

            // 1. Carregar ou gerar master.key ANTES de ligar ao Discord.
            // Se existir e não tiver 32 bytes, lança exceção e recusa arrancar.
            byte[] masterKey = MasterKey.carregarOuGerar(PASTA_LIDER.resolve("master.key"));
            System.out.println("master.key carregada com sucesso (" + masterKey.length + " bytes).");

            // 2. Inicializar o registo durável (lê o último LSN de registos.log)
            RegistoLog registoLog = new RegistoLog(
                    PASTA_LIDER.resolve("registos.log"),
                    PASTA_LIDER.resolve("eventos-lider.txt")
            );
            System.out.println("RegistoLog pronto. Último LSN recuperado: " + registoLog.getUltimoLsn());

            String token = Files.readString(PASTA_LIDER.resolve("token.txt")).trim();

            LeaderBot bot = new LeaderBot(masterKey, registoLog, recuperacaoTotal);
            if (recuperacaoTotal) {
                // corre antes de ligar ao Discord: enquanto recupera, ninguém consegue registar
                System.out.println("master.key sem catalogo.txt: recuperação total a partir das réplicas...");
                bot.recuperarTudo();
            }

            JDA jda = JDABuilder.createDefault(token)
                    .enableIntents(GatewayIntent.MESSAGE_CONTENT)
                    .addEventListeners(bot)
                    .build();

            jda.awaitReady();
            System.out.println("O LeaderBot acordou e está online!");

            if (jda.getGuilds().isEmpty()) {
                System.err.println("Erro: o bot não está em nenhum servidor. Convida-o primeiro.");
                return;
            }
            Guild guild = jda.getGuilds().get(0);

            jda.updateCommands().queue();

            guild.updateCommands().addCommands(
                    Commands.slash("estado", "Mostra o estado do sistema (Público)"),
                    Commands.slash("config", "Configura o sistema (Apenas Admins)")
                            .addSubcommands(new SubcommandData("r", "Altera o fator de replicação R")
                                    .addOptions(new OptionData(OptionType.INTEGER, "n", "novo valor de R", true)
                                            .setMinValue(1))),
                    Commands.slash("registar", "Regista um texto no arquivo")
                            .addOptions(new OptionData(OptionType.STRING, "texto", "texto a registar", true)
                                    .setMaxLength(1500)),
                    Commands.slash("recuperar", "Recupera os registos de um intervalo de LSN")
                            .addOptions(
                                    new OptionData(OptionType.INTEGER, "de", "primeiro LSN", true).setMinValue(0),
                                    new OptionData(OptionType.INTEGER, "ate", "último LSN", true).setMinValue(0)),
                    Commands.slash("replica-token", "Gera um token de registo de réplica (Apenas Admins)"),
                    Commands.slash("replica-remover", "Remove uma réplica (Apenas Admins)")
                            .addOption(OptionType.STRING, "id", "identificador da réplica", true),
                    Commands.slash("rajada", "Injeta registos sintéticos (Apenas Admins)")
                            .addOptions(
                                    new OptionData(OptionType.INTEGER, "n", "número de registos", true).setMinValue(1),
                                    new OptionData(OptionType.INTEGER, "intervalo_ms", "intervalo entre registos, em ms", true).setMinValue(0))
            ).queue(
                    ok -> System.out.println("Comandos registados no servidor " + guild.getName() + "!"),
                    erro -> System.err.println("Erro ao registar comandos: " + erro.getMessage())
            );

        } catch (Exception e) {
            System.err.println("Erro fatal ao iniciar o bot: " + e.getMessage());
            e.printStackTrace();
            System.exit(1);
        }
    }

    /**
     * Mensagens recebidas pelas réplicas no tópico tpf-lider (em processo),
     * já acompanhadas pelo id autenticado da ligação WebSocket.
     */
    private void onMensagemLider(String idAutenticado, String mensagem) {
        String[] partes = mensagem.split(";", 2);
        String tipo = partes[0];

        switch (tipo) {
            case "HB" -> onHeartbeat(idAutenticado, mensagem);
            case "INVENTARIO" -> {
                try {
                    Wire.Inventario inv = Wire.Inventario.decode(mensagem);   // o hub já verificou o <replica>
                    reconciler.onInventario(idAutenticado, inv.chunkIds());
                } catch (IllegalArgumentException e) {
                    erro("INVENTARIO mal formado de " + idAutenticado + ": " + e.getMessage());
                }
            }
            case "ACK" -> escrita.onAck(idAutenticado, mensagem);
            case "DATA" -> recovery.onData(idAutenticado, mensagem);
            case "POSSE" -> reconciler.onPosse(idAutenticado, mensagem);
            case "MANIFESTO" -> recovery.onManifesto(idAutenticado, mensagem);   // recuperação total
            default -> {
                System.err.println("[tpf-lider] Mensagem desconhecida de " + idAutenticado + ": " + mensagem);
            }
        }
    }

    // HB;<id>;<usados>;<quota>;<versaoManifesto>  (o <id> tem de ser o da ligação autenticada)
    private void onHeartbeat(String idAutenticado, String mensagem) {
        Wire.Hb hb;
        try {
            hb = Wire.Hb.decode(mensagem);
        } catch (IllegalArgumentException e) {
            erro("HB mal formado de " + idAutenticado + ": " + mensagem);
            return;
        }
        if (!hb.replica().equals(idAutenticado)) {
            erro("HB com id " + hb.replica() + " na ligação de " + idAutenticado);
            return;
        }
        versoesManifesto.put(idAutenticado, hb.versaoManifesto());
        replicaRegistry.onHeartbeat(idAutenticado, hb.usados(), hb.quota(), System.currentTimeMillis());
    }

    // versão do manifesto que cada réplica anunciou no último HB (para o /estado e o Reconciler)
    private final java.util.Map<String, Long> versoesManifesto = new java.util.concurrent.ConcurrentHashMap<>();

    public java.util.Map<String, Long> getVersoesManifesto() {
        return java.util.Collections.unmodifiableMap(versoesManifesto);
    }

    // recebe "ESTADO <id> <antigo> -> <novo>" do ReplicaRegistry / HeartbeatMonitor
    private void eventoEstado(String linha) {
        System.out.println(linha);
        try {
            registoLog.registarEvento(Instant.now().toString(), "ESTADO", linha.substring("ESTADO ".length()));
        } catch (IOException e) {
            System.err.println("Erro ao registar evento ESTADO: " + e.getMessage());
        }
    }

    private void erro(String motivo) {
        System.err.println("[ERRO] " + motivo);
        try {
            registoLog.registarEvento(Instant.now().toString(), "ERRO", motivo);
        } catch (IOException e) {
            System.err.println("Erro ao registar evento ERRO: " + e.getMessage());
        }
    }

    private int contarChunks(String replicaId) {
        return catalog.contarChunks(replicaId);
    }

    // texto do /estado: réplicas + replicação (<R / ==R / >R) + versão do manifesto + reparações em curso
    private String textoEstado() {
        List<ReplicaRegistry.Vista> vistas = replicaRegistry.snapshot();
        StringBuilder sb = new StringBuilder("**Réplicas** (")
                .append(replicaRegistry.contarVivas()).append(" vivas de ").append(vistas.size()).append(")\n");
        if (vistas.isEmpty()) {
            sb.append("(nenhuma réplica enviou heartbeat)\n");
        }
        for (ReplicaRegistry.Vista v : vistas) {
            double pct = v.quota() > 0 ? 100.0 * v.usados() / v.quota() : 0;
            sb.append(String.format("`%s` %s | ocupação %s / %s (%.1f%%) | chunks %d%n",
                    v.id(), v.estado(), bytesLegivel(v.usados()), bytesLegivel(v.quota()), pct,
                    contarChunks(v.id())));
        }

        int rAlvo = Wire.R;
        int menosR = 0, igualR = 0, maisR = 0;
        for (Catalog.Info c : catalog.todos()) {
            int n = catalog.copiasNaoMortas(c.chunkId(), replicaRegistry);
            if (n < rAlvo) menosR++;
            else if (n == rAlvo) igualR++;
            else maisR++;
        }

        sb.append("\n**Chunks**: ")
                .append(catalog.contarEstado(Catalog.Estado.SELADO)).append(" SELADO | ")
                .append(catalog.contarEstado(Catalog.Estado.DURAVEL)).append(" DURAVEL\n")
                .append("**Replicação (R=").append(rAlvo).append(")**: ")
                .append(menosR).append(" com < R | ")
                .append(igualR).append(" com == R | ")
                .append(maisR).append(" com > R cópias\n")
                .append("**Manifesto**: v").append(reconciler.versaoManifesto())
                .append(" | **Reparações em curso**: ").append(escrita.reparacoesEmCurso()).append("\n");
        return sb.toString();
    }

    static String bytesLegivel(long b) {
        if (b < 1024) return b + " B";
        if (b < 1024L * 1024) return String.format("%.1f KiB", b / 1024.0);
        return String.format("%.2f MiB", b / (1024.0 * 1024));
    }

    public ReplicaRegistry getReplicaRegistry() { return replicaRegistry; }
    public byte[] getMasterKey()                { return masterKey; }
    public RegistoLog getRegistoLog()           { return registoLog; }
    public PubSubHub getHub()                   { return hub; }
    public Catalog getCatalog()                 { return catalog; }
    public EscritaReplicada getEscrita()        { return escrita; }
    public Reconciler getReconciler()           { return reconciler; }
    public Recovery getRecovery()               { return recovery; }

    /**
     * Ponto único de entrada para registos (/registar, #arquivo e /rajada).
     */
    public synchronized Registo registar(String autor, String canal, String texto) throws IOException {
        Registo r = registoLog.registar(autor, canal, texto);     // LSN + registos.log + fsync + REGISTO

        boolean primeiro = chunkAberto.vazio();
        chunkAberto.adicionar(r);
        if (chunkAberto.tamanho() >= Wire.CHUNK_MAX_BYTES) {
            selar();                                               // por tamanho: sela de imediato
        } else if (primeiro) {
            Chunk este = chunkAberto;                              // por tempo: SELAGEM_MS após o 1.º registo
            selagemAgendada = selador.schedule(() -> selarPorTempo(este),
                    Wire.SELAGEM_MS, TimeUnit.MILLISECONDS);
        }
        return r;
    }

    // corre na thread do selador, SELAGEM_MS depois do 1.º registo do chunk 'alvo'
    private synchronized void selarPorTempo(Chunk alvo) {
        try {
            if (chunkAberto != alvo) return;                       // já foi selado por tamanho
            selar();
        } catch (RuntimeException e) {
            System.err.println("Erro na selagem por tempo: " + e.getMessage());
        }
    }

    // fecha o chunk aberto; o registo seguinte abre um chunk novo
    private synchronized void selar() {
        if (chunkAberto.vazio()) return;
        if (selagemAgendada != null) {
            selagemAgendada.cancel(false);
            selagemAgendada = null;
        }
        Chunk chunk = chunkAberto;
        chunkAberto = new Chunk();                                 // depois de selado, o chunk não muda

        byte[] dados = chunk.serializar(Wire.PAD_BYTES);

        // cifrar, gravar selados/<chunkId>.bin e .hdr, pré-calcular desafios e registar SELADO.
        try {
            Sealed s = ChunkCrypto.seal(masterKey, dados);
            s.gravar(PASTA_SELADOS);
            desafios.gerarEGuardar(s.chunkId(), s.ciphertext());
            registoLog.registarEvento(Instant.now().toString(), "SELADO",
                    "chunkId=" + s.chunkId() + " lsn=" + chunk.lsnDe() + "-" + chunk.lsnAte()
                            + " registos=" + chunk.getRegistos().size()
                            + " bytes=" + dados.length + " cifrado=" + s.ciphertext().length);
            System.out.println("Chunk selado: " + s.chunkId() + " LSN " + chunk.lsnDe() + "-" + chunk.lsnAte()
                    + ", " + chunk.getRegistos().size() + " registos, " + dados.length + " bytes");

            // catálogo (SELADO) + escolher e reservar R réplicas + publicar STORE
            escrita.enviar(s, chunk.lsnDe(), chunk.lsnAte());
        } catch (IOException | GeneralSecurityException e) {
            System.err.println("Erro ao selar o chunk LSN " + chunk.lsnDe() + "-" + chunk.lsnAte()
                    + ": " + e.getMessage());
        }
    }

    @Override
    public void onSlashCommandInteraction(SlashCommandInteractionEvent event) {

        if (!event.getChannel().getName().equals("arquivo")) {
            event.reply("Os comandos só funcionam no canal #arquivo!").setEphemeral(true).queue();
            return;
        }

        if (event.getName().equals("estado")) {
            event.reply(textoEstado()).queue();
        }

        else if (event.getName().equals("config")) {
            if (!temAdmin(event)) return;
            int n = event.getOption("n").getAsInt();
            int antigo = Wire.R;
            Wire.R = n;                                    // volatile: as outras threads veem logo o valor novo
            try {
                registoLog.registarEvento(Instant.now().toString(), "CONFIG", "r;" + antigo + ";" + n);
            } catch (IOException e) {
                System.err.println("Erro ao registar evento CONFIG: " + e.getMessage());
            }
            event.reply("Fator de replicação R alterado de " + antigo + " para " + n
                    + ". O reconciliador vai repor ou remover cópias até cada chunk ter " + n + ".").queue();
        }

        // /registar <texto> — grava com fsync ANTES de responder
        else if (event.getName().equals("registar")) {
            String texto = event.getOption("texto").getAsString();
            String autor = event.getUser().getName();
            String canal = event.getChannel().getName();

            try {
                Registo r = registar(autor, canal, texto);
                event.reply("Registado com LSN " + r.lsn()).queue();
            } catch (IOException e) {
                System.err.println("Erro ao gravar registo: " + e.getMessage());
                event.reply("Erro interno ao gravar o registo em disco.").setEphemeral(true).queue();
            }
        }

        else if (event.getName().equals("recuperar")) {
            long de = event.getOption("de").getAsLong();
            long ate = event.getOption("ate").getAsLong();
            if (de > ate) {
                event.reply("Erro: o LSN 'de' (" + de + ") é maior do que o LSN 'ate' (" + ate + ").")
                        .setEphemeral(true).queue();
                return;
            }

            // deferReply evita o timeout de 3s do Discord enquanto pede chunks às réplicas
            event.deferReply().queue(hook -> new Thread(() -> {
                Recovery.ResultadoRecuperacao res = recovery.recuperarDetalhado(de, ate);

                StringBuilder cab = new StringBuilder();
                cab.append("**Recuperação LSN ").append(de).append("–").append(ate).append("**\n");
                cab.append("• Registos devolvidos: ").append(res.registos().size()).append("\n");
                cab.append("• Réplicas usadas: ")
                        .append(res.replicasUsadas().isEmpty() ? "nenhuma" : String.join(", ", res.replicasUsadas()))
                        .append("\n");
                cab.append("• Falhas de integridade: ")
                        .append(res.falhasIntegridade().isEmpty() ? "0" : String.join(" | ", res.falhasIntegridade()))
                        .append("\n");
                if (!res.intervalosEmFalta().isEmpty()) {
                    cab.append("• **LSN em falta (sem cópia válida):** ")
                            .append(String.join(", ", res.intervalosEmFalta())).append("\n");
                }

                StringBuilder corpo = new StringBuilder();
                for (Registo r : res.registos()) {
                    corpo.append("[").append(r.lsn()).append("] ")
                            .append(r.instante()).append(" | ")
                            .append(r.autor()).append(": ")
                            .append(r.texto()).append("\n");
                }

                if (res.registos().isEmpty()) {
                    hook.sendMessage(cab.toString()).queue();
                    return;
                }

                String completa = cab + "\n```\n" + corpo + "```";
                if (completa.length() <= 1900) {
                    hook.sendMessage(completa).queue();
                } else {
                    byte[] bytes = corpo.toString().getBytes(StandardCharsets.UTF_8);
                    hook.sendMessage(cab.toString())
                            .addFiles(FileUpload.fromData(bytes, "recuperar-" + de + "-" + ate + ".txt"))
                            .queue();
                }
            }, "recuperar-" + de + "-" + ate).start());
        }

        else if (event.getName().equals("replica-token")) {
            if (!temAdmin(event)) return;
            String token = hub.gerarToken();
            long minutos = Wire.TOKEN_VALIDADE_MS / 60000L;
            event.reply("Token de registo (uso único, válido por " + minutos + " min):\n`" + token + "`")
                    .setEphemeral(true)
                    .queue();
        }

        else if (event.getName().equals("replica-remover")) {
            if (!temAdmin(event)) return;
            String id = event.getOption("id").getAsString().trim();
            try {
                boolean removida = hub.removerReplica(id);
                if (removida) {
                    replicaRegistry.remover(id);          // deixa de ser candidata no Placement
                    event.reply("Réplica `" + id + "` removida de replicas.txt e desligada.").queue();
                } else {
                    event.reply("Réplica `" + id + "` não encontrada em replicas.txt.")
                            .setEphemeral(true)
                            .queue();
                }
            } catch (IOException e) {
                System.err.println("Erro ao remover réplica " + id + ": " + e.getMessage());
                event.reply("Erro interno ao atualizar replicas.txt.").setEphemeral(true).queue();
            }
        }

        else if (event.getName().equals("rajada")) {
            if (!temAdmin(event)) return;
            int n = event.getOption("n").getAsInt();
            int intervalo = event.getOption("intervalo_ms").getAsInt();
            String autor = event.getUser().getName();
            MessageChannel canal = event.getChannel();

            // responder já: o Discord só espera 3 s pela resposta a um slash command
            event.reply("Rajada de " + n + " registos com intervalo de " + intervalo + " ms iniciada.").queue();

            // a rajada corre numa thread própria, para não bloquear a thread de eventos do JDA
            // (nem o 'selador', que tem de continuar livre para a selagem por tempo)
            new Thread(() -> executarRajada(autor, canal, n, intervalo), "rajada").start();
        }
    }

    // /rajada: injeta n registos sintéticos pelo MESMO método do /registar e do #arquivo
    private void executarRajada(String autor, MessageChannel canal, int n, int intervaloMs) {
        long primeiro = -1, ultimo = -1;
        try {
            for (int i = 1; i <= n; i++) {
                Registo r = registar(autor, canal.getName(), textoSintetico(i, n));
                if (primeiro < 0) primeiro = r.lsn();
                ultimo = r.lsn();
                if (intervaloMs > 0 && i < n) Thread.sleep(intervaloMs);
            }
            canal.sendMessage("Rajada concluída: " + n + " registos, LSN " + primeiro + "-" + ultimo + ".").queue();
        } catch (IOException e) {
            System.err.println("Erro na rajada: " + e.getMessage());
            canal.sendMessage("Rajada interrompida por erro de disco depois do LSN " + ultimo + ".").queue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // "rajada i/n " seguido de carateres até RAJADA_TEXTO_BYTES
    static String textoSintetico(int i, int n) {
        String prefixo = "rajada " + i + "/" + n + " ";
        StringBuilder sb = new StringBuilder(prefixo);
        while (sb.length() < Wire.RAJADA_TEXTO_BYTES) sb.append((char) ('a' + sb.length() % 26));
        return sb.toString();
    }

    @Override
    public void onMessageReceived(MessageReceivedEvent event) {
        if (event.getAuthor().isBot()) return;
        if (!event.isFromGuild()) return;
        if (!event.getChannel().getName().equals("arquivo")) return;

        String autor = event.getAuthor().getName();
        String canal = event.getChannel().getName();
        String texto = event.getMessage().getContentRaw();

        try {
            Registo r = registar(autor, canal, texto);
            event.getMessage().reply("Registado com LSN " + r.lsn()).queue();
        } catch (IOException e) {
            System.err.println("Erro ao gravar mensagem de #arquivo: " + e.getMessage());
        }
    }

    private boolean temAdmin(SlashCommandInteractionEvent event) {
        boolean isAdmin = event.getMember().getRoles().stream()
                .anyMatch(role -> role.getName().equals("admin-arquivo"));
        if (!isAdmin) {
            event.reply("Erro: Não tens permissão (admin-arquivo) para usar este comando.")
                    .setEphemeral(true).queue();
        }
        return isAdmin;
    }
}