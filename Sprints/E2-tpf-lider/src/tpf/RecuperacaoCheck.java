package tpf;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * Teste da recuperação total sem Discord (Pessoa D). Usa o LeaderBot a sério (hub, catálogo,
 * escrita replicada, reconciliador), só não liga ao JDA. Corre a partir da pasta onde está
 * Sprints/E2-tpf-lider/ (normalmente a raiz do repositório).
 *
 *   fase1 <nReplicas> <nRegistos>
 *       arranca o líder, escreve nReplicas tokens em Sprints/E2-tpf-lider/tokens.txt, espera pelos
 *       HB das réplicas (lançadas por fora com esses tokens), regista nRegistos registos pelo mesmo
 *       caminho do /registar e espera que fiquem duráveis e que o manifesto seja publicado.
 *
 *   fase2
 *       arranque com master.key e sem catalogo.txt: corre recuperarTudo e termina.
 *
 * O script de teste compara depois o registos.log recuperado com uma cópia do original.
 */
public final class RecuperacaoCheck {

    private static final Path PASTA = Path.of("Sprints/E2-tpf-lider");

    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            System.err.println("Uso: RecuperacaoCheck fase1 <nReplicas> <nRegistos> | fase2");
            System.exit(2);
        }
        byte[] mk;
        boolean recuperacao = Files.exists(PASTA.resolve("master.key")) && !Files.exists(PASTA.resolve("catalogo.txt"));
        mk = MasterKey.carregarOuGerar(PASTA.resolve("master.key"));
        RegistoLog log = new RegistoLog(PASTA.resolve("registos.log"), PASTA.resolve("eventos-lider.txt"));

        if (args[0].equals("fase1")) {
            int nRep = Integer.parseInt(args[1]);
            int nReg = Integer.parseInt(args[2]);
            LeaderBot bot = new LeaderBot(mk, log, false);
            List<String> tokens = new ArrayList<>();
            for (int i = 0; i < nRep; i++) tokens.add(bot.getHub().gerarToken());
            Files.write(PASTA.resolve("tokens.txt"), tokens);
            System.out.println("[fase1] tokens escritos; à espera de " + nRep + " réplicas");
            long limite = System.currentTimeMillis() + 60000;
            while (bot.getReplicaRegistry().contarVivas() < nRep && System.currentTimeMillis() < limite) {
                Thread.sleep(200);
            }
            System.out.println("[fase1] réplicas vivas: " + bot.getReplicaRegistry().contarVivas());
            // 1.ª metade, espera pelo manifesto e escreve meio.txt (o script pode guardar um manifesto
            // antigo das réplicas nesse momento); depois a 2.ª metade
            int metade = nReg / 2;
            for (int i = 1; i <= nReg; i++) {
                bot.registar("teste", "arquivo", LeaderBot.textoSintetico(i, nReg));
                if (i == metade) {
                    Thread.sleep(Wire.SELAGEM_MS + Wire.ACK_TIMEOUT_MS + 2 * Wire.RECONCILIACAO_MS);
                    Files.writeString(PASTA.resolve("meio.txt"), "v" + bot.getReconciler().versaoManifesto());
                    System.out.println("[fase1] meio: manifesto v" + bot.getReconciler().versaoManifesto());
                    Thread.sleep(Long.getLong("teste.pausaMeio", 1000L));   // p. ex. para matar uma réplica
                }
            }
            // selagem por tempo + ACK + ronda do reconciliador (manifesto)
            Thread.sleep(Wire.SELAGEM_MS + Wire.ACK_TIMEOUT_MS + 2 * Wire.RECONCILIACAO_MS);
            System.out.println("[fase1] DURAVEL=" + bot.getCatalog().contarEstado(Catalog.Estado.DURAVEL)
                    + " SELADO=" + bot.getCatalog().contarEstado(Catalog.Estado.SELADO)
                    + " manifesto v" + bot.getReconciler().versaoManifesto());
            System.exit(0);
        } else if (args[0].equals("fase2")) {
            if (!recuperacao) {
                System.err.println("[fase2] não é um arranque de recuperação (falta master.key ou existe catalogo.txt)");
                System.exit(1);
            }
            LeaderBot bot = new LeaderBot(mk, log, true);
            Recovery.ResultadoTotal r = bot.recuperarTudo();
            // deixa correr umas rondas (excesso, reparação, novo manifesto) antes de terminar
            Thread.sleep(2 * Wire.RECONCILIACAO_MS + 1000);
            System.out.println("[fase2] recuperou=" + r.recuperou() + " versao=" + r.versao()
                    + " LSN " + r.lsnDe() + "-" + r.lsnAte() + " n=" + r.registos()
                    + " proximoLsn=" + (log.getUltimoLsn() + 1)
                    + " manifestoAgora=v" + bot.getReconciler().versaoManifesto());
            System.exit(r.recuperou() ? 0 : 1);
        }
    }
}