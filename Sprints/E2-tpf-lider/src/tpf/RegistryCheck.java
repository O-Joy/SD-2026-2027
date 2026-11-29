package tpf;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Verificações rápidas da parte C, sem Discord nem réplicas:
 *   1. estados VIVA -> SUSPEITA -> MORTA -> VIVA (com "agora" simulado)
 *   2. reserveAndChoose atómica: muitas threads ao mesmo tempo não ultrapassam o livre
 *   3. confirmarReserva / libertar
 *   4. réplicas MORTA e excluídas não são escolhidas
 *
 *   java -cp Sprints/E2-tpf-lider/bin tpf.RegistryCheck
 */
public class RegistryCheck {

    static int falhas = 0;

    public static void main(String[] args) throws Exception {
        estados();
        atomicidade();
        reservas();
        mortasEExcluidas();
        System.out.println(falhas == 0 ? "\nTUDO OK" : "\nFALHAS: " + falhas);
        if (falhas > 0) System.exit(1);
    }

    static void estados() {
        System.out.println("--- 1. estados");
        ReplicaRegistry reg = new ReplicaRegistry(System.out::println);
        long t = 0;
        reg.onHeartbeat("A", 0, 10_000_000, t);
        reg.atualizarEstados(t + 5_999);  check("VIVA aos 5,999 s",     reg.estado("A") == HeartbeatMonitor.Estado.VIVA);
        reg.atualizarEstados(t + 6_000);  check("SUSPEITA aos 6 s",     reg.estado("A") == HeartbeatMonitor.Estado.SUSPEITA);
        reg.atualizarEstados(t + 10_000); check("MORTA aos 10 s",       reg.estado("A") == HeartbeatMonitor.Estado.MORTA);
        reg.onHeartbeat("A", 0, 10_000_000, t + 11_000);
        check("HB faz voltar a VIVA", reg.estado("A") == HeartbeatMonitor.Estado.VIVA);
    }

    static void atomicidade() throws Exception {
        System.out.println("--- 2. atomicidade do reserveAndChoose");
        long tamanho = 69_648;
        long margem = Wire.MARGEM_BYTES;
        // cada réplica só tem espaço para 3 chunks (com a margem a sobrar no fim)
        long quota = 3 * tamanho + margem;
        ReplicaRegistry reg = new ReplicaRegistry(s -> {});
        for (String id : List.of("A", "B", "C")) reg.onHeartbeat(id, 0, quota, 0);

        int threads = 50;
        CountDownLatch partida = new CountDownLatch(1);
        AtomicInteger copias = new AtomicInteger();
        List<Thread> ts = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
            final String chunkId = "c" + i;
            Thread th = new Thread(() -> {
                try { partida.await(); } catch (InterruptedException ignored) {}
                copias.addAndGet(reg.reserveAndChoose(chunkId, tamanho, 3, Set.of()).size());
            });
            th.start();
            ts.add(th);
        }
        partida.countDown();                 // todas arrancam ao mesmo tempo
        for (Thread th : ts) th.join();

        // a margem só é exigida no momento da escolha: cabem 3 chunks por réplica, 9 cópias no total
        System.out.println("cópias reservadas = " + copias.get());
        check("no máximo 9 cópias reservadas", copias.get() <= 9);
        for (ReplicaRegistry.Vista v : reg.snapshot()) {
            System.out.println("  " + v);
            check(v.id() + " não ultrapassa a quota", v.usados() + v.reservados() <= v.quota());
        }
    }

    static void reservas() {
        System.out.println("--- 3. confirmar / libertar");
        ReplicaRegistry reg = new ReplicaRegistry(s -> {});
        reg.onHeartbeat("A", 0, 1_000_000, 0);
        reg.reserveAndChoose("x", 1000, 1, Set.of());
        ReplicaRegistry.Vista v = reg.snapshot().get(0);
        check("reservados = 1000", v.reservados() == 1000 && v.livre() == 999_000);
        reg.confirmarReserva("A", 1000);
        v = reg.snapshot().get(0);
        check("ACK: reservados 0, usados 1000", v.reservados() == 0 && v.usados() == 1000);
        reg.reserveAndChoose("y", 500, 1, Set.of());
        reg.libertar("A", 500);
        v = reg.snapshot().get(0);
        check("timeout: reservados volta a 0", v.reservados() == 0 && v.usados() == 1000);
    }

    static void mortasEExcluidas() {
        System.out.println("--- 4. MORTA e exclude");
        ReplicaRegistry reg = new ReplicaRegistry(s -> {});
        reg.onHeartbeat("A", 0, 10_000_000, 0);
        reg.onHeartbeat("B", 0, 10_000_000, 9_000);
        reg.onHeartbeat("C", 0, 10_000_000, 9_000);
        reg.atualizarEstados(10_000);        // A fica MORTA; B e C VIVA
        List<String> e = reg.reserveAndChoose("z", 1000, 3, Set.of("B"));
        System.out.println("escolhidas = " + e);
        check("só C (A morta, B excluída)", e.equals(List.of("C")));
    }

    static void check(String nome, boolean ok) {
        System.out.println((ok ? "  OK   " : "  FALHA ") + nome);
        if (!ok) falhas++;
    }
}
