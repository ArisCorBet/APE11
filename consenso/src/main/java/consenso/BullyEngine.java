package consenso;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Instant;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Motor del algoritmo Bully para la elección de coordinador.
 *
 * <p>Todo el estado compartido (coordinador, elección en curso, rol, contador
 * e historial) está protegido por un único {@link ReentrantLock}, porque es
 * accedido desde hilos del servidor HTTP, hilos temporales (elección inicial,
 * heartbeat, reintentos) y hilos del pool de peticiones paralelas.</p>
 */
public class BullyEngine {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    public static final String SERVICE = "consenso";

    private final int nodeId;
    private final Map<Integer, String> peers;          // id -> url base del nodo (p. ej. http://nodo2:8090)
    private final HttpClient http;                     // timeout 1 s por petición
    private final ScheduledExecutorService sched = Executors.newScheduledThreadPool(2);
    private final ExecutorService parallel = Executors.newFixedThreadPool(8);

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition coordinatorSignal = lock.newCondition();

    private volatile Integer coordinatorId = null;     // id del coordinador actual (null = desconocido)
    private volatile boolean electing = false;         // true mientras esta elección está en curso
    private int electionsCount = 0;                    // número de elecciones iniciadas por este nodo
    private String role = "SEGUIDOR";                  // "COORDINADOR" o "SEGUIDOR"

    private final List<Map<String, Object>> history = new ArrayList<>(); // últimos 20 eventos de elección

    public BullyEngine(int nodeId, Map<Integer, String> peers) {
        this.nodeId = nodeId;
        this.peers = Collections.unmodifiableMap(new TreeMap<>(peers));
        this.http = HttpClient.newBuilder()
                .connectTimeout(java.time.Duration.ofSeconds(1))
                .build();
    }

    /** Arranque del nodo: elección inicial tras 3 s + hasta 1 s aleatorio, y heartbeat cada 2 s. */
    public void start() {
        long delayMs = 3000 + ThreadLocalRandom.current().nextInt(0, 1001);
        sched.schedule(this::startElection, delayMs, TimeUnit.MILLISECONDS);
        sched.scheduleAtFixedRate(this::heartbeat, 2000, 2000, TimeUnit.MILLISECONDS);
        log("app.started", "peers", peers.keySet());
    }

    /* ------------------------------------------------------------------ */
    /* Endpoints HTTP                                                     */
    /* ------------------------------------------------------------------ */

    /** POST /bully/election  body {"from": id} -> 200 {"ok": true} */
    public void onElection(int from) {
        boolean isCoordinator;
        lock.lock();
        try {
            isCoordinator = "COORDINADOR".equals(role);
        } finally {
            lock.unlock();
        }
        if (isCoordinator) {
            // Ya soy el coordinador: no inicie una elección nueva. Avisa al nodo que preguntó.
            log("bully.election_received", "from", from);
            history("COORDINATOR_REMINDED", "ya soy coordinador; aviso al nodo " + from);
            parallel.execute(() -> sendCoordinator(from));
            return;
        }
        log("bully.election_received", "from", from);
        history("ELECTION_RECEIVED", "recibí ELECTION del nodo " + from + "; respondo OK");
        lock.lock();
        try {
            // Si no estoy eligiendo, el nodo que me consulta es mayor y debo decidir si soy
            // yo el coordinador: inicio mi propia elección (sin bloquear el hilo HTTP).
            if (!electing) {
                sched.execute(this::startElection);
            }
        } finally {
            lock.unlock();
        }
    }

    /** POST /bully/coordinator body {"coordinator": id} -> 200 */
    public void onCoordinator(int coordinator) {
        // Un coordinador con id menor que este nodo no es aceptado: este nodo debe
        // intentar recuperar el puesto (comportamiento "bully").
        if (coordinator < nodeId) {
            log("bully.lower_coordinator_rejected", "coordinator", coordinator);
            sched.execute(this::startElection);
            return;
        }
        lock.lock();
        try {
            coordinatorId = coordinator;
            electing = false;
            role = "SEGUIDOR";
            coordinatorSignal.signalAll(); // despierta a quien espera el mensaje COORDINATOR
        } finally {
            lock.unlock();
        }
        log("bully.coordinator_received", "coordinator", coordinator);
        history("COORDINATOR_RECEIVED", "el coordinador es el nodo " + coordinator);
    }

    /** Devuelve el id del coordinador actual (null si no se conoce). No modifica lógica de Bully. */
    public Integer getCoordinatorId() {
        lock.lock();
        try {
            return coordinatorId;
        } finally {
            lock.unlock();
        }
    }

    /** Indica si este nodo es el coordinador actual. No modifica lógica de Bully. */
    public boolean isCoordinator() {
        lock.lock();
        try {
            return "COORDINADOR".equals(role);
        } finally {
            lock.unlock();
        }
    }

    /** GET /estado */
    public Map<String, Object> status() {
        lock.lock();
        try {
            Map<String, Object> st = new LinkedHashMap<>();
            st.put("node_id", nodeId);
            st.put("coordinator_id", coordinatorId);
            st.put("role", role);
            st.put("electing", electing);
            st.put("elections_count", electionsCount);
            st.put("historial", new ArrayList<>(history)); // copia
            return st;
        } finally {
            lock.unlock();
        }
    }

    /* ------------------------------------------------------------------ */
    /* Algoritmo Bully                                                    */
    /* ------------------------------------------------------------------ */

    /** Inicia una elección. Si ya hay una en curso, no hace nada. */
    public void startElection() {
        lock.lock();
        try {
            if (electing) {
                return; // ya hay una elección en curso
            }
            electing = true;
            electionsCount++;
            List<Integer> higher = higherIds();
            log("bully.election_started", "higher_ids", higher, "election", electionsCount);
            history("ELECTION_STARTED",
                    "elección #" + electionsCount + " enviando ELECTION a nodos superiores " + higher);
        } finally {
            lock.unlock();
        }

        // ELECTION en paralelo a todos los nodos de id MAYOR
        List<Integer> targets = higherIds();
        List<CompletableFuture<Map.Entry<Integer, Boolean>>> futures = new ArrayList<>();
        for (Integer target : targets) {
            int t = target;
            futures.add(CompletableFuture.supplyAsync(() -> {
                boolean ok = sendElection(t);
                return new AbstractMap.SimpleEntry<>(t, ok);
            }, parallel));
        }
        log("bully.election_sent", "targets", targets);

        // Esperar OKs hasta 1,5 s en total
        boolean anyOk = false;
        List<Integer> okFrom = new ArrayList<>();
        long deadlineNs = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(1500);
        for (CompletableFuture<Map.Entry<Integer, Boolean>> f : futures) {
            try {
                long remaining = deadlineNs - System.nanoTime();
                if (remaining <= 0) {
                    break;
                }
                Map.Entry<Integer, Boolean> r = f.get(remaining, TimeUnit.NANOSECONDS);
                if (Boolean.TRUE.equals(r.getValue())) {
                    anyOk = true;
                    okFrom.add(r.getKey());
                }
            } catch (Exception e) {
                // timeout o error de red: ese nodo no respondió OK
            }
        }

        lock.lock();
        try {
            if (!electing) {
                return; // llegó un COORDINATOR mientras esperábamos OKs
            }
            if (!anyOk) {
                // Ningún nodo de mayor id respondió OK -> este nodo es el coordinador
                assumeCoordinatorLocked();
            } else {
                // Alguien respondió OK: registrar OKs recibidos
                log("bully.ok_received", "from", okFrom);
                history("OK_RECEIVED", "OK recibido de los nodos " + okFrom);
                // Esperar hasta 3 s el mensaje COORDINATOR
                try {
                    coordinatorSignal.await(3, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                if (electing) {
                    // No llegó COORDINATOR: repetir la elección tras pequeña pausa aleatoria
                    electing = false;
                    history("ELECTION_RETRY",
                            "no llegó COORDINATOR (OK de " + okFrom + "); repitiendo elección");
                    log("bully.election_retry", "ok_from", okFrom);
                    long retryMs = 500 + ThreadLocalRandom.current().nextInt(0, 1001);
                    sched.schedule(this::startElection, retryMs, TimeUnit.MILLISECONDS);
                }
                // si !electing, llegó el COORDINATOR y todo ya quedó definido
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Este nodo se declara coordinador. Debe invocarse con el {@link #lock} retenido.
     * El anuncio COORDINATOR se envía a todos los demás nodos.
     */
    private void assumeCoordinatorLocked() {
        coordinatorId = nodeId;
        electing = false;
        role = "COORDINADOR";
        log("bully.coordinator_elected", "coordinator", nodeId);
        history("COORDINATOR_ELECTED", "nodo " + nodeId + " se declara coordinador (sin OK de superiores)");

        List<Integer> others = new ArrayList<>(peers.keySet());
        others.remove(Integer.valueOf(nodeId));
        for (Integer target : others) {
            int t = target;
            parallel.execute(() -> sendCoordinator(t));
        }
        log("bully.coordinator_announced", "targets", others, "coordinator", nodeId);
        history("COORDINATOR_ANNOUNCED", "COORDINATOR enviado a los demás nodos " + others);
    }

    /** Heartbeat cada 2 s: si no soy coordinador, hago ping al coordinador. Si falla, elijo. */
    public void heartbeat() {
        Integer coord;
        boolean isElecting;
        lock.lock();
        try {
            if ("COORDINADOR".equals(role)) {
                return;
            }
            coord = coordinatorId;
            isElecting = electing;
        } finally {
            lock.unlock();
        }
        if (coord == null) {
            // No hay coordinador conocido. Si no hay elección en curso, iniciar una.
            if (!isElecting) {
                startElection();
            }
            return;
        }
        if (coord == nodeId || !peers.containsKey(coord)) {
            return;
        }
        try {
            HttpRequest req = HttpRequest.newBuilder()
                    .uri(URI.create(peers.get(coord) + "/bully/ping"))
                    .GET()
                    .timeout(java.time.Duration.ofSeconds(1))
                    .build();
            http.send(req, HttpResponse.BodyHandlers.ofString());
        } catch (Exception e) {
            log("bully.coordinator_lost", "coordinator", coord, "error", e.getMessage());
            history("COORDINATOR_LOST", "coordinador " + coord + " no responde al ping");
            lock.lock();
            try {
                coordinatorId = null;
                role = "SEGUIDOR";
            } finally {
                lock.unlock();
            }
            startElection();
        }
    }

    /* ------------------------------------------------------------------ */
    /* Comunicación HTTP entre nodos                                      */
    /* ------------------------------------------------------------------ */

    private boolean sendElection(int target) {
        String url = peers.get(target);
        if (url == null) {
            return false;
        }
        try {
            String body = MAPPER.writeValueAsString(Map.of("from", nodeId));
            HttpRequest req = HttpRequest.newBuilder()
                    .uri(URI.create(url + "/bully/election"))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(body))
                    .timeout(java.time.Duration.ofSeconds(1))
                    .build();
            HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
            return resp.statusCode() == 200;
        } catch (Exception e) {
            return false;
        }
    }

    private void sendCoordinator(int target) {
        String url = peers.get(target);
        if (url == null) {
            return;
        }
        try {
            String body = MAPPER.writeValueAsString(Map.of("coordinator", nodeId));
            HttpRequest req = HttpRequest.newBuilder()
                    .uri(URI.create(url + "/bully/coordinator"))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(body))
                    .timeout(java.time.Duration.ofSeconds(1))
                    .build();
            http.send(req, HttpResponse.BodyHandlers.ofString());
        } catch (Exception e) {
            // aviso de mejor esfuerzo: si el nodo está caído, se enterará por su propio heartbeat/elección
        }
    }

    /* ------------------------------------------------------------------ */
    /* Utilidades                                                         */
    /* ------------------------------------------------------------------ */

    private List<Integer> higherIds() {
        List<Integer> out = new ArrayList<>();
        for (Integer id : peers.keySet()) {
            if (id > nodeId) {
                out.add(id);
            }
        }
        Collections.sort(out);
        return out;
    }

    private void history(String tipo, String detalle) {
        Map<String, Object> ev = new LinkedHashMap<>();
        ev.put("hora", Instant.now().toString());
        ev.put("tipo", tipo);
        ev.put("detalle", detalle);
        lock.lock();
        try {
            history.add(0, ev); // más reciente primero
            if (history.size() > 20) {
                history.remove(history.size() - 1);
            }
        } finally {
            lock.unlock();
        }
    }

    private void log(String stage, Object... kv) {
        try {
            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("ts", Instant.now().toString()); // ISO UTC con Z
            entry.put("service", SERVICE);
            entry.put("node_id", nodeId);
            entry.put("stage", stage);
            for (int i = 0; i + 1 < kv.length; i += 2) {
                entry.put(String.valueOf(kv[i]), kv[i + 1]);
            }
            System.out.println(MAPPER.writeValueAsString(entry));
        } catch (Exception ignored) {
        }
    }
}
