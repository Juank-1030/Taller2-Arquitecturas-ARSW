# Repaso T1 — Arquitecturas de Software (ARSW 2026-I)

## Arquitecturas Distribuidas, Concurrencia y Comunicación en Red

**Escuela Colombiana de Ingeniería Julio Garavito**  
**Autor:** Estudiante ARSW  
**Propósito:** Documento de práctica integradora que cubre concurrencia, paralelismo, redes, protocolos y patrones concurrentes mediante casos aplicados.

---

## Índice

1. [Diagrama de Scaffolding](#1-diagrama-de-scaffolding)
2. [Mapa Conceptual de Arquitecturas](#2-mapa-conceptual-de-arquitecturas)
3. [Mapa de Concurrencia y Sincronizacion](#3-mapa-de-concurrencia-y-sincronizacion)
4. [Caso 1 - Sistema de Turnos en Tiempo Real](#4-caso-1-sistema-de-turnos-en-tiempo-real)
5. [Caso 2 - Alpha Vantage API con Clientes Concurrentes](#5-caso-2-alpha-vantage-api-con-clientes-concurrentes)
6. [Caso 3 - Sistema de Restaurante Concurrente](#6-caso-3-sistema-de-restaurante-concurrente)
7. [Caso 4 - Chat Distribuido UDP Peer-to-Peer](#7-caso-4-chat-distribuido-udp-peertopeer)
8. [Caso 5 - Calculadora de Primos CAS vs Lock Java + Go](#8-caso-5-calculadora-de-primos-cas-vs-lock-java-go)
9. [Caso 6 - Servidor HTTP con Pool de Hilos y Future](#9-caso-6-servidor-http-con-pool-de-hilos-y-future)
10. [Caso 7 - Microservicio Financiero con API Gateway](#10-caso-7-microservicio-financiero-con-api-gateway)
11. [Caso 8 - Chat RMI con Callbacks Remotos](#11-caso-8-chat-rmi-con-callbacks-remotos)
12. [Caso 9 - Spring Boot REST API con Procesamiento Asincrono](#12-caso-9-spring-boot-rest-api-con-procesamiento-asincrono)
13. [Caso 10 - Analizador de Archivos Concurrente con Reflexion](#13-caso-10-analizador-de-archivos-concurrente-con-reflexion)

---

## 1. Diagrama de Scaffolding

Estructura del proyecto Maven con todos los casos organizados por paquete:

```
Repaso_T1_ARSW/
│
├── pom.xml                          # Padre multi-módulo
├── contexto.md                      # Enunciado original del taller
├── repasoT1.md                      # ← Este documento
├── README.md
│
├── src/
│   └── edu/eci/arsw/
│       │
│       ├── guide2_2/                # Guía TCP Sockets (Movie)
│       ├── guide3_2/                # Guía HTTP (Movie)
│       ├── guide4_2/                # Guía RMI (Movie)
│       ├── guide5_2/                # Guía gRPC (Movie)
│       ├── guide6_2/                # Guía Microservicios
│       ├── guide7_2/                # Guía API Gateway
│       │
│       ├── excercise2_3/            # Ejercicio TCP Salones
│       ├── excercise3_3/            # Ejercicio HTTP Salones
│       ├── excercise4_3/            # Ejercicio RMI Equipos
│       ├── excercise5_3/            # Ejercicio gRPC Bienestar
│       ├── excercise6_3/            # Ejercicio Microservicios Bienestar
│       ├── excercise7_3/            # Ejercicio Gateway Bienestar
│       └── excercise8/              # Ejercicio Integrador ECICIENCIA
│
├── docs/diagrams/                   # Diagramas PlantUML existentes
│
├── bin/                             # Archivos .class compilados
│
└── repaso/                          # ← NUEVOS CASOS (propuestos en este documento)
    │
    ├── caso1_turnos/                   # Sistema de Turnos en Tiempo Real
    │   ├── model/
    │   │   └── Turno.java
    │   ├── monitor/
    │   │   └── TurnManager.java
    │   ├── server/
    │   │   ├── TurnServer.java
    │   │   └── TurnDisplayHandler.java
    │   └── client/
    │       └── TurnAdminClient.java
    │
    ├── caso2_alphavantage/             # Alpha Vantage API Concurrente
    │   ├── model/
    │   │   └── StockData.java
    │   ├── client/
    │   │   └── AlphaVantageClient.java
    │   ├── service/
    │   │   └── StockProcessor.java
    │   └── app/
    │       └── StockConcurrentClient.java
    │
    ├── caso3_restaurante/              # Restaurante Concurrente
    │   ├── model/
    │   │   └── Pedido.java
    │   ├── monitor/
    │   │   └── RestauranteMonitor.java
    │   ├── thread/
    │   │   ├── Mesero.java
    │   │   └── Chef.java
    │   └── app/
    │       └── SimulacionRestaurante.java
    │
    ├── caso4_chat_udp/                 # Chat UDP Peer-to-Peer
    │   ├── model/
    │   │   └── MensajeChat.java
    │   └── peer/
    │       ├── PeerReceptor.java
    │       ├── PeerEmisor.java
    │       └── PeerChat.java
    │
    ├── caso5_primos/                   # Benchmark CAS vs Lock
    │   ├── java/
    │   │   ├── algorithm/
    │   │   │   └── PrimeCalculator.java
    │   │   ├── worker/
    │   │   │   ├── PrimeWorkerCAS.java
    │   │   │   └── PrimeWorkerLock.java
    │   │   └── benchmark/
    │   │       └── PrimeBenchmark.java
    │   └── go/
    │       ├── algorithm/
    │       │   └── prime.go
    │       ├── worker/
    │       │   ├── worker_cas.go
    │       │   └── worker_mutex.go
    │       └── main/
    │           ├── benchmark_cas.go
    │           └── benchmark_mutex.go
    │
    ├── caso6_http_pool/                # Servidor HTTP con ThreadPool
    │   ├── server/
    │   │   ├── HttpPoolServer.java
    │   │   └── RequestHandler.java
    │   ├── task/
    │   │   └── ImageProcessorTask.java
    │   └── client/
    │       └── ConcurrentClient.java
    │
    ├── caso7_gateway_financiero/       # Microservicios + API Gateway
    │   ├── proto/
    │   │   ├── stock.proto
    │   │   └── news.proto
    │   ├── microservice/
    │   │   ├── stock/
    │   │   │   └── StockServiceServer.java
    │   │   └── news/
    │   │       └── NewsServiceServer.java
    │   ├── gateway/
    │   │   └── FinancialGateway.java
    │   └── client/
    │       └── FinancialClient.java
    │
    ├── caso8_rmi_chat/                 # Chat RMI con Callbacks
    │   ├── model/
    │   │   └── ChatMessage.java
    │   ├── remote/
    │   │   ├── ChatUser.java
    │   │   └── ChatRoom.java
    │   ├── server/
    │   │   ├── ChatRoomImpl.java
    │   │   └── ChatServer.java
    │   └── client/
    │       └── ChatClient.java
    │
    ├── caso9_spring_async/             # Spring Boot REST Async
    │   ├── pom.xml
    │   ├── app/
    │   │   └── AsyncApplication.java
    │   ├── config/
    │   │   └── AsyncConfig.java
    │   ├── controller/
    │   │   └── TaskController.java
    │   ├── service/
    │   │   ├── TaskService.java
    │   │   └── model/
    │   │       └── TaskResult.java
    │   └── client/
    │       └── AsyncRestClient.java
    │
    └── caso10_file_analyzer/           # Analizador de Archivos con Reflexión
        ├── scanner/
        │   └── FileScanner.java
        ├── task/
        │   └── FileAnalysisTask.java
        ├── processor/
        │   └── AnalyzerProcessor.java
        └── app/
            └── FileAnalyzerMain.java
```

---

## 2. Mapa Conceptual de Arquitecturas

```mermaid
graph TD
    subgraph "Evolución Arquitectónica"
        A[Sockets TCP] --> B[HTTP básico]
        B --> C[RMI]
        C --> D[gRPC]
        D --> E[Microservicios]
        E --> F[API Gateway]
    end

    subgraph "Comunicación"
        A -->|"Formato manual<br/>MOVIE:1"| TCP[TCP Stream]
        B -->|"GET /movie?id=1<br/>HTTP/1.1"| HTTP[HTTP]
        C -->|"Stub → Skeleton<br/>Serialización Java"| RMI[Java RMI]
        D -->|"Protobuf binario<br/>HTTP/2"| GRPC[gRPC]
    end

    subgraph "Contrato"
        TCP -->|"Implícito<br/>(código)"| C1["Acoplado"]
        HTTP -->|"Explícito<br/>(rutas)"| C2["Estándar"]
        RMI -->|"Interfaz Java<br/>Remote"| C3["Lenguaje-específico"]
        GRPC -->|"Archivo .proto<br/>IDL formal"| C4["Lenguaje-neutral"]
    end

    style A fill:#f9f,stroke:#333
    style B fill:#bbf,stroke:#333
    style C fill:#bfb,stroke:#333
    style D fill:#fbb,stroke:#333
    style E fill:#ffb,stroke:#333
    style F fill:#bff,stroke:#333
```

---

## 3. Mapa de Concurrencia y Sincronizacion

```mermaid
graph LR
    subgraph "Modelos de Concurrencia"
        TH[Multihilo Java] -->|"Thread, Runnable<br/>ExecutorService"| J[Java]
        TH2[Goroutines] -->|"go func()<br/>sync.WaitGroup"| GO[Go]
    end

    subgraph "Sincronización"
        SYNCH["synchronized"] --> MON["Monitor<br/>Intrínseco"]
        LOCK["Lock / ReentrantLock"] -->|"tryLock()<br/>lockInterruptibly()"| FAI["Fairness"]
        CAS["AtomicLong<br/>CAS"] -->|"compareAndSet<br/>Lock-free"| NBL["Non-blocking"]
        SEM["Semaphore"] --> PER["Permisos"]
        BAR["CyclicBarrier"] -->|"await()<br/>Barrera reutilizable"| BAR2["Punto de encuentro"]
    end

    subgraph "Patrones Concurrentes"
        PC["Productor-Consumidor"] -->|"Buffer compartido<br/>wait/notify"| PC2
        THP["Pool de Hilos"] -->|"FixedThreadPool<br/>CachedThreadPool"| EXEC["ExecutorService"]
        CF["Callable/Future"] -->|"submit() → Future<T><br/>get() bloqueante"| FUT
        IMM["Inmutabilidad"] -->|"final fields<br/>Objetos thread-safe"| NO_LOCK["Sin locks"]
    end

    subgraph "Problemas"
        DEAD["Deadlock"] -->|"Ciclo de espera<br/>ABBA/BAAB"| PREV1["Prevención:<br/>orden fijo de locks"]
        RACE["Race Condition"] -->|"check-then-act<br/>read-modify-write"| PREV2["Solución:<br/>sincronización"]
    end

    J --> SYNCH
    J --> LOCK
    J --> CAS
    J --> SEM
    J --> BAR
    GO --> CH["sync/atomic"]
    GO --> MU["sync.Mutex"]
    GO --> WG["sync.WaitGroup"]

    style CAS fill:#f96,stroke:#333
    style DEAD fill:#f44,stroke:#333
    style RACE fill:#f44,stroke:#333
```

---

## 4. Caso 1 - Sistema de Turnos en Tiempo Real

### 4.1 Descripción

Aplicación donde un administrador (ej. recepcionista) llama turnos desde un cliente y múltiples usuarios ven en pantalla (display) qué turno fue llamado en tiempo real. Implementa:

- **Concurrencia:** El servidor atiende simultáneamente al administrador y a los displays.
- **Sincronización:** Uso de `synchronized`, `wait()` y `notifyAll()` para la cola de turnos.
- **Patrón Productor-Consumidor:** El administrador produce turnos llamados y los displays los consumen.
- **TCP:** Comunicación mediante sockets.

### 4.1.1 Scaffolding del Caso

```
edu/eci/arsw/repaso/caso1_turnos/
│
├── model/                          # Capa de datos
│   └── Turno.java                  #   Entidad Turno (Serializable)
│
├── monitor/                        # Capa de sincronización
│   └── TurnManager.java            #   Monitor compartido (synchronized, wait/notifyAll)
│
├── server/                         # Capa de servidor TCP
│   ├── TurnServer.java             #   ServerSocket :36000 (acepta conexiones)
│   └── TurnDisplayHandler.java     #   Runnable: atiende un cliente por hilo
│
└── client/                         # Capa de cliente
    └── TurnAdminClient.java        #   Cliente administrador (envía LLAMAR:N)
```

**Arquitectura por capas:**
| Capa | Responsabilidad | Tecnología |
|------|----------------|------------|
| `model` | Representación del turno | POJO + Serializable |
| `monitor` | Sincronización y señalización entre hilos | `synchronized`, `wait()`, `notifyAll()` |
| `server` | Aceptar conexiones TCP y delegar a handlers | `ServerSocket`, `Thread` |
| `client` | Interfaz de usuario para llamar turnos | `Socket`, `Scanner` |

**Patrón:** Servidor TCP con un hilo por cliente + Monitor compartido.

### 4.2 Arquitectura

```mermaid
sequenceDiagram
    participant Admin as AdminClient
    participant Server as TurnServer
    participant Disp1 as Display 1
    participant Disp2 as Display N

    Admin->>Server: LLAMAR:5
    Server->>Server: Actualiza turnoActual<br/>notifyAll()
    Server-->>Admin: OK: Turno 5 llamado

    Disp1->>Server: ESPERAR_TURNO
    Server->>Server: wait() (bloqueado)
    Note over Server: notifyAll() despierta<br/>a todos los displays
    Server-->>Disp1: TURNO:5
    Disp1->>Server: ESPERAR_TURNO
    Server->>Server: wait() (bloqueado)

    Admin->>Server: LLAMAR:6
    Server-->>Admin: OK
    Server-->>Disp2: TURNO:6
```

```mermaid
classDiagram
    class Turno {
        -int numero
        -String estado
        +Turno(numero)
        +getNumero()
        +getEstado()
        +setEstado(estado)
        +toString()
    }

    class TurnManager {
        -int turnoActual
        -boolean turnoLlamado
        +llamarTurno(numero)
        +esperarTurno(): int
        +getTurnoActual(): int
    }

    class TurnServer {
        -TurnManager manager
        +main(args)
    }

    class TurnAdminClient {
        -Socket socket
        +main(args)
    }

    class TurnDisplayHandler {
        -Socket socket
        -TurnManager manager
        +run()
    }

    TurnServer --> TurnManager
    TurnServer --> TurnDisplayHandler
    TurnDisplayHandler --> TurnManager
    TurnAdminClient ..> TurnServer : connect TCP
```

### 4.2.2 Diagrama de Componentes

```mermaid
flowchart TB
    subgraph CLIENTES["Capa Cliente"]
        AC["«component»<br/>TurnAdminClient<br/>Puerto efímero<br/>TCP Socket"]
        DC["«component»<br/>TurnDisplayClient xN<br/>Puerto efímero<br/>TCP Socket"]
    end

    subgraph SERVER["Capa Servidor"]
        TS["«component»<br/>TurnServer<br/>TCP:36000"]
        TM["«component»<br/>TurnManager<br/>«monitor sincronizado»"]
        DH["«component»<br/>DisplayHandler xN<br/>(hilo por cliente)"]
    end

    subgraph PROTOCOLO["Protocolo de Aplicación"]
        P1["LLAMAR:&lt;n&gt; → OK/ERROR"]
        P2["ESPERAR_TURNO → TURNO:&lt;n&gt;"]
    end

    AC -->|"LLAMAR:N"| TS
    DC -->|"ESPERAR_TURNO"| TS
    TS -->|"delega"| DH
    DH -->|"synchronized<br/>wait/notifyAll"| TM
    DH -.->|"implementa"| P1
    DH -.->|"implementa"| P2

    style AC fill:#aaf,stroke:#333,stroke-width:2px
    style DC fill:#aaf,stroke:#333,stroke-width:2px
    style TS fill:#dfd,stroke:#333,stroke-width:2px
    style TM fill:#fda,stroke:#333,stroke-width:2px,stroke-dasharray: 5 5
    style DH fill:#dfd,stroke:#333,stroke-width:2px
```

### 4.3 Implementación

#### Turno.java — Modelo de datos

```java
package edu.eci.arsw.repaso.caso1_turnos.model;

import java.io.Serializable;

public class Turno implements Serializable {
    private int numero;
    private String estado; // "ESPERANDO", "LLAMADO", "ATENDIDO"

    public Turno(int numero) {
        this.numero = numero;
        this.estado = "ESPERANDO";
    }

    public int getNumero() {
        return numero;
    }

    public String getEstado() {
        return estado;
    }

    public void setEstado(String estado) {
        this.estado = estado;
    }

    @Override
    public String toString() {
        return "Turno #" + numero + " [" + estado + "]";
    }
}
```

**Explicación paso a paso:**
1. `Serializable` permite que el objeto viaje por RMI o se persista.
2. Tres estados posibles: `ESPERANDO` (recién creado), `LLAMADO` (el admin lo llamó), `ATENDIDO` (finalizado).
3. Métodos getter/setter estándar para acceso controlado desde los hilos.

---

#### TurnManager.java — Monitor compartido con wait/notify

```java
package edu.eci.arsw.repaso.caso1_turnos.monitor;

public class TurnManager {
    private int turnoActual = 0;
    private boolean turnoLlamado = false;

    /**
     * Llamado por el hilo del administrador.
     * Actualiza el turno y despierta a todos los displays.
     */
    public synchronized void llamarTurno(int numero) {
        turnoActual = numero;
        turnoLlamado = true;
        notifyAll(); // Despierta a todos los displays bloqueados
    }

    /**
     * Llamado por los hilos de display.
     * Se bloquean hasta que se llame un nuevo turno.
     * @return el número del turno llamado
     */
    public synchronized int esperarTurno() throws InterruptedException {
        while (!turnoLlamado) {
            wait(); // Guard condition: evita spurious wakeups
        }
        turnoLlamado = false;
        return turnoActual;
    }

    public synchronized int getTurnoActual() {
        return turnoActual;
    }
}
```

**Explicación paso a paso:**
1. **Monitor compartido:** Todos los métodos son `synchronized` sobre la misma instancia de `TurnManager`. Esto garantiza exclusión mutua.
2. **`wait()` en `esperarTurno()`:** Cada display se bloquea hasta que el administrador llame un turno. El hilo libera el monitor mientras espera.
3. **`notifyAll()` en `llamarTurno()`:** Despierta a *todos* los displays bloqueados. Se usa `notifyAll` (no `notify`) para evitar *lost wakeup* si hubiera múltiples displays.
4. **Guard condition (`while`):** Previene *spurious wakeups* (el JVM puede despertar un hilo sin notificación). Con `if` en lugar de `while`, un despertar falso leería un turno no actualizado.
5. **Bandera `turnoLlamado`:** Evita que un display lea el turno anterior si se reconecta.

---

#### TurnServer.java — Servidor TCP concurrente

```java
package edu.eci.arsw.repaso.caso1_turnos.server;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.ServerSocket;
import java.net.Socket;

public class TurnServer {
    private static final int PUERTO = 36000;
    private TurnManager manager;

    public TurnServer() {
        manager = new TurnManager();
    }

    public void iniciar() throws Exception {
        try (ServerSocket serverSocket = new ServerSocket(PUERTO)) {
            System.out.println("🔄 Servidor de Turnos escuchando en puerto " + PUERTO);

            while (true) {
                Socket clientSocket = serverSocket.accept();
                System.out.println("Nuevo cliente conectado: " + clientSocket.getInetAddress());

                // Cada cliente se atiende en su propio hilo
                TurnDisplayHandler handler = new TurnDisplayHandler(clientSocket, manager);
                new Thread(handler).start();
            }
        }
    }

    public static void main(String[] args) throws Exception {
        new TurnServer().iniciar();
    }
}
```

**Explicación paso a paso:**
1. `ServerSocket(PUERTO)` crea un socket servidor TCP en el puerto `36000`.
2. Bucle infinito `while(true)` acepta conexiones entrantes con `accept()`.
3. Por cada conexión, se crea un `TurnDisplayHandler` y se lanza en un **nuevo hilo** (`new Thread(handler).start()`).
4. Esto permite que múltiples displays se conecten simultáneamente sin bloquearse entre sí.
5. El administrador también es un cliente TCP que envía comandos `LLAMAR:<num>`.

---

#### TurnDisplayHandler.java — Manejador por hilo

```java
package edu.eci.arsw.repaso.caso1_turnos.server;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.Socket;

public class TurnDisplayHandler implements Runnable {
    private Socket socket;
    private TurnManager manager;

    public TurnDisplayHandler(Socket socket, TurnManager manager) {
        this.socket = socket;
        this.manager = manager;
    }

    @Override
    public void run() {
        try (
            BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
            PrintWriter out = new PrintWriter(socket.getOutputStream(), true)
        ) {
            String request;
            while ((request = in.readLine()) != null) {
                if (request.startsWith("LLAMAR:")) {
                    // Comando del administrador
                    int numero = Integer.parseInt(request.split(":")[1]);
                    manager.llamarTurno(numero);
                    out.println("OK: Turno " + numero + " llamado");
                    System.out.println("Admin llamó turno #" + numero);

                } else if (request.equals("ESPERAR_TURNO")) {
                    // Comando del display: se bloquea hasta nuevo turno
                    int turno = manager.esperarTurno();
                    out.println("TURNO:" + turno);

                } else {
                    out.println("ERROR: comando desconocido");
                }
            }
        } catch (Exception e) {
            System.err.println("Cliente desconectado: " + e.getMessage());
        } finally {
            try { socket.close(); } catch (Exception ignored) {}
        }
    }
}
```

**Explicación paso a paso:**
1. Implementa `Runnable` para ejecutarse en un hilo separado.
2. `run()` abre streams de entrada/salida del socket.
3. **Bucle de lectura** `while ((request = in.readLine()) != null)` mantiene viva la conexión para múltiples comandos.
4. **Comando `LLAMAR:N`** (del admin): llama al `manager.llamarTurno(N)`, que hace `notifyAll()`.
5. **Comando `ESPERAR_TURNO`** (del display): llama a `manager.esperarTurno()`, que hace `wait()` bloqueante. Cuando el admin llama un turno, el wait se libera y se envía `TURNO:N` al display.
6. **Protocolo stateful:** La conexión se mantiene abierta para múltiples interacciones.
7. `finally` asegura que el socket se cierre incluso si hay error.

---

#### TurnAdminClient.java — Cliente del administrador

```java
package edu.eci.arsw.repaso.caso1_turnos.client;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.Socket;
import java.util.Scanner;

public class TurnAdminClient {
    public static void main(String[] args) throws Exception {
        String host = args.length > 0 ? args[0] : "127.0.0.1";
        int puerto = args.length > 1 ? Integer.parseInt(args[1]) : 36000;

        try (
            Socket socket = new Socket(host, puerto);
            PrintWriter out = new PrintWriter(socket.getOutputStream(), true);
            BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
            Scanner scanner = new Scanner(System.in)
        ) {
            System.out.println("=== ADMINISTRADOR DE TURNOS ===");
            System.out.print("Ingrese número de turno a llamar (0 para salir): ");

            while (scanner.hasNextLine()) {
                String input = scanner.nextLine().trim();
                if (input.equals("0")) break;

                out.println("LLAMAR:" + input);
                String response = in.readLine();
                System.out.println("Servidor: " + response);
                System.out.print("Siguiente turno: ");
            }
        }
    }
}
```

**Explicación paso a paso:**
1. Conecta al servidor TCP en `127.0.0.1:36000`.
2. Envía comandos `LLAMAR:N` con el número de turno.
3. Recibe confirmación `OK: Turno N llamado`.
4. Usa **try-with-resources** para auto-cerrar socket y streams.
5. El bucle con `Scanner` permite llamar múltiples turnos en una misma sesión.

---

### 4.4 Temas cubiertos en este caso

| Tema | Aplicación |
|------|-----------|
| **Monitores (synchronized)** | `TurnManager` como monitor compartido |
| **wait/notifyAll** | Señalización entre admin y displays |
| **Guard condition (while)** | `while (!turnoLlamado)` evita spurious wakeups |
| **Lost wakeup prevention** | `notifyAll()` + condición en el mismo bloque synchronized |
| **Pausa cooperativa** | Displays bloqueados en `wait()` vs Thread.suspend() |
| **Conteo dinámico de hilos** | Cada display es un hilo; el servidor no necesita saber cuántos hay |
| **TCP stateful** | Misma conexión para múltiples comandos |
| **Protocolo de aplicación** | `LLAMAR:N`, `ESPERAR_TURNO`, `TURNO:N` |

---

## 5. Caso 2 - Alpha Vantage API con Clientes Concurrentes

### 5.1 Descripción

Arquitectura que consume la API externa **Alpha Vantage** para obtener fluctuaciones de acciones (diaria, semanal, mensual). Cuenta con:

- **Dos clientes concurrentes** que hacen peticiones simultáneas.
- **Buffering** para optimizar E/S de red.
- **Paso de mensajes vs memoria compartida** para compartir resultados.
- **ExecutorService** como pool de hilos.

### 5.1.1 Scaffolding del Caso

```
edu/eci/arsw/repaso/caso2_alphavantage/
│
├── model/                          # Capa de datos
│   └── StockData.java              #   Cotización de acción (parseo JSON con Gson)
│
├── client/                         # Capa de cliente HTTP externo
│   └── AlphaVantageClient.java     #   HTTP GET a Alpha Vantage API (BufferedReader 8KB)
│
├── service/                        # Capa de servicios concurrentes
│   └── StockProcessor.java         #   ExecutorService(4) + ConcurrentHashMap (caché)
│
└── app/                            # Capa de aplicación/cliente final
    └── StockConcurrentClient.java  #   Punto de entrada: lanza consultas concurrentes
```

**Arquitectura por capas:**
| Capa | Responsabilidad | Tecnología |
|------|----------------|------------|
| `model` | Representación de datos de mercado | POJO + Gson (JSON parsing) |
| `client` | Comunicación con API externa | `HttpURLConnection`, `BufferedReader` (8KB buffer) |
| `service` | Lógica concurrente y caché | `ExecutorService`, `Callable`, `ConcurrentHashMap` |
| `app` | Orquestación y punto de entrada | `Future`, `get()` bloqueante |

**Patrón:** Pool de hilos + Caché thread-safe + Cliente HTTP con buffering.

### 5.2 Arquitectura

```mermaid
graph TD
    subgraph "Clientes Concurrentes"
        C1[Cliente 1 - Apple]
        C2[Cliente 2 - Google]
    end

    subgraph "Servidor Proxy"
        SP[StockProcessor<br/>ExecutorService<br/>ThreadPool: 4 hilos]
        ALPHA[AlphaVantageClient<br/>BufferedReader + BufferedReader<br/>con buffer 8KB]
        CACHE[ConcurrentHashMap<br/>Cache de respuestas]
    end

    subgraph "API Externa"
        AV[Alpha Vantage API<br/>alphavantage.co]
    end

    C1 -->|"GET /stock?symbol=AAPL"| SP
    C2 -->|"GET /stock?symbol=GOOGL"| SP
    SP --> ALPHA
    ALPHA -->|"HTTP GET<br/>api.alphavantage.co"| AV
    ALPHA --> CACHE
    SP --> C1
    SP --> C2

    style C1 fill:#afb,stroke:#333
    style C2 fill:#afb,stroke:#333
    style AV fill:#fbb,stroke:#333
```

```mermaid
classDiagram
    class StockData {
        +String symbol
        +String date
        +double open
        +double high
        +double low
        +double close
        +long volume
        +parseFromJSON(json): List~StockData~
    }

    class AlphaVantageClient {
        -String apiKey
        -String baseUrl
        +fetchDaily(symbol): List~StockData~
        +fetchWeekly(symbol): List~StockData~
        +fetchMonthly(symbol): List~StockData~
    }

    class StockProcessor {
        -ExecutorService executor
        -AlphaVantageClient client
        -ConcurrentHashMap cache
        +processSymbol(symbol, interval): Future~List~StockData~~
        +shutdown()
    }

    class StockConcurrentClient {
        -String symbol
        -String interval
        +main(args)
    }

    StockConcurrentClient --> StockProcessor : submit task
    StockProcessor --> AlphaVantageClient : fetch
    StockProcessor --> "Future~List~StockData~~" : retorna
```

### 5.2.2 Diagrama de Componentes

```mermaid
flowchart TB
    subgraph CLIENTES["Capa Cliente"]
        C1["«component»<br/>StockConcurrentClient<br/>Pool de Futures"]
    end

    subgraph PROCESADOR["Capa Proxy Concurrente"]
        SP["«component»<br/>StockProcessor<br/>ExecutorService(4)"]
        CACHE["«component»<br/>ConcurrentHashMap<br/>(Cache thread-safe)"]
        AVCLIENT["«component»<br/>AlphaVantageClient<br/>BufferedReader(8KB)"]
    end

    subgraph EXTERNA["Capa Externa"]
        API["«component»<br/>Alpha Vantage API<br/>api.alphavantage.co:443<br/>(HTTPS)"]
    end

    subgraph INTERFACES["Interfaces / Puertos"]
        I1["«interface»<br/>processSymbol(symbol,interval)<br/>→ Future&lt;List&gt;"]
        I2["«interface»<br/>fetchDaily/Weekly/Monthly()"]
    end

    C1 -->|"submit()"| I1
    I1 --> SP
    SP -->|"consume"| AVCLIENT
    SP -->|"escribe/lee"| CACHE
    AVCLIENT -->|"HTTP GET<br/>Puerto 443"| I2
    I2 --> API

    style C1 fill:#aaf,stroke:#333,stroke-width:2px
    style SP fill:#dfd,stroke:#333,stroke-width:2px
    style CACHE fill:#fda,stroke:#333,stroke-width:2px,stroke-dasharray: 5 5
    style AVCLIENT fill:#dfd,stroke:#333,stroke-width:2px
    style API fill:#fbb,stroke:#333,stroke-width:2px
```

### 5.3 Implementación

#### StockData.java — Modelo de datos de acción

```java
package edu.eci.arsw.repaso.caso2_alphavantage.model;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import com.google.gson.Gson;

public class StockData {
    private String symbol;
    private String date;
    private double open;
    private double high;
    private double low;
    private double close;
    private long volume;

    public StockData(String symbol, String date, double open, double high,
                     double low, double close, long volume) {
        this.symbol = symbol;
        this.date = date;
        this.open = open;
        this.high = high;
        this.low = low;
        this.close = close;
        this.volume = volume;
    }

    public static List<StockData> parseFromJSON(String symbol, String json) {
        List<StockData> result = new ArrayList<>();
        Gson gson = new Gson();

        // Alpha Vantage devuelve {"Time Series (Daily)": {...}}
        // Se parsea el JSON y se extraen las entradas
        Map<String, Object> root = gson.fromJson(json, Map.class);
        String key = root.keySet().stream()
                .filter(k -> k.contains("Time Series"))
                .findFirst().orElse(null);

        if (key != null) {
            Map<String, Map<String, String>> timeSeries =
                    (Map<String, Map<String, String>>) root.get(key);

            for (Map.Entry<String, Map<String, String>> entry : timeSeries.entrySet()) {
                String date = entry.getKey();
                Map<String, String> values = entry.getValue();
                result.add(new StockData(
                    symbol,
                    date,
                    Double.parseDouble(values.get("1. open")),
                    Double.parseDouble(values.get("2. high")),
                    Double.parseDouble(values.get("3. low")),
                    Double.parseDouble(values.get("4. close")),
                    Long.parseLong(values.get("5. volume"))
                ));
            }
        }
        return result;
    }

    @Override
    public String toString() {
        return String.format("%s | %s | O:%.2f H:%.2f L:%.2f C:%.2f V:%d",
                symbol, date, open, high, low, close, volume);
    }
}
```

**Explicación paso a paso:**
1. Cada `StockData` representa un día de cotización (apertura, máximo, mínimo, cierre, volumen).
2. `parseFromJSON()` usa Gson para parsear la respuesta de Alpha Vantage.
3. Localiza la clave dinámica "Time Series (Daily)" etc. mediante `contains`.
4. Itera sobre cada fecha y construye objetos `StockData`.
5. **Tema: Inmutabilidad funcional** — el parseo no modifica estado externo.

---

#### AlphaVantageClient.java — Cliente HTTP con buffering

```java
package edu.eci.arsw.repaso.caso2_alphavantage.client;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.HttpURLConnection;
import java.net.URL;
import java.util.List;

public class AlphaVantageClient {
    private static final String API_KEY = "DEMO"; // Reemplazar con API key real
    private static final String BASE_URL = "https://www.alphavantage.co/query";

    /**
     * Obtiene series de tiempo diarias para un símbolo.
     * Usa BufferedReader con buffer de 8KB para optimizar E/S.
     */
    public List<StockData> fetchDaily(String symbol) throws Exception {
        String urlStr = String.format("%s?function=TIME_SERIES_DAILY&symbol=%s&apikey=%s",
                BASE_URL, symbol, API_KEY);
        return fetch(urlStr, symbol);
    }

    public List<StockData> fetchWeekly(String symbol) throws Exception {
        String urlStr = String.format("%s?function=TIME_SERIES_WEEKLY&symbol=%s&apikey=%s",
                BASE_URL, symbol, API_KEY);
        return fetch(urlStr, symbol);
    }

    public List<StockData> fetchMonthly(String symbol) throws Exception {
        String urlStr = String.format("%s?function=TIME_SERIES_MONTHLY&symbol=%s&apikey=%s",
                BASE_URL, symbol, API_KEY);
        return fetch(urlStr, symbol);
    }

    private List<StockData> fetch(String urlStr, String symbol) throws Exception {
        URL url = new URL(urlStr);
        HttpURLConnection conn = (HttpURLConnection) url.openConnection();
        conn.setRequestMethod("GET");
        conn.setConnectTimeout(10000);
        conn.setReadTimeout(10000);

        // BufferedReader con buffer de 8KB para reducir syscalls
        try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(conn.getInputStream()), 8192)) {

            StringBuilder response = new StringBuilder();
            String line;
            while ((line = reader.readLine()) != null) {
                response.append(line);
            }
            return StockData.parseFromJSON(symbol, response.toString());
        }
    }
}
```

**Explicación paso a paso:**
1. **URL y HTTP:** Construye la URL con los parámetros `function`, `symbol` y `apikey` según la [documentación de Alpha Vantage](https://www.alphavantage.co/documentation/).
2. **Buffering (`8192` bytes):** `BufferedReader` con buffer de 8KB reduce la cantidad de syscalls `read()` al sistema operativo. Sin buffer, cada `readLine()` haría una syscall por carácter hasta encontrar '\n'. Con buffer, lee bloques de 8KB de una sola vez.
3. **Cuello de botella de syscalls:** Las llamadas al sistema (OS syscalls) son caras (~microsegundos cada una). El buffering reduce drásticamente la cantidad de syscalls.
4. **Try-with-resources:** Cierra automáticamente la conexión y el reader.
5. **Timeouts:** 10s para conexión y lectura evita que un hilo quede colgado para siempre.

---

#### StockProcessor.java — Procesador concurrente con ExecutorService

```java
package edu.eci.arsw.repaso.caso2_alphavantage.service;

import java.util.List;
import java.util.concurrent.*;

public class StockProcessor {
    private final ExecutorService executor;
    private final AlphaVantageClient client;
    private final ConcurrentHashMap<String, List<StockData>> cache;

    public StockProcessor(int hilos) {
        this.executor = Executors.newFixedThreadPool(hilos);
        this.client = new AlphaVantageClient();
        this.cache = new ConcurrentHashMap<>();
    }

    /**
     * Procesa un símbolo de forma asíncrona.
     * Retorna un Future para obtener el resultado cuando esté listo.
     */
    public Future<List<StockData>> processSymbol(String symbol, String interval) {
        return executor.submit(() -> {
            // Verificar caché primero (paso de mensajes vs memoria compartida)
            String cacheKey = symbol + ":" + interval;
            List<StockData> cached = cache.get(cacheKey);
            if (cached != null) {
                System.out.println("[CACHE HIT] " + cacheKey);
                return cached;
            }

            System.out.println("[CACHE MISS] Consultando " + symbol + " (" + interval + ")");
            List<StockData> data;
            switch (interval) {
                case "WEEKLY":  data = client.fetchWeekly(symbol);  break;
                case "MONTHLY": data = client.fetchMonthly(symbol); break;
                default:        data = client.fetchDaily(symbol);   break;
            }

            cache.put(cacheKey, data);
            return data;
        });
    }

    public void shutdown() {
        executor.shutdown();
    }
}
```

**Explicación paso a paso:**
1. **Pool de hilos fijo:** `Executors.newFixedThreadPool(hilos)` crea un pool con N hilos. Si se envían más tareas que hilos, se encolan.
2. **Callable + Future:** `executor.submit(Callable)` retorna un `Future<T>`. El cliente puede hacer otras tareas mientras la consulta se ejecuta en segundo plano, y luego llamar a `future.get()` para obtener el resultado (bloqueante si no está listo).
3. **Memoria compartida vs paso de mensajes:** El `ConcurrentHashMap` es un ejemplo de **memoria compartida** — todas las tareas acceden al mismo caché. En contraste, **paso de mensajes** (como en Go con channels) no compartiría la memoria sino que enviaría los datos por un canal.
4. **Caché thread-safe:** `ConcurrentHashMap` permite lecturas/escrituras concurrentes sin bloqueo explícito.

---

#### StockConcurrentClient.java — Cliente concurrente

```java
package edu.eci.arsw.repaso.caso2_alphavantage.app;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;

public class StockConcurrentClient {
    public static void main(String[] args) throws InterruptedException, ExecutionException {
        StockProcessor processor = new StockProcessor(4); // Pool de 4 hilos

        // Consultas concurrentes — se lanzan en paralelo
        List<Future<List<StockData>>> futures = new ArrayList<>();

        // Cliente 1: AAPL diario
        futures.add(processor.processSymbol("AAPL", "DAILY"));

        // Cliente 2: GOOGL diario
        futures.add(processor.processSymbol("GOOGL", "DAILY"));

        // Consultas adicionales
        futures.add(processor.processSymbol("MSFT", "WEEKLY"));
        futures.add(processor.processSymbol("AMZN", "MONTHLY"));

        System.out.println("⏳ Consultas lanzadas. Esperando resultados...\n");

        // Recolectar resultados (se bloquea hasta que cada uno esté listo)
        for (int i = 0; i < futures.size(); i++) {
            List<StockData> data = futures.get(i).get();
            System.out.println("── Resultado " + (i + 1) + " ──");
            System.out.println("Registros obtenidos: " + data.size());
            // Mostrar los primeros 3
            data.stream().limit(3).forEach(System.out::println);
            System.out.println();
        }

        processor.shutdown();
        System.out.println("Procesamiento completado.");
    }
}
```

**Explicación paso a paso:**
1. Se crea un `StockProcessor` con pool de 4 hilos.
2. Se lanzan **4 consultas simultáneas** al pool con `processSymbol()`. Cada una devuelve un `Future` inmediatamente (no bloquea).
3. `futures.get(i)` bloquea hasta que la i-ésima consulta tenga resultado.
4. Al ser concurrentes, las consultas a Alpha Vantage se ejecutan en paralelo reduciendo el tiempo total (si fueran secuenciales: 4 × T, concurrentes: ~T si el pool es suficiente).
5. **Paralelismo vs concurrencia:** Con 4 hilos y 4 consultas, hay paralelismo real (4 núcleos pueden ejecutarlos simultáneamente). Con más consultas que hilos, hay concurrencia (se turnan los hilos).

---

### 5.4 Temas cubiertos

| Tema | Aplicación |
|------|-----------|
| **Pool de hilos (ExecutorService)** | `FixedThreadPool(4)` para consultas concurrentes |
| **Callable/Future** | `submit(Callable)` → `Future<T>` |
| **Buffering E/S** | `BufferedReader(reader, 8192)` para reducir syscalls |
| **Memoria compartida** | `ConcurrentHashMap` como caché central |
| **Comparativa Java vs Go** | El mismo patrón en Go usaría goroutines + channels |
| **Operaciones atómicas** | `ConcurrentHashMap` usa CAS internamente |

---

## 6. Caso 3 - Sistema de Restaurante Concurrente

### 6.1 Descripción

Simulación completa de un restaurante con:
- **Múltiples meseros** (hilos) que toman pedidos de clientes.
- **Chefs** (hilos) que preparan los pedidos.
- **Monitor compartido** para la lista de pedidos (productor-consumidor).
- **Deadlock prevention** con orden fijo de recursos.
- **Semáforos** para controlar capacidad de la cocina.
- **CyclicBarrier** para sincronizar el inicio del turno.

### 6.1.1 Scaffolding del Caso

```
edu/eci/arsw/repaso/caso3_restaurante/
│
├── model/                          # Capa de datos
│   └── Pedido.java                 #   Pedido con ID thread-safe (synchronized)
│
├── monitor/                        # Capa de sincronización
│   └── RestauranteMonitor.java     #   Lock, Condition, Semaphore, cola compartida
│
├── thread/                         # Capa de hilos (productores/consumidores)
│   ├── Mesero.java                 #   Productor: Runnable + CyclicBarrier
│   └── Chef.java                   #   Consumidor: Runnable + CyclicBarrier
│
└── app/                            # Capa de aplicación
    └── SimulacionRestaurante.java  #   Punto de entrada: join, interrupt
```

**Arquitectura por capas:**
| Capa | Responsabilidad | Tecnología |
|------|----------------|------------|
| `model` | Datos del pedido con ID thread-safe | `synchronized` (clase) |
| `monitor` | Coordinación productor-consumidor | `ReentrantLock`, `Condition`, `Semaphore` |
| `thread` | Hilos ejecutores de la simulación | `Runnable`, `CyclicBarrier` |
| `app` | Orquestación del turno | `join()`, `interrupt()` |

**Patrón:** Productor-Consumidor con Lock/Condition + Semaphore para control de capacidad + CyclicBarrier para inicio sincronizado.

### 6.2 Arquitectura

```mermaid
graph TD
    subgraph "Meseros (Productores)"
        M1[Mesero 1]
        M2[Mesero 2]
        M3[Mesero 3]
    end

    subgraph "Monitor Compartido"
        COLA[("Cola de Pedidos<br/>LinkedList")]
        SEM[Semáforo<br/>Capacidad: 5]
    end

    subgraph "Chefs (Consumidores)"
        C1[Chef 1<br/>Plato Principal]
        C2[Chef 2<br/>Postres]
    end

    subgraph "Barrera"
        BAR["CyclicBarrier(5)<br/>Inicio del turno"]
    end

    M1 -->|"tomarPedido()"| COLA
    M2 -->|"tomarPedido()"| COLA
    M3 -->|"tomarPedido()"| COLA
    COLA -->|"preparar()"| C1
    COLA -->|"preparar()"| C2
    M1 --> BAR
    M2 --> BAR
    M3 --> BAR
    C1 --> BAR
    C2 --> BAR
```

```mermaid
classDiagram
    class Pedido {
        +int id
        +String plato
        +String mesa
        +long timestamp
        +toString()
    }

    class RestauranteMonitor {
        -Queue~Pedido~ colaPedidos
        -Semaphore capacidadCocina
        -Lock lock
        -Condition pedidoDisponible
        +tomarPedido(mesero, pedido)
        +prepararPedido(chef): Pedido
    }

    class Mesero {
        -String nombre
        -RestauranteMonitor monitor
        -CyclicBarrier barrera
        +run()
    }

    class Chef {
        -String nombre
        -String especialidad
        -RestauranteMonitor monitor
        -CyclicBarrier barrera
        +run()
    }

    class SimulacionRestaurante {
        +main(args)
    }

    SimulacionRestaurante --> RestauranteMonitor
    SimulacionRestaurante --> Mesero
    SimulacionRestaurante --> Chef
    Mesero --> RestauranteMonitor
    Chef --> RestauranteMonitor
```

### 6.2.2 Diagrama de Componentes

```mermaid
flowchart TB
    subgraph PROD["Productores"]
        M1["«thread»<br/>Mesero 1<br/>5 pedidos"]
        M2["«thread»<br/>Mesero 2<br/>5 pedidos"]
        M3["«thread»<br/>Mesero 3<br/>5 pedidos"]
    end

    subgraph MONITOR["Monitor Compartido"]
        RM["«component»<br/>RestauranteMonitor"]
        COLA["«resource»<br/>Queue&lt;Pedido&gt;<br/>LinkedList"]
        SEM["«resource»<br/>Semaphore(5)<br/>Capacidad cocina"]
        LOCK["«resource»<br/>ReentrantLock(fair)<br/>+ Condition"]
    end

    subgraph CONS["Consumidores"]
        C1["«thread»<br/>Chef 1<br/>Platos Fuertes"]
        C2["«thread»<br/>Chef 2<br/>Postres"]
    end

    subgraph SYNC["Sincronización"]
        BAR["«barrier»<br/>CyclicBarrier(5)<br/>Inicio de turno"]
    end

    M1 --->|"tomarPedido()"| RM
    M2 --->|"tomarPedido()"| RM
    M3 --->|"tomarPedido()"| RM
    RM -->|"produce"| COLA
    RM -->|"acquire/release"| SEM
    RM -->|"lock/unlock<br/>signal/await"| LOCK
    COLA -->|"prepararPedido()"| C1
    COLA -->|"prepararPedido()"| C2
    M1 -.->|"await()"| BAR
    M2 -.->|"await()"| BAR
    M3 -.->|"await()"| BAR
    C1 -.->|"await()"| BAR
    C2 -.->|"await()"| BAR

    style M1 fill:#afb,stroke:#333,stroke-width:2px
    style M2 fill:#afb,stroke:#333,stroke-width:2px
    style M3 fill:#afb,stroke:#333,stroke-width:2px
    style RM fill:#dfd,stroke:#333,stroke-width:2px
    style COLA fill:#fda,stroke:#333,stroke-dasharray:5 5
    style SEM fill:#fda,stroke:#333,stroke-dasharray:5 5
    style LOCK fill:#fda,stroke:#333,stroke-dasharray:5 5
    style C1 fill:#bbf,stroke:#333,stroke-width:2px
    style C2 fill:#bbf,stroke:#333,stroke-width:2px
    style BAR fill:#f9f,stroke:#333,stroke-width:2px
```

### 6.3 Implementación

#### Pedido.java — Modelo de datos

```java
package edu.eci.arsw.repaso.caso3_restaurante.model;

public class Pedido {
    private static int contadorGlobal = 0;
    private final int id;
    private final String plato;
    private final String mesa;
    private final long timestamp;

    public Pedido(String plato, String mesa) {
        synchronized (Pedido.class) {
            this.id = ++contadorGlobal;
        }
        this.plato = plato;
        this.mesa = mesa;
        this.timestamp = System.currentTimeMillis();
    }

    public int getId() { return id; }
    public String getPlato() { return plato; }
    public String getMesa() { return mesa; }

    @Override
    public String toString() {
        return String.format("Pedido #%d [%s para %s]", id, plato, mesa);
    }
}
```

**Explicación paso a paso:**
1. **ID autoincremental thread-safe:** `synchronized (Pedido.class)` protege el contador global. Sin sincronización, dos hilos podrían leer el mismo valor (race condition).
2. **Timestamp** para medir tiempos de preparación.
3. Objeto inmutable en la práctica (los campos son `final`).

---

#### RestauranteMonitor.java — Monitor central con Lock y Condition

```java
package edu.eci.arsw.repaso.caso3_restaurante.monitor;

import java.util.LinkedList;
import java.util.Queue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

public class RestauranteMonitor {
    private final Queue<Pedido> colaPedidos = new LinkedList<>();
    private final Semaphore capacidadCocina = new Semaphore(5);
    private final Lock lock = new ReentrantLock(true); // Fair = true
    private final Condition pedidoDisponible = lock.newCondition();

    /**
     * Productor: el mesero coloca un pedido en la cola.
     * Si la cocina está llena (semáforo sin permisos), el mesero espera.
     */
    public void tomarPedido(String mesero, Pedido pedido) throws InterruptedException {
        capacidadCocina.acquire(); // Espera si hay 5 pedidos en cocina

        lock.lock();
        try {
            colaPedidos.add(pedido);
            System.out.println("👨‍🍳 " + mesero + " tomó: " + pedido);
            pedidoDisponible.signal(); // Despierta a un chef (no a todos)
        } finally {
            lock.unlock();
        }
    }

    /**
     * Consumidor: el chef toma un pedido de la cola y lo prepara.
     * Si no hay pedidos, espera.
     */
    public Pedido prepararPedido(String chef) throws InterruptedException {
        lock.lock();
        try {
            while (colaPedidos.isEmpty()) {
                pedidoDisponible.await(); // Guard condition
            }
            Pedido pedido = colaPedidos.poll();
            System.out.println("👨‍🍳 " + chef + " prepara: " + pedido);
            return pedido;
        } finally {
            lock.unlock();
            capacidadCocina.release(); // Libera espacio en cocina
        }
    }
}
```

**Explicación paso a paso:**
1. **`ReentrantLock(true)`** con fairness garantiza que los hilos esperen en orden FIFO, evitando inanición.
2. **`Condition`** reemplaza `wait/notify` de monitores básicos. `pedidoDisponible.await()` bloquea al chef si no hay pedidos; `pedidoDisponible.signal()` despierta a un chef cuando llega un pedido.
3. **`Semaphore(5)`** limita la capacidad de la cocina a 5 pedidos simultáneos. `acquire()` bloquea si ya hay 5; `release()` libera cuando un chef termina.
4. **Productor-Consumidor:** Meseros producen pedidos, Chefs los consumen.
5. **Lock.unlock() en finally:** Esencial para evitar deadlocks si ocurre una excepción.

---

#### Mesero.java — Hilo productor

```java
package edu.eci.arsw.repaso.caso3_restaurante.thread;

import java.util.Random;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CyclicBarrier;

public class Mesero implements Runnable {
    private final String nombre;
    private final RestauranteMonitor monitor;
    private final CyclicBarrier barrera;
    private final String[] platos = {
        "Pasta Carbonara", "Pizza Margherita", "Ensalada César",
        "Sushi Rolls", "Hamburguesa Clásica"
    };
    private final Random random = new Random();

    public Mesero(String nombre, RestauranteMonitor monitor, CyclicBarrier barrera) {
        this.nombre = nombre;
        this.monitor = monitor;
        this.barrera = barrera;
    }

    @Override
    public void run() {
        try {
            // Barrera: todos los meseros y chefs empiezan al mismo tiempo
            barrera.await();

            for (int i = 0; i < 5; i++) {
                String plato = platos[random.nextInt(platos.length)];
                String mesa = "Mesa " + (random.nextInt(10) + 1);
                Pedido pedido = new Pedido(plato, mesa);

                monitor.tomarPedido(nombre, pedido);
                Thread.sleep(random.nextInt(1000)); // Tiempo entre pedidos
            }

            System.out.println("✅ " + nombre + " terminó su turno.");
        } catch (InterruptedException | BrokenBarrierException e) {
            Thread.currentThread().interrupt();
        }
    }
}
```

**Explicación paso a paso:**
1. **`CyclicBarrier`** sincroniza el inicio: todos los hilos (3 meseros + 2 chefs) esperan en `barrera.await()` hasta que los 5 lleguen. Entonces empiezan simultáneamente.
2. Cada mesero produce 5 pedidos aleatorios.
3. `Thread.sleep(random.nextInt(1000))` simula tiempo entre que toma un pedido y el siguiente.

---

#### Chef.java — Hilo consumidor

```java
package edu.eci.arsw.repaso.caso3_restaurante.thread;

import java.util.Random;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CyclicBarrier;

public class Chef implements Runnable {
    private final String nombre;
    private final String especialidad;
    private final RestauranteMonitor monitor;
    private final CyclicBarrier barrera;
    private final Random random = new Random();

    public Chef(String nombre, String especialidad, RestauranteMonitor monitor,
                CyclicBarrier barrera) {
        this.nombre = nombre;
        this.especialidad = especialidad;
        this.monitor = monitor;
        this.barrera = barrera;
    }

    @Override
    public void run() {
        try {
            barrera.await(); // Espera a todos antes de empezar

            while (true) {
                Pedido pedido = monitor.prepararPedido(nombre);

                // Simular tiempo de preparación según especialidad
                int tiempo = 500 + random.nextInt(1500);
                Thread.sleep(tiempo);

                System.out.println("🍽️ " + nombre + " (" + especialidad
                        + ") sirvió " + pedido.getPlato()
                        + " en " + tiempo + "ms");
            }
        } catch (InterruptedException | BrokenBarrierException e) {
            System.out.println("🔚 " + nombre + " (" + especialidad + ") finalizó su turno.");
            Thread.currentThread().interrupt();
        }
    }
}
```

**Explicación paso a paso:**
1. El chef queda en un bucle infinito `while(true)` — en un sistema real se detendría con una señal de cierre.
2. `monitor.prepararPedido()` bloquea al chef si no hay pedidos.
3. `Thread.sleep(tiempo)` simula el tiempo de cocción.
4. La especialidad es solo informativa; en una versión más compleja, los chefs solo tomarían pedidos de su especialidad.

---

#### SimulacionRestaurante.java — Punto de entrada

```java
package edu.eci.arsw.repaso.caso3_restaurante.app;

import java.util.concurrent.CyclicBarrier;

public class SimulacionRestaurante {
    public static void main(String[] args) throws InterruptedException {
        RestauranteMonitor monitor = new RestauranteMonitor();
        int totalHilos = 5; // 3 meseros + 2 chefs
        CyclicBarrier barrera = new CyclicBarrier(totalHilos,
                () -> System.out.println("🎬 ¡Todos listos! Comienza el turno..."));

        // Crear y lanzar meseros (productores)
        Thread m1 = new Thread(new Mesero("Mesero Carlos", monitor, barrera));
        Thread m2 = new Thread(new Mesero("Mesero Ana", monitor, barrera));
        Thread m3 = new Thread(new Mesero("Mesero Pedro", monitor, barrera));

        // Crear y lanzar chefs (consumidores)
        Thread c1 = new Thread(new Chef("Chef Luigi", "Platos Fuertes", monitor, barrera));
        Thread c2 = new Thread(new Chef("Chef Maria", "Postres", monitor, barrera));

        m1.start(); m2.start(); m3.start();
        c1.start(); c2.start();

        // Esperar a que los meseros terminen su tanda de pedidos
        m1.join(); m2.join(); m3.join();
        System.out.println("\n🛑 Todos los meseros terminaron.");

        // Los chefs siguen trabajando; en un sistema real,
        // se enviaría señal de cierre después de un tiempo.
        Thread.sleep(5000);
        System.out.println("\n⏰ Fin del servicio. Interrumpiendo chefs...");
        c1.interrupt();
        c2.interrupt();
    }
}
```

**Explicación paso a paso:**
1. `CyclicBarrier(totalHilos, runnable)`: Cuando los 5 hilos llaman `await()`, se ejecuta el `Runnable` ("¡Todos listos!") y todos proceden.
2. `m1.start()`... lanza los 5 hilos.
3. `m1.join()`, `m2.join()`, `m3.join()`: El hilo principal espera a que los 3 meseros terminen. `join()` es el mecanismo básico de sincronización para esperar a que un hilo muera.
4. `c1.interrupt()`, `c2.interrupt()`: Señal cooperativa para detener a los chefs. Los chefs verifican `InterruptedException` y terminan limpiamente.
5. **Prevención de deadlock:** Todos los accesos al monitor siguen el orden: `lock()` → `acquire()` → operación → `release()` → `unlock()`. No hay ciclos de espera.

---

### 6.4 Deadlock: qué es y cómo se previno

**Deadlock (abrazo mortal):** Ocurre cuando dos o más hilos esperan permanentemente por recursos que el otro tiene.

```
Hilo A: lock(X) → lock(Y)   Hilo B: lock(Y) → lock(X)
        ↓ espera Y               ↓ espera X
        ¡MUERTOS!
```

**Prevención en este caso:**
- **Orden fijo de locks:** Siempre `lock.lock()` → `capacidadCocina.acquire()/release()` → `lock.unlock()`.
- **Lock.unlock() en finally:** Asegura liberación incluso con excepción.
- **No hay locks anidados:** Cada método adquiere un solo `Lock` o un `Semaphore`, nunca ambos a la vez de forma cruzada.

**Race condition (condición de carrera):**
```java
// MAL: dos hilos pueden leer el mismo contador
public Pedido() { this.id = ++contadorGlobal; }

// BIEN: protegido con synchronized
public Pedido() {
    synchronized (Pedido.class) { this.id = ++contadorGlobal; }
}
```

---

### 6.5 Temas cubiertos

| Tema | Aplicación |
|------|-----------|
| **Productor-Consumidor** | Meseros (productores) → Cola → Chefs (consumidores) |
| **Lock / Condition** | ReentrantLock + Condition reemplaza synchronized/wait/notify |
| **Semaphore** | Capacidad de cocina limitada a 5 pedidos |
| **CyclicBarrier** | Todos empiezan el turno sincronizadamente |
| **join()** | Esperar a que meseros terminen |
| **interrupt()** | Señal cooperativa para detener chefs |
| **Deadlock prevention** | Orden fijo de recursos, unlock en finally |
| **Race condition** | Contador global protegido con synchronized |

---

## 7. Caso 4 - Chat Distribuido UDP Peer-to-Peer

### 7.1 Descripción

Sistema de chat distribuido sin servidor central:
- Cada peer tiene un **receptor** (hilo lector UDP) y un **emisor** (hilo escritor).
- Comunicación sin conexión mediante `DatagramSocket`.
- **Concurrencia:** El receptor corre en un hilo separado para no bloquear la entrada del usuario.

### 7.1.1 Scaffolding del Caso

```
edu/eci/arsw/repaso/caso4_chat_udp/
│
├── model/                          # Capa de datos
│   └── MensajeChat.java            #   Datagram → bytes (serialización manual)
│
└── peer/                           # Capa peer-to-peer
    ├── PeerReceptor.java           #   Hilo daemon: receive() bloqueante UDP
    ├── PeerEmisor.java             #   Hilo main: send() no bloqueante UDP
    └── PeerChat.java               #   Punto de entrada (lanza ambos hilos)
```

**Arquitectura por capas:**
| Capa | Responsabilidad | Tecnología |
|------|----------------|------------|
| `model` | Empaquetado de mensajes | `DatagramPacket`, serialización manual |
| `peer` | Comunicación bidireccional UDP | `DatagramSocket`, `Thread`, `setDaemon(true)` |

**Patrón:** Peer-to-peer con hilo separado para recepción (daemon) + hilo principal para envío.

### 7.2 Arquitectura

```mermaid
sequenceDiagram
    participant Peer1 as Peer A (7000)
    participant Peer2 as Peer B (7001)

    Note over Peer1,Peer2: Peer A registra a B en 127.0.0.1:7001
    Note over Peer2,Peer1: Peer B registra a A en 127.0.0.1:7000

    Peer1->>Peer2: UDP: "Hola desde A"
    Peer2-->>Peer1: UDP: "Recibido!"
    Peer1->>Peer2: UDP: "¿Cómo estás?"
    Peer2-->>Peer1: UDP: "Bien, gracias!"
```

```mermaid
classDiagram
    class MensajeChat {
        +String remitente
        +String texto
        +long timestamp
        +toDatagramPacket(direccion, puerto): DatagramPacket
        +fromDatagramPacket(packet): MensajeChat
    }

    class PeerReceptor {
        -DatagramSocket socket
        -int puertoPropio
        +run()
    }

    class PeerEmisor {
        -DatagramSocket socket
        -String destinoHost
        -int destinoPuerto
        -String nombre
        +run()
    }

    class PeerChat {
        +main(args)
    }

    PeerChat --> PeerReceptor
    PeerChat --> PeerEmisor
```

### 7.2.2 Diagrama de Componentes

```mermaid
flowchart TB
    subgraph PEER_A["Peer A — Alice"]
        PA_REC["«thread daemon»<br/>PeerReceptor<br/>UDP:7000"]
        PA_EMI["«main thread»<br/>PeerEmisor<br/>→ Bob:7001"]
    end

    subgraph PEER_B["Peer B — Bob"]
        PB_REC["«thread daemon»<br/>PeerReceptor<br/>UDP:7001"]
        PB_EMI["«main thread»<br/>PeerEmisor<br/>→ Alice:7000"]
    end

    subgraph PROTO["Formato de Mensaje"]
        MSG["«datagram»<br/>remitente|texto|timestamp<br/>max 1024 bytes"]
    end

    subgraph TRANSPORTE["Capa de Transporte"]
        UDP["UDP — Sin conexión<br/>No confiable<br/>No ordenado"]
    end

    PA_EMI -->|"DatagramPacket"| MSG
    MSG -->|"send()<br/>127.0.0.1:7001"| UDP
    UDP -->|"receive()<br/>bloqueante"| PB_REC

    PB_EMI -->|"DatagramPacket"| MSG
    MSG -->|"send()<br/>127.0.0.1:7000"| UDP
    UDP -->|"receive()<br/>bloqueante"| PA_REC

    style PA_REC fill:#afb,stroke:#333,stroke-width:2px
    style PA_EMI fill:#aaf,stroke:#333,stroke-width:2px
    style PB_REC fill:#afb,stroke:#333,stroke-width:2px
    style PB_EMI fill:#aaf,stroke:#333,stroke-width:2px
    style MSG fill:#fda,stroke:#333,stroke-dasharray:5 5
    style UDP fill:#fbb,stroke:#333,stroke-width:2px
```

### 7.3 Implementación

#### MensajeChat.java — Serialización manual sobre UDP

```java
package edu.eci.arsw.repaso.caso4_chat_udp.model;

import java.net.DatagramPacket;
import java.net.InetAddress;

public class MensajeChat {
    private String remitente;
    private String texto;
    private long timestamp;

    public MensajeChat(String remitente, String texto) {
        this.remitente = remitente;
        this.texto = texto;
        this.timestamp = System.currentTimeMillis();
    }

    /**
     * Convierte el mensaje a un DatagramPacket listo para enviar.
     * Formato: "remitente|texto|timestamp"
     */
    public DatagramPacket toDatagramPacket(InetAddress address, int port) {
        String data = remitente + "|" + texto + "|" + timestamp;
        byte[] buffer = data.getBytes();
        return new DatagramPacket(buffer, buffer.length, address, port);
    }

    /**
     * Extrae un MensajeChat de un DatagramPacket recibido.
     */
    public static MensajeChat fromDatagramPacket(DatagramPacket packet) {
        String raw = new String(packet.getData(), 0, packet.getLength());
        String[] parts = raw.split("\\|", 3);
        if (parts.length >= 2) {
            MensajeChat msg = new MensajeChat(parts[0], parts[1]);
            if (parts.length == 3) {
                msg.timestamp = Long.parseLong(parts[2]); // unchecked, simplificado
            }
            return msg;
        }
        return new MensajeChat("desconocido", raw);
    }

    @Override
    public String toString() {
        return "[" + remitente + "]: " + texto;
    }
}
```

**Explicación paso a paso:**
1. UDP no tiene conexión; los datos viajan en `DatagramPacket` como bytes.
2. Formato serializado: `"remitente|texto|timestamp"` separado por pipes.
3. `toDatagramPacket()` convierte el objeto a bytes, dirección y puerto.
4. `fromDatagramPacket()` reconstruye el objeto desde bytes recibidos.
5. **Vulnerabilidad:** Sin confirmación de entrega (UDP es "fire and forget").

---

#### PeerReceptor.java — Hilo lector UDP
```java
package edu.eci.arsw.repaso.caso4_chat_udp.peer;

import java.net.DatagramPacket;
import java.net.DatagramSocket;


public class PeerReceptor implements Runnable {
    private final int puertoPropio;

    public PeerReceptor(int puertoPropio) {
        this.puertoPropio = puertoPropio;
    }

    @Override
    public void run() {
        try (DatagramSocket socket = new DatagramSocket(puertoPropio)) {
            byte[] buffer = new byte[1024];

            while (true) {
                DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
                socket.receive(packet); // BLOQUEANTE: espera hasta recibir algo

                MensajeChat mensaje = MensajeChat.fromDatagramPacket(packet);
                System.out.println("\n" + mensaje);
                System.out.print("> "); // Re-imprime prompt
                System.out.flush();
            }
        } catch (Exception e) {
            System.err.println("Receptor error: " + e.getMessage());
        }
    }
}
```

**Explicación paso a paso:**
1. `DatagramSocket(puertoPropio)` abre un socket UDP en el puerto local.
2. `socket.receive(packet)` es **bloqueante**: el hilo se detiene hasta que llegue un datagrama.
3. Al recibir, convierte bytes a `MensajeChat` y lo imprime.
4. Corre en su **propio hilo** para que la entrada del usuario no se bloquee al esperar mensajes.
5. **Tolerancia a fallos:** Si un peer se desconecta, el otro peer no se ve afectado (UDP no tiene conexión que se "rompa").

---

#### PeerEmisor.java — Hilo escritor UDP

```java
package edu.eci.arsw.repaso.caso4_chat_udp.peer;

import java.net.DatagramSocket;
import java.net.InetAddress;
import java.util.Scanner;

public class PeerEmisor implements Runnable {
    private final String nombre;
    private final String destinoHost;
    private final int destinoPuerto;

    public PeerEmisor(String nombre, String destinoHost, int destinoPuerto) {
        this.nombre = nombre;
        this.destinoHost = destinoHost;
        this.destinoPuerto = destinoPuerto;
    }

    @Override
    public void run() {
        try (DatagramSocket socket = new DatagramSocket();
             Scanner scanner = new Scanner(System.in)) {

            InetAddress addr = InetAddress.getByName(destinoHost);

            System.out.println("Escribe mensajes (escribe '/exit' para salir):");
            System.out.print("> ");

            while (true) {
                String texto = scanner.nextLine();
                if ("/exit".equalsIgnoreCase(texto.trim())) {
                    break;
                }

                MensajeChat mensaje = new MensajeChat(nombre, texto);
                socket.send(mensaje.toDatagramPacket(addr, destinoPuerto));
                System.out.print("> ");
                System.out.flush();
            }
        } catch (Exception e) {
            System.err.println("Emisor error: " + e.getMessage());
        }
    }
}
```

**Explicación paso a paso:**
1. Crea un `DatagramSocket` sin puerto específico (el SO asigna un puerto efímero).
2. `InetAddress.getByName(destinoHost)` resuelve el host destino.
3. Bucle de lectura de consola: cada línea se envía como datagrama UDP.
4. `/exit` termina el bucle.
5. `socket.send(packet)` no espera confirmación — es **no bloqueante** a nivel de aplicación.

---

#### PeerChat.java — Punto de entrada

```java
package edu.eci.arsw.repaso.caso4_chat_udp.peer;

public class PeerChat {
    public static void main(String[] args) {
        if (args.length < 4) {
            System.out.println("Uso: PeerChat <nombre> <puerto-propio> <host-destino> <puerto-destino>");
            System.out.println("Ej:  PeerChat Alice 7000 127.0.0.1 7001");
            return;
        }

        String nombre = args[0];
        int puertoPropio = Integer.parseInt(args[1]);
        String hostDestino = args[2];
        int puertoDestino = Integer.parseInt(args[3]);

        // Lanzar receptor en hilo separado
        Thread receptor = new Thread(new PeerReceptor(puertoPropio));
        receptor.setDaemon(true);
        receptor.start();

        // El emisor corre en el hilo principal
        PeerEmisor emisor = new PeerEmisor(nombre, hostDestino, puertoDestino);
        emisor.run();
    }
}
```

**Explicación paso a paso:**
1. Recibe 4 argumentos: nombre, puerto propio, host destino, puerto destino.
2. El `PeerReceptor` se lanza como **daemon thread** (`setDaemon(true)`), lo que permite que la JVM termine cuando solo queden daemons.
3. El `PeerEmisor` corre en el **hilo principal** (main thread).
4. **Concurrencia:** Receptor y emisor operan en paralelo. Mientras el usuario escribe, el receptor puede recibir mensajes y mostrarlos (intercalándose con el prompt).

---

### 7.4 Comparativa TCP vs UDP

| Aspecto | Chat UDP (Caso 4) | Chat TCP (Caso 1) |
|---------|-------------------|-------------------|
| **Conexión** | Sin conexión | Orientado a conexión |
| **Confiabilidad** | No garantiza entrega | Garantiza entrega y orden |
| **Velocidad** | Más rápido (sin overhead) | Más lento (handshake, ACKs) |
| **Bloqueo** | `receive()` bloqueante | `readLine()` bloqueante |
| **Aplicación** | Streaming, VoIP, juegos | Archivos, mensajería confiable |

---

### 7.5 Temas cubiertos

| Tema | Aplicación |
|------|-----------|
| **UDP / DatagramSocket** | Comunicación sin conexión |
| **DatagramPacket** | Empaquetado de datos |
| **Multihilo** | Receptor en hilo separado |
| **Daemon threads** | `setDaemon(true)` para receptor |
| **Tolerancia a fallos** | UDP no se ve afectado por caída remota |
| **Protocolo de aplicación** | Formato `"remitente|texto|timestamp"` |

---

## 8. Caso 5 - Calculadora de Primos CAS vs Lock Java + Go

### 8.1 Descripción

Benchmark que compara:
- **Java:** `AtomicLong` (CAS) vs `synchronized` vs `ReentrantLock`.
- **Go:** `sync/atomic` vs `sync.Mutex`.
- **Métrica:** Tiempo para contar primos en un rango de 30 millones dividido en 3 workers.

### 8.1.1 Scaffolding del Caso

```
edu/eci/arsw/repaso/caso5_primos/
│
├── java/                              # Versión Java (modelo 1:1 Thread → OS)
│   ├── algorithm/                     #   Capa de algoritmo
│   │   └── PrimeCalculator.java       #     esPrimo() optimizado sqrt(n)
│   ├── worker/                        #   Capa de workers concurrentes
│   │   ├── PrimeWorkerCAS.java        #     Worker con AtomicLong (CAS lock-free)
│   │   └── PrimeWorkerLock.java       #     Worker con synchronized (lock tradicional)
│   └── benchmark/                     #   Capa de benchmark
│       └── PrimeBenchmark.java        #     Medición de tiempos comparativos
│
└── go/                                # Versión Go (modelo M:N goroutines)
    ├── algorithm/                     #   Capa de algoritmo
    │   └── prime.go                   #     Función esPrimo() en Go
    ├── worker/                        #   Capa de workers concurrentes
    │   ├── worker_cas.go              #     Worker con atomic.AddInt64
    │   └── worker_mutex.go            #     Worker con sync.Mutex
    └── main/                          #   Capa de entrada
        ├── benchmark_cas.go           #     Benchmark CAS
        └── benchmark_mutex.go         #     Benchmark Mutex
```

**Arquitectura por capas (Java y Go):**
| Capa | Responsabilidad | Java | Go |
|------|----------------|------|----|
| `algorithm` | Lógica de primalidad | `PrimeCalculator` | `prime.go` |
| `worker` | Ejecución concurrente segmentada | `PrimeWorker*` | `worker_*.go` |
| `benchmark` / `main` | Medición y comparación | `PrimeBenchmark` | `benchmark_*.go` |

**Patrón:** Divide y vencerás + Comparativa CAS vs Lock + Multilenguaje (Java/Go).

### 8.2 Arquitectura

```mermaid
graph LR
    subgraph "Java"
        J1[Worker 1<br/>0-10M] --> COUNTER["Contador<br/>AtomicLong"]
        J2[Worker 2<br/>10M-20M] --> COUNTER
        J3[Worker 3<br/>20M-30M] --> COUNTER
        COUNTER --> MAIN["Main recolecta<br/>resultado"]
    end

    subgraph "Go"
        G1[Goroutine 1<br/>0-10M] --> CH["channel<br/>(paso de mensajes)"]
        G2[Goroutine 2<br/>10M-20M] --> CH
        G3[Goroutine 3<br/>20M-30M] --> CH
        CH --> MAIN2["Main recolecta<br/>resultado"]
    end
```

### 8.2.2 Diagrama de Componentes

```mermaid
flowchart TB
    subgraph JAVA_SIDE["Java — Modelo 1:1 (Thread → OS Thread)"]
        BM["«component»<br/>PrimeBenchmark<br/>(main)"]
        W1["«thread»<br/>PrimeWorkerCAS<br/>Rango: 0-10M"]
        W2["«thread»<br/>PrimeWorkerCAS<br/>Rango: 10M-20M"]
        W3["«thread»<br/>PrimeWorkerCAS<br/>Rango: 20M-30M"]
        CTR["«atomic»<br/>AtomicLong<br/>CAS: addAndGet()"]
        CALC["«utility»<br/>PrimeCalculator<br/>esPrimo()"]
    end

    subgraph GO_SIDE["Go — Modelo M:N (goroutines → hilos SO)"]
        BM2["«main»<br/>go run prime_cas.go"]
        G1["«goroutine»<br/>workerCAS<br/>Rango: 0-10M"]
        G2["«goroutine»<br/>workerCAS<br/>Rango: 10M-20M"]
        G3["«goroutine»<br/>workerCAS<br/>Rango: 20M-30M"]
        CTR2["«atomic»<br/>sync/atomic<br/>AddInt64()"]
        WG["«sync»<br/>WaitGroup"]
    end

    BM -->|"start()"| W1
    BM -->|"start()"| W2
    BM -->|"start()"| W3
    W1 -->|"cuenta local →"| CTR
    W2 -->|"cuenta local →"| CTR
    W3 -->|"cuenta local →"| CTR
    W1 --> CALC
    W2 --> CALC
    W3 --> CALC
    BM -->|"join()"| W1
    BM -->|"join()"| W2
    BM -->|"join()"| W3

    BM2 -->|"go worker"| G1
    BM2 -->|"go worker"| G2
    BM2 -->|"go worker"| G3
    G1 -->|"cuenta local →"| CTR2
    G2 -->|"cuenta local →"| CTR2
    G3 -->|"cuenta local →"| CTR2
    BM2 --> WG
    G1 -.->|"defer wg.Done()"| WG
    G2 -.->|"defer wg.Done()"| WG
    G3 -.->|"defer wg.Done()"| WG
    BM2 -->|"wg.Wait()"| WG

    style BM fill:#aaf,stroke:#333,stroke-width:2px
    style W1 fill:#afb,stroke:#333,stroke-width:2px
    style W2 fill:#afb,stroke:#333,stroke-width:2px
    style W3 fill:#afb,stroke:#333,stroke-width:2px
    style CTR fill:#f96,stroke:#333,stroke-width:2px
    style CALC fill:#ddd,stroke:#333,stroke-dasharray:5 5
    style BM2 fill:#aaf,stroke:#333,stroke-width:2px
    style G1 fill:#bbf,stroke:#333,stroke-width:2px
    style G2 fill:#bbf,stroke:#333,stroke-width:2px
    style G3 fill:#bbf,stroke:#333,stroke-width:2px
    style CTR2 fill:#f96,stroke:#333,stroke-width:2px
    style WG fill:#fda,stroke:#333,stroke-width:2px
```

### 8.3 Implementación Java

#### PrimeCalculator.java — Núcleo de cálculo de primos

```java
package edu.eci.arsw.repaso.caso5_primos.java.algorithm;

public class PrimeCalculator {

    /**
     * Verifica si un número es primo.
     * Optimizado: solo revisa hasta sqrt(n) y descarta pares > 2.
     */
    public static boolean esPrimo(long n) {
        if (n < 2) return false;
        if (n == 2) return true;
        if (n % 2 == 0) return false;

        long limite = (long) Math.sqrt(n);
        for (long i = 3; i <= limite; i += 2) {
            if (n % i == 0) return false;
        }
        return true;
    }
}
```

**Explicación paso a paso:**
1. Casos base: <2 no es primo, 2 es primo, pares >2 no son primos.
2. Itera solo hasta `sqrt(n)` (si n = a × b, uno de los factores ≤ sqrt(n)).
3. Salta los números pares (`i += 2`), reduciendo iteraciones a la mitad.

---

#### PrimeWorkerCAS.java — Worker con AtomicLong

```java
package edu.eci.arsw.repaso.caso5_primos.java.worker;

import java.util.concurrent.atomic.AtomicLong;

public class PrimeWorkerCAS implements Runnable {
    private final long inicio;
    private final long fin;
    private final AtomicLong contadorCompartido;

    public PrimeWorkerCAS(long inicio, long fin, AtomicLong contadorCompartido) {
        this.inicio = inicio;
        this.fin = fin;
        this.contadorCompartido = contadorCompartido;
    }

    @Override
    public void run() {
        long contadorLocal = 0;
        for (long i = inicio; i <= fin; i++) {
            if (PrimeCalculator.esPrimo(i)) {
                contadorLocal++;
            }
        }
        // CAS: una sola operación atómica sin lock
        contadorCompartido.addAndGet(contadorLocal);
    }
}
```

**Explicación paso a paso:**
1. Cada worker cuenta primos en **su rango** usando un contador **local**.
2. Al finalizar, suma su contador local al contador compartido con `addAndGet()`.
3. **`AtomicLong.addAndGet()`** usa CAS (Compare-And-Swap) internamente: es una operación atómica libre de cerrojos que, en ausencia de contención, es más rápida que `synchronized`.

---

#### PrimeWorkerLock.java — Worker con synchronized

```java
package edu.eci.arsw.repaso.caso5_primos.java.worker;

public class PrimeWorkerLock implements Runnable {
    private final long inicio;
    private final long fin;
    private final long[] contadorCompartido;

    public PrimeWorkerLock(long inicio, long fin, long[] contadorCompartido) {
        this.inicio = inicio;
        this.fin = fin;
        this.contadorCompartido = contadorCompartido;
    }

    @Override
    public void run() {
        long contadorLocal = 0;
        for (long i = inicio; i <= fin; i++) {
            if (PrimeCalculator.esPrimo(i)) {
                contadorLocal++;
            }
        }
        // Lock tradicional: synchronized
        synchronized (contadorCompartido) {
            contadorCompartido[0] += contadorLocal;
        }
    }
}
```

**Explicación paso a paso:**
1. Igual que CAS pero usa `synchronized` para la suma final.
2. `synchronized(contadorCompartido)` adquiere el monitor del array. Si dos workers terminan al mismo tiempo, uno espera.
3. **Overhead:** `synchronized` implica adquisición/liberación del monitor (incluso si no hay contención).

---

#### PrimeBenchmark.java — Comparativa de rendimiento

```java
package edu.eci.arsw.repaso.caso5_primos.java.benchmark;

import java.util.concurrent.atomic.AtomicLong;

public class PrimeBenchmark {
    private static final long RANGO_INICIO = 0;
    private static final long RANGO_FIN = 30_000_000;
    private static final int NUM_WORKERS = 3;

    public static void main(String[] args) throws Exception {
        System.out.println("=== Benchmark: Cálculo de Primos [0 - 30M] ===\n");

        long inicio = System.currentTimeMillis();
        long resultadoCAS = ejecutarCAS();
        long tiempoCAS = System.currentTimeMillis() - inicio;

        inicio = System.currentTimeMillis();
        long resultadoLock = ejecutarLock();
        long tiempoLock = System.currentTimeMillis() - inicio;

        System.out.println("Resultados (deben ser iguales):");
        System.out.println("  CAS: " + resultadoCAS);
        System.out.println("  Lock: " + resultadoLock);
        System.out.println("\nTiempos:");
        System.out.println("  CAS (AtomicLong): " + tiempoCAS + "ms");
        System.out.println("  Lock (synchronized): " + tiempoLock + "ms");

        double diferencia = ((double) tiempoLock - tiempoCAS) / tiempoCAS * 100;
        System.out.printf("  Diferencia: %.2f%% %s%n",
                Math.abs(diferencia),
                diferencia > 0 ? "más rápido CAS" : "más rápido Lock");
    }

    private static long ejecutarCAS() throws Exception {
        AtomicLong contador = new AtomicLong(0);
        long segmento = RANGO_FIN / NUM_WORKERS;
        Thread[] workers = new Thread[NUM_WORKERS];

        for (int i = 0; i < NUM_WORKERS; i++) {
            long inicio = i * segmento;
            long fin = (i == NUM_WORKERS - 1) ? RANGO_FIN : inicio + segmento - 1;
            workers[i] = new Thread(new PrimeWorkerCAS(inicio, fin, contador));
            workers[i].start();
        }

        for (Thread t : workers) {
            t.join();
        }
        return contador.get();
    }

    private static long ejecutarLock() throws Exception {
        long[] contador = new long[1];
        long segmento = RANGO_FIN / NUM_WORKERS;
        Thread[] workers = new Thread[NUM_WORKERS];

        for (int i = 0; i < NUM_WORKERS; i++) {
            long inicio = i * segmento;
            long fin = (i == NUM_WORKERS - 1) ? RANGO_FIN : inicio + segmento - 1;
            workers[i] = new Thread(new PrimeWorkerLock(inicio, fin, contador));
            workers[i].start();
        }

        for (Thread t : workers) {
            t.join();
        }
        return contador[0];
    }
}
```

**Explicación paso a paso:**
1. Divide el rango `[0, 30.000.000]` en 3 segmentos iguales de 10M.
2. `ejecutarCAS()` y `ejecutarLock()` lanzan 3 workers en paralelo y usan `join()` para esperar a que todos terminen.
3. Mide tiempo con `System.currentTimeMillis()` antes y después.
4. **Resultado esperado:** CAS suele ser ligeramente más rápido por ser libre de cerrojos (no hay contención porque cada worker suma una sola vez al final).

---

### 8.4 Implementación Go (comparativa)

#### prime_cas.go

```go
package main

import (
	"fmt"
	"math"
	"sync/atomic"
	"time"
)

func esPrimo(n int64) bool {
	if n < 2 {
		return false
	}
	if n == 2 {
		return true
	}
	if n%2 == 0 {
		return false
	}
	limite := int64(math.Sqrt(float64(n)))
	for i := int64(3); i <= limite; i += 2 {
		if n%i == 0 {
			return false
		}
	}
	return true
}

func workerCAS(inicio, fin int64, contador *int64, wg *sync.WaitGroup) {
	defer wg.Done()
	var local int64 = 0
	for i := inicio; i <= fin; i++ {
		if esPrimo(i) {
			local++
		}
	}
	atomic.AddInt64(contador, local) // CAS en Go
}

func main() {
	var contador int64 = 0
	var wg sync.WaitGroup
	rangoFin := int64(30_000_000)
	numWorkers := 3
	segmento := rangoFin / int64(numWorkers)

	inicio := time.Now()

	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		start := int64(i) * segmento
		end := start + segmento - 1
		if i == numWorkers-1 {
			end = rangoFin
		}
		go workerCAS(start, end, &contador, &wg) // Goroutine
	}

	wg.Wait() // Espera a todas las goroutines
	fmt.Printf("Primos encontrados (CAS): %d\n", contador)
	fmt.Printf("Tiempo: %v\n", time.Since(inicio))
}
```

#### prime_mutex.go

```go
package main

import (
	"fmt"
	"math"
	"sync"
	"time"
)

// esPrimo igual que arriba

func workerMutex(inicio, fin int64, contador *int64, mu *sync.Mutex, wg *sync.WaitGroup) {
	defer wg.Done()
	var local int64 = 0
	for i := inicio; i <= fin; i++ {
		if esPrimo(i) {
			local++
		}
	}
	mu.Lock()
	*contador += local
	mu.Unlock()
}

func main() {
	var contador int64 = 0
	var mu sync.Mutex
	var wg sync.WaitGroup
	rangoFin := int64(30_000_000)
	numWorkers := 3
	segmento := rangoFin / int64(numWorkers)

	inicio := time.Now()
	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		start := int64(i) * segmento
		end := start + segmento - 1
		if i == numWorkers-1 {
			end = rangoFin
		}
		go workerMutex(start, end, &contador, &mu, &wg)
	}
	wg.Wait()
	fmt.Printf("Primos encontrados (Mutex): %d\n", contador)
	fmt.Printf("Tiempo: %v\n", time.Since(inicio))
}
```

---

### 8.5 Comparativa Java vs Go

| Aspecto | Java | Go |
|---------|------|----|
| **Hilos vs Goroutines** | `Thread` (1:1 con OS thread) | `goroutine` (M:N scheduling) |
| **Sincronización** | `synchronized`, `ReentrantLock` | `sync.Mutex` |
| **CAS** | `AtomicLong.addAndGet()` | `atomic.AddInt64()` |
| **Espera de hilos** | `thread.join()` | `sync.WaitGroup.Wait()` |
| **Modelo** | Memoria compartida + locks | **Channels** (paso de mensajes) o mutex |
| **Overhead por hilo** | ~1MB de stack por Thread | ~4KB de stack por goroutine |
| **Creación de hilos** | `new Thread().start()` | `go func()` |

**Modelo 1:1 (Java):** Cada `Thread` Java mapea a un hilo del SO. Si tienes 1000 hilos, tienes 1000 hilos del SO.

**Modelo M:N (Go):** Muchas goroutines (M) se multiplexan sobre pocos hilos del SO (N). El scheduler de Go decide cuándo cambiar de goroutine.

---

### 8.6 Temas cubiertos

| Tema | Aplicación |
|------|-----------|
| **CAS (AtomicLong)** | `addAndGet()` sin locks |
| **synchronized vs CAS** | Comparativa de rendimiento |
| **División en segmentos** | 3 workers, rango de 10M cada uno |
| **join()** | Esperar a workers en Java |
| **sync.WaitGroup** | Esperar a goroutines en Go |
| **Goroutines** | `go worker()` |
| **Modelo 1:1 vs M:N** | Comparativa Java vs Go |
| **Paralelismo vs concurrencia** | Workers en paralelo vs en serie |

---

## 9. Caso 6 - Servidor HTTP con Pool de Hilos y Future

### 9.1 Descripción

Servidor HTTP que:
- Procesa solicitudes de procesamiento de imágenes (simulado).
- Usa `ExecutorService` con pool de hilos.
- Cada solicitud es un `Callable` que retorna un `Future<ImageResult>`.
- Demuestra `Callable`, `Future`, `FutureTask` y `CompletionService`.

### 9.1.1 Scaffolding del Caso

```
edu/eci/arsw/repaso/caso6_http_pool/
│
├── server/                          # Capa de servidor HTTP
│   ├── HttpPoolServer.java          #   ServerSocket :37000 (acepta conexiones)
│   └── RequestHandler.java          #   Procesa GET /process y GET /result
│
├── task/                            # Capa de tareas asíncronas
│   └── ImageProcessorTask.java      #   Callable<Result> (simula filtro de imagen)
│
└── client/                          # Capa de cliente
    └── ConcurrentClient.java        #   8 requests concurrentes al servidor
```

**Arquitectura por capas:**
| Capa | Responsabilidad | Tecnología |
|------|----------------|------------|
| `server` | Servidor HTTP sobre TCP | `ServerSocket`, `BufferedReader`, `PrintWriter` |
| `task` | Lógica de procesamiento asíncrono | `Callable`, `Future`, `Thread.sleep()` |
| `client` | Cliente concurrente | `ExecutorService`, `Socket` |

**Patrón:** Servidor HTTP manual + Pool de hilos + Patrón async-response (submit → Future → get).

### 9.2 Arquitectura

```mermaid
sequenceDiagram
    participant Client as Cliente
    participant Server as HttpPoolServer
    participant Pool as ThreadPool<br/>(4 hilos)
    participant Task as ImageProcessorTask

    Client->>Server: GET /process?filter=sepia&img=1
    Server->>Pool: submit(task)
    Pool->>Task: Ejecuta Callable
    Task-->>Pool: Future<Result>
    Pool-->>Server: Future
    Server-->>Client: HTTP 200 "Procesando..."
    Note over Client: Tiempo después...
    Client->>Server: GET /result?id=1
    Server->>Pool: future.get()
    Pool-->>Server: Imagen lista
    Server-->>Client: HTTP 200 JSON resultado
```

```mermaid
classDiagram
    class HttpPoolServer {
        -ServerSocket serverSocket
        -ExecutorService pool
        -ConcurrentHashMap~String, Future~Result~~ futures
        +main(args)
    }

    class RequestHandler {
        -Socket clientSocket
        -ExecutorService pool
        -ConcurrentHashMap futures
        +run()
    }

    class ImageProcessorTask {
        -String imageId
        -String filter
        +call(): Result
    }

    class ConcurrentClient {
        +main(args)
    }

    HttpPoolServer --> RequestHandler
    HttpPoolServer --> "ExecutorService"
    RequestHandler --> "ExecutorService"
    ImageProcessorTask ..|> Callable~Result~
    ConcurrentClient ..> HttpPoolServer : HTTP requests
```

### 9.2.2 Diagrama de Componentes

```mermaid
flowchart TB
    subgraph CLIENTE["Capa Cliente"]
        CC["«component»<br/>ConcurrentClient<br/>Pool de 4 hilos<br/>8 requests simultáneos"]
    end

    subgraph SERVER["Servidor HTTP"]
        HS["«component»<br/>HttpPoolServer<br/>TCP:37000"]
        RH["«component»<br/>RequestHandler xN<br/>(hilo por request)"]
        FUT["«component»<br/>ConcurrentHashMap&lt;String, Future&gt;<br/>Cache de tareas"]
    end

    subgraph POOL["Pool de Procesamiento"]
        EXEC["«component»<br/>ExecutorService<br/>FixedThreadPool(4)"]
        T1["«callable»<br/>ImageProcessorTask<br/>id=1, filtro=sepia"]
        T2["«callable»<br/>ImageProcessorTask<br/>id=2, filtro=none"]
    end

    subgraph HTTP_PROTO["Protocolo HTTP"]
        END1["GET /process?img=&lt;id&gt;&filter=&lt;f&gt;<br/>→ 200 JSON {status:processing}"]
        END2["GET /result?id=&lt;id&gt;<br/>→ 200 JSON resultado<br/>→ 408 Timeout"]
        HDRS["Headers: Content-Type<br/>Content-Length<br/>Connection: close"]
    end

    CC -->|"HTTP GET"| HS
    HS --> RH
    RH -->|"submit(Callable)"| EXEC
    EXEC -->|"crea"| T1
    EXEC -->|"crea"| T2
    RH -->|"guarda Future&lt;id&gt;"| FUT
    CC -->|"HTTP GET /result"| HS
    RH -->|"future.get(10s)"| FUT
    RH -.->|"implementa"| END1
    RH -.->|"implementa"| END2

    style CC fill:#aaf,stroke:#333,stroke-width:2px
    style HS fill:#dfd,stroke:#333,stroke-width:2px
    style RH fill:#dfd,stroke:#333,stroke-width:2px
    style FUT fill:#fda,stroke:#333,stroke-dasharray:5 5
    style EXEC fill:#bfb,stroke:#333,stroke-width:2px
    style T1 fill:#bbf,stroke:#333,stroke-width:2px
    style T2 fill:#bbf,stroke:#333,stroke-width:2px
```

### 9.3 Implementación

#### ImageProcessorTask.java — Tarea asíncrona con Callable

```java
package edu.eci.arsw.repaso.caso6_http_pool.task;

import java.util.concurrent.Callable;

public class ImageProcessorTask implements Callable<ImageProcessorTask.Result> {

    public static class Result {
        public final String imageId;
        public final String filter;
        public final long processingTimeMs;
        public final boolean success;

        public Result(String imageId, String filter, long processingTimeMs, boolean success) {
            this.imageId = imageId;
            this.filter = filter;
            this.processingTimeMs = processingTimeMs;
            this.success = success;
        }

        public String toJSON() {
            return String.format(
                "{\"imageId\":\"%s\",\"filter\":\"%s\",\"timeMs\":%d,\"success\":%b}",
                imageId, filter, processingTimeMs, success
            );
        }
    }

    private final String imageId;
    private final String filter;

    public ImageProcessorTask(String imageId, String filter) {
        this.imageId = imageId;
        this.filter = filter;
    }

    @Override
    public Result call() throws Exception {
        long start = System.currentTimeMillis();

        // Simular procesamiento pesado de imagen
        Thread.sleep(2000 + (int)(Math.random() * 2000));

        long elapsed = System.currentTimeMillis() - start;
        return new Result(imageId, filter, elapsed, true);
    }
}
```

**Explicación paso a paso:**
1. `Callable<Result>` es similar a `Runnable` pero retorna un valor y puede lanzar excepciones.
2. `call()` ejecuta el procesamiento simulado (sleep de 2-4 segundos).
3. El `Result` contiene metadatos del procesamiento y se serializa a JSON.
4. **Objeto inmutable:** `Result` tiene campos `final` y sin setters.

---

#### HttpPoolServer.java — Servidor HTTP con pool

```java
package edu.eci.arsw.repaso.caso6_http_pool.server;

import java.io.*;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.*;

public class HttpPoolServer {
    private static final int PUERTO = 37000;
    private final ExecutorService pool = Executors.newFixedThreadPool(4);
    private final ConcurrentHashMap<String, Future<ImageProcessorTask.Result>> futures
            = new ConcurrentHashMap<>();

    public void iniciar() throws IOException {
        try (ServerSocket serverSocket = new ServerSocket(PUERTO)) {
            System.out.println("Servidor HTTP con Pool iniciado en puerto " + PUERTO);

            while (true) {
                Socket clientSocket = serverSocket.accept();
                new Thread(new RequestHandler(clientSocket, pool, futures)).start();
            }
        }
    }

    public static void main(String[] args) throws IOException {
        new HttpPoolServer().iniciar();
    }
}
```

---

#### RequestHandler.java — Manejador de peticiones

```java
package edu.eci.arsw.repaso.caso6_http_pool.server;

import java.io.*;
import java.net.Socket;
import java.util.concurrent.*;

public class RequestHandler implements Runnable {
    private final Socket socket;
    private final ExecutorService pool;
    private final ConcurrentHashMap<String, Future<ImageProcessorTask.Result>> futures;

    public RequestHandler(Socket socket, ExecutorService pool,
                          ConcurrentHashMap<String, Future<ImageProcessorTask.Result>> futures) {
        this.socket = socket;
        this.pool = pool;
        this.futures = futures;
    }

    @Override
    public void run() {
        try (BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
             PrintWriter out = new PrintWriter(socket.getOutputStream(), true)) {

            String requestLine = in.readLine();
            if (requestLine == null) return;
            System.out.println("Request: " + requestLine);

            String[] parts = requestLine.split(" ");
            String method = parts[0];
            String path = parts[1];

            if ("GET".equals(method) && path.startsWith("/process")) {
                handleProcess(path, out);
            } else if ("GET".equals(method) && path.startsWith("/result")) {
                handleResult(path, out);
            } else {
                sendResponse(out, 400, "text/plain", "Bad Request");
            }
        } catch (Exception e) {
            System.err.println("Error: " + e.getMessage());
        } finally {
            try { socket.close(); } catch (Exception ignored) {}
        }
    }

    private void handleProcess(String path, PrintWriter out) {
        String imageId = extractParam(path, "img");
        String filter = extractParam(path, "filter");
        if (imageId == null) {
            sendResponse(out, 400, "text/plain", "Missing img parameter");
            return;
        }

        ImageProcessorTask task = new ImageProcessorTask(imageId, filter != null ? filter : "none");
        Future<ImageProcessorTask.Result> future = pool.submit(task);
        futures.put(imageId, future);

        sendResponse(out, 200, "application/json",
                "{\"status\":\"processing\",\"imageId\":\"" + imageId + "\"}");
    }

    private void handleResult(String path, PrintWriter out) {
        String imageId = extractParam(path, "id");
        if (imageId == null || !futures.containsKey(imageId)) {
            sendResponse(out, 404, "text/plain", "Image not found");
            return;
        }

        try {
            Future<ImageProcessorTask.Result> future = futures.get(imageId);
            // get() bloquea hasta que el resultado esté listo
            ImageProcessorTask.Result result = future.get(10, TimeUnit.SECONDS);
            sendResponse(out, 200, "application/json", result.toJSON());
        } catch (TimeoutException e) {
            sendResponse(out, 408, "text/plain", "Request Timeout");
        } catch (Exception e) {
            sendResponse(out, 500, "text/plain", "Internal Error");
        }
    }

    private String extractParam(String path, String param) {
        if (!path.contains("?")) return null;
        String query = path.split("\\?")[1];
        for (String pair : query.split("&")) {
            String[] kv = pair.split("=");
            if (kv.length == 2 && kv[0].equals(param)) return kv[1];
        }
        return null;
    }

    private void sendResponse(PrintWriter out, int statusCode, String contentType, String body) {
        String status = switch (statusCode) {
            case 200 -> "200 OK";
            case 400 -> "400 Bad Request";
            case 404 -> "404 Not Found";
            case 408 -> "408 Request Timeout";
            case 500 -> "500 Internal Server Error";
            default -> "500 Internal Server Error";
        };
        out.println("HTTP/1.1 " + status);
        out.println("Content-Type: " + contentType);
        out.println("Content-Length: " + body.getBytes().length);
        out.println("Connection: close");
        out.println();
        out.println(body);
    }
}
```

**Explicación paso a paso:**
1. **Pool de 4 hilos:** Las tareas de procesamiento de imágenes se envían al pool, no se ejecutan en el hilo del request.
2. **Dos endpoints:**
   - `GET /process?img=1&filter=sepia` → Inicia el procesamiento, retorna inmediatamente con un ID.
   - `GET /result?id=1` → Consulta el resultado, bloquea hasta que esté listo (con timeout de 10s).
3. **`Future.get(timeout, unit)`:** Permite esperar con límite de tiempo, lanzando `TimeoutException` si excede.
4. **`ConcurrentHashMap`** asocia imageId con Future para consulta posterior.
5. **Códigos HTTP:** 200, 400, 404, 408, 500 — manejo completo de estados.
6. **Protocolo HTTP manual:** Construye la respuesta línea por línea (status line, headers, body).

---

#### ConcurrentClient.java — Cliente que lanza múltiples requests

```java
package edu.eci.arsw.repaso.caso6_http_pool.client;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;

public class ConcurrentClient {
    public static void main(String[] args) throws Exception {
        ExecutorService clientPool = Executors.newFixedThreadPool(4);
        List<Future<String>> responses = new ArrayList<>();

        // Lanzar 8 requests concurrentes al servidor
        for (int i = 1; i <= 8; i++) {
            final int imgId = i;
            responses.add(clientPool.submit(() -> {
                try (Socket s = new Socket("127.0.0.1", 37000);
                     PrintWriter out = new PrintWriter(s.getOutputStream(), true);
                     BufferedReader in = new BufferedReader(new InputStreamReader(s.getInputStream()))) {

                    out.println("GET /process?img=" + imgId + "&filter=sepia HTTP/1.1");
                    out.println("Host: localhost");
                    out.println();
                    StringBuilder response = new StringBuilder();
                    String line;
                    while ((line = in.readLine()) != null) {
                        response.append(line).append("\n");
                    }
                    return response.toString();
                }
            }));
        }

        // Recolectar respuestas
        for (int i = 0; i < responses.size(); i++) {
            System.out.println("Respuesta " + (i + 1) + ":\n" + responses.get(i).get());
        }
        clientPool.shutdown();
    }
}
```

**Explicación paso a paso:**
1. **Cliente concurrente:** Usa su propio pool de hilos para lanzar 8 requests simultáneos.
2. **Callable con lambda:** Cada cliente es un `Callable<String>` que abre un socket, envía el request y lee la respuesta.
3. **`Future.get()` bloqueante:** Recolecta todas las respuestas cuando estén listas.
4. **Demostración:** El servidor con pool de 4 hilos procesa máximo 4 imágenes simultáneamente; las otras 4 se encolan.

---

### 9.4 Temas cubiertos

| Tema | Aplicación |
|------|-----------|
| **Callable/Future** | `ImageProcessorTask` implementa `Callable<Result>` |
| **ExecutorService** | Pool fijo de 4 hilos |
| **Future.get(timeout)** | Timeout de 10s para evitar bloqueos eternos |
| **HTTP básico** | Método GET, headers, códigos de estado |
| **Patrón async-response** | `/process` inicia, `/result` consulta |
| **ConcurrentHashMap** | Cache thread-safe de futures |

---

## 10. Caso 7 - Microservicio Financiero con API Gateway

### 10.1 Descripción

Arquitectura completa de microservicios financieros:
- **StockService** → cotizaciones (gRPC).
- **NewsService** → noticias financieras (gRPC).
- **FinancialGateway** → API Gateway que centraliza el acceso.
- **FinancialClient** → cliente concurrente que consulta a través del Gateway.

### 10.1.1 Scaffolding del Caso

```
edu/eci/arsw/repaso/caso7_gateway_financiero/
│
├── proto/                           # Capa de contratos (IDL)
│   ├── stock.proto                  #   Contrato gRPC: GetStock(StockRequest)→StockResponse
│   └── news.proto                   #   Contrato gRPC: GetNews(NewsRequest)→NewsResponse
│
├── microservice/                    # Capa de microservicios backend
│   ├── stock/
│   │   └── StockServiceServer.java  #     Microservicio gRPC :50061
│   └── news/
│       └── NewsServiceServer.java   #     Microservicio gRPC :50062
│
├── gateway/                         # Capa de entrada centralizada
│   └── FinancialGateway.java        #     API Gateway HTTP :8080
│
└── client/                          # Capa de cliente
    └── FinancialClient.java         #     Cliente concurrente con pool de hilos
```

**Arquitectura por capas:**
| Capa | Responsabilidad | Puerto/Protocolo |
|------|----------------|------------------|
| `proto` | Definición de contratos gRPC | `.proto` → Protobuf (binario) |
| `microservice` | Lógica de negocio distribuida | `:50061` (gRPC), `:50062` (gRPC) |
| `gateway` | Punto de entrada único y enrutamiento | `:8080` (HTTP/1.1) |
| `client` | Consumidor del sistema | Puerto efímero (TCP) |

**Patrón:** Microservicios + API Gateway + gRPC (internos) + HTTP (externo).

### 10.2 Arquitectura

```mermaid
graph TD
    subgraph "Cliente"
        FC[FinancialClient<br/>Concurrente]
    end

    subgraph "API Gateway"
        FG[FinancialGateway<br/>Puerto: 8080]
    end

    subgraph "Microservicios"
        SS["StockService<br/>Puerto: 50061<br/>(gRPC)"]
        NS["NewsService<br/>Puerto: 50062<br/>(gRPC)"]
    end

    subgraph "API Externa"
        AV[Alpha Vantage API]
    end

    FC -->|"HTTP GET<br/>/stock/AAPL"| FG
    FC -->|"HTTP GET<br/>/news/AAPL"| FG
    FG -->|"gRPC<br/>GetStock"| SS
    FG -->|"gRPC<br/>GetNews"| NS
    SS -->|"HTTP"| AV

    style FG fill:#bff,stroke:#333
    style SS fill:#ffb,stroke:#333
    style NS fill:#ffb,stroke:#333
```

```mermaid
classDiagram
    class FinancialGateway {
        -ServerSocket server
        -StockServiceClient stockClient
        -NewsServiceClient newsClient
        -ExecutorService pool
        +main(args)
    }

    class FinancialClient {
        +main(args)
    }

    FinancialClient --> FinancialGateway : HTTP
```

### 10.2.2 Diagrama de Componentes

```mermaid
flowchart TB
    subgraph CLIENTE["Capa Cliente"]
        FC["«component»<br/>FinancialClient<br/>Pool de 4 hilos<br/>TCP efímero"]
    end

    subgraph GATEWAY["API Gateway"]
        FG["«component»<br/>FinancialGateway<br/>HTTP TCP:8080"]
        FG_POOL["«component»<br/>ExecutorService(8)<br/>(1 hilo por request)"]
    end

    subgraph MS["Microservicios Backend"]
        SS["«component»<br/>StockService<br/>gRPC :50061"]
        NS["«component»<br/>NewsService<br/>gRPC :50062"]
    end

    subgraph EXTERNA["API Externa"]
        AV["«component»<br/>Alpha Vantage API<br/>HTTPS :443"]
    end

    subgraph CANALES["Canales de Comunicación"]
        CH1["«connector»<br/>HTTP/1.1 → Gateway"]
        CH2["«connector»<br/>gRPC (HTTP/2) → Microservicio"]
        CH3["«connector»<br/>HTTP/1.1 REST → Alpha Vantage"]
    end

    FC -->|"GET /stock/AAPL<br/>GET /news/GOOGL"| CH1
    CH1 -->|":8080"| FG
    FG --> FG_POOL
    FG -->|"Stub gRPC<br/>GetStock()"| CH2
    FG -->|"Stub gRPC<br/>GetNews()"| CH2
    CH2 -->|":50061"| SS
    CH2 -->|":50062"| NS
    SS -->|"HTTP GET<br/>query?function=..."| CH3
    CH3 --> AV

    style FC fill:#aaf,stroke:#333,stroke-width:2px
    style FG fill:#bff,stroke:#333,stroke-width:2px
    style FG_POOL fill:#bff,stroke:#333,stroke-width:2px
    style SS fill:#ffb,stroke:#333,stroke-width:2px
    style NS fill:#ffb,stroke:#333,stroke-width:2px
    style AV fill:#fbb,stroke:#333,stroke-width:2px
```

### 10.3 Implementación

#### StockService.java — Microservicio de cotizaciones (gRPC)

```protobuf
// stock.proto
syntax = "proto3";
option java_package = "edu.eci.arsw.repaso.caso7_gateway_financiero.stock";

service StockService {
  rpc GetStock (StockRequest) returns (StockResponse);
}

message StockRequest {
  string symbol = 1;
  string interval = 2; // DAILY, WEEKLY, MONTHLY
}

message StockResponse {
  string symbol = 1;
  repeated StockEntry entries = 2;
  bool found = 3;
}

message StockEntry {
  string date = 1;
  double open = 2;
  double high = 3;
  double low = 4;
  double close = 5;
  long volume = 6;
}
```

```java
// StockServiceServer.java
package edu.eci.arsw.repaso.caso7_gateway_financiero.microservice.stock;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;
import edu.eci.arsw.repaso.caso7_gateway_financiero.microservice.stock.*;
import java.util.List;

public class StockServiceServer {
    public static void main(String[] args) throws Exception {
        Server server = ServerBuilder.forPort(50061)
                .addService(new StockServiceImpl())
                .build()
                .start();
        System.out.println("StockService gRPC en puerto 50061");
        server.awaitTermination();
    }

    static class StockServiceImpl extends StockServiceGrpc.StockServiceImplBase {
        private AlphaVantageClient alphaClient = new AlphaVantageClient();

        @Override
        public void getStock(StockRequest request,
                             StreamObserver<StockResponse> responseObserver) {
            try {
                List<StockData> data = alphaClient.fetchDaily(request.getSymbol());
                StockResponse.Builder builder = StockResponse.newBuilder()
                        .setSymbol(request.getSymbol())
                        .setFound(!data.isEmpty());

                for (StockData sd : data) {
                    builder.addEntries(StockEntry.newBuilder()
                            .setDate(sd.getDate())
                            .setOpen(sd.getOpen())
                            .setHigh(sd.getHigh())
                            .setLow(sd.getLow())
                            .setClose(sd.getClose())
                            .setVolume(sd.getVolume()));
                }

                responseObserver.onNext(builder.build());
                responseObserver.onCompleted();
            } catch (Exception e) {
                responseObserver.onError(e);
            }
        }
    }
}
```

---

#### NewsService.java — Microservicio de noticias

```protobuf
// news.proto
syntax = "proto3";
option java_package = "edu.eci.arsw.repaso.caso7_gateway_financiero.news";

service NewsService {
  rpc GetNews (NewsRequest) returns (NewsResponse);
}

message NewsRequest {
  string symbol = 1;
}

message NewsResponse {
  string symbol = 1;
  repeated NewsItem items = 2;
}

message NewsItem {
  string title = 1;
  string summary = 2;
  string date = 3;
}
```

```java
// NewsServiceServer.java
package edu.eci.arsw.repaso.caso7_gateway_financiero.microservice.news;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;
import edu.eci.arsw.repaso.caso7_gateway_financiero.microservice.news.*;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

public class NewsServiceServer {
    public static void main(String[] args) throws Exception {
        Server server = ServerBuilder.forPort(50062)
                .addService(new NewsServiceImpl())
                .build()
                .start();
        System.out.println("NewsService gRPC en puerto 50062");
        server.awaitTermination();
    }

    static class NewsServiceImpl extends NewsServiceGrpc.NewsServiceImplBase {
        // CopyOnWriteArrayList es thread-safe para iteraciones frecuentes
        private final List<NewsItem> noticias = new CopyOnWriteArrayList<>();

        public NewsServiceImpl() {
            noticias.add(NewsItem.newBuilder()
                    .setTitle("AAPL reaches all-time high")
                    .setSummary("Apple stock hits $200 amid strong earnings")
                    .setDate("2026-06-15").build());
            noticias.add(NewsItem.newBuilder()
                    .setTitle("GOOGL announces new AI chip")
                    .setSummary("Google's new Tensor chip promises 10x performance")
                    .setDate("2026-06-14").build());
        }

        @Override
        public void getNews(NewsRequest request,
                            StreamObserver<NewsResponse> responseObserver) {
            NewsResponse.Builder builder = NewsResponse.newBuilder()
                    .setSymbol(request.getSymbol());

            // Filtra noticias relevantes al símbolo
            for (NewsItem item : noticias) {
                if (item.getTitle().toUpperCase().contains(request.getSymbol().toUpperCase())) {
                    builder.addItems(item);
                }
            }

            responseObserver.onNext(builder.build());
            responseObserver.onCompleted();
        }
    }
}
```

**Explicación paso a paso:**
1. **CopyOnWriteArrayList:** Lista thread-safe donde las modificaciones crean una copia subyacente nueva. Ideal para listas con muchas más lecturas que escrituras (como noticias).
2. **gRPC:** Contrato definido en `.proto`, implementación generada. `StreamObserver` maneja la respuesta asíncrona.
3. Cada microservicio corre en su propio proceso y puerto.

---

#### FinancialGateway.java — API Gateway

```java
package edu.eci.arsw.repaso.caso7_gateway_financiero.gateway;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;

import java.io.*;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.*;

public class FinancialGateway {
    private static final int PUERTO_GATEWAY = 8080;
    private final ExecutorService pool = Executors.newFixedThreadPool(8);

    // Canales gRPC a microservicios
    private final ManagedChannel stockChannel;
    private final ManagedChannel newsChannel;
    private final StockServiceGrpc.StockServiceBlockingStub stockStub;
    private final NewsServiceGrpc.NewsServiceBlockingStub newsStub;

    public FinancialGateway() {
        stockChannel = ManagedChannelBuilder.forAddress("localhost", 50061)
                .usePlaintext().build();
        newsChannel = ManagedChannelBuilder.forAddress("localhost", 50062)
                .usePlaintext().build();
        stockStub = StockServiceGrpc.newBlockingStub(stockChannel);
        newsStub = NewsServiceGrpc.newBlockingStub(newsChannel);
    }

    public void iniciar() throws IOException {
        try (ServerSocket serverSocket = new ServerSocket(PUERTO_GATEWAY)) {
            System.out.println("FinancialGateway HTTP en puerto " + PUERTO_GATEWAY);
            while (true) {
                Socket client = serverSocket.accept();
                pool.submit(() -> handleClient(client));
            }
        }
    }

    private void handleClient(Socket client) {
        try (BufferedReader in = new BufferedReader(new InputStreamReader(client.getInputStream()));
             PrintWriter out = new PrintWriter(client.getOutputStream(), true)) {
            String requestLine = in.readLine();
            if (requestLine == null) return;

            String[] parts = requestLine.split(" ");
            String path = parts[1];

            if (path.startsWith("/stock/")) {
                String symbol = path.substring("/stock/".length());
                handleStockRequest(symbol, out);
            } else if (path.startsWith("/news/")) {
                String symbol = path.substring("/news/".length());
                handleNewsRequest(symbol, out);
            } else {
                sendHttpResponse(out, 404, "text/plain", "Not Found");
            }
        } catch (Exception e) {
            System.err.println("Gateway error: " + e.getMessage());
        } finally {
            try { client.close(); } catch (Exception ignored) {}
        }
    }

    private void handleStockRequest(String symbol, PrintWriter out) {
        try {
            StockRequest request = StockRequest.newBuilder()
                    .setSymbol(symbol).setInterval("DAILY").build();
            StockResponse response = stockStub.getStock(request);
            // Construir respuesta HTML/JSON
            StringBuilder html = new StringBuilder();
            html.append("<html><body><h2>Stock: ").append(symbol).append("</h2><ul>");
            for (int i = 0; i < Math.min(5, response.getEntriesCount()); i++) {
                StockEntry e = response.getEntries(i);
                html.append("<li>").append(e.getDate())
                    .append(" - Open: $").append(e.getOpen())
                    .append(" Close: $").append(e.getClose())
                    .append(" Vol: ").append(e.getVolume())
                    .append("</li>");
            }
            html.append("</ul></body></html>");
            sendHttpResponse(out, 200, "text/html", html.toString());
        } catch (Exception e) {
            sendHttpResponse(out, 500, "text/plain", "Error: " + e.getMessage());
        }
    }

    private void handleNewsRequest(String symbol, PrintWriter out) {
        try {
            NewsRequest request = NewsRequest.newBuilder().setSymbol(symbol).build();
            NewsResponse response = newsStub.getNews(request);
            StringBuilder html = new StringBuilder();
            html.append("<html><body><h2>Noticias: ").append(symbol).append("</h2><ul>");
            for (NewsItem item : response.getItemsList()) {
                html.append("<li><strong>").append(item.getTitle())
                    .append("</strong><br/>").append(item.getSummary())
                    .append("<br/><small>").append(item.getDate())
                    .append("</small></li>");
            }
            html.append("</ul></body></html>");
            sendHttpResponse(out, 200, "text/html", html.toString());
        } catch (Exception e) {
            sendHttpResponse(out, 500, "text/plain", "Error: " + e.getMessage());
        }
    }

    private void sendHttpResponse(PrintWriter out, int statusCode, String contentType, String body) {
        String status = statusCode == 200 ? "200 OK" : statusCode == 404 ? "404 Not Found" : "500 Internal Server Error";
        out.println("HTTP/1.1 " + status);
        out.println("Content-Type: " + contentType);
        out.println("Content-Length: " + body.getBytes().length);
        out.println("Connection: close");
        out.println();
        out.println(body);
    }

    public void shutdown() {
        pool.shutdown();
        stockChannel.shutdown();
        newsChannel.shutdown();
    }

    public static void main(String[] args) throws IOException {
        new FinancialGateway().iniciar();
    }
}
```

---

#### FinancialClient.java — Cliente concurrente

```java
package edu.eci.arsw.repaso.caso7_gateway_financiero.client;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;

public class FinancialClient {
    public static void main(String[] args) throws Exception {
        ExecutorService clientPool = Executors.newFixedThreadPool(4);
        List<Future<String>> responses = new ArrayList<>();
        String gatewayHost = "127.0.0.1";
        int gatewayPort = 8080;

        // Consultas concurrentes a través del Gateway
        String[] symbols = {"AAPL", "GOOGL", "MSFT", "AMZN"};
        for (String symbol : symbols) {
            responses.add(clientPool.submit(() -> {
                try (Socket s = new Socket(gatewayHost, gatewayPort);
                     PrintWriter out = new PrintWriter(s.getOutputStream(), true);
                     BufferedReader in = new BufferedReader(new InputStreamReader(s.getInputStream()))) {
                    // Consulta de stock + noticias
                    out.println("GET /stock/" + symbol + " HTTP/1.1");
                    out.println("Host: " + gatewayHost);
                    out.println();
                    StringBuilder response = new StringBuilder();
                    String line;
                    while ((line = in.readLine()) != null) {
                        response.append(line).append("\n");
                    }
                    return "=== " + symbol + " ===\n" + response.toString();
                }
            }));
        }

        for (Future<String> f : responses) {
            System.out.println(f.get());
        }

        clientPool.shutdown();
    }
}
```

---

### 10.4 Temas cubiertos

| Tema | Aplicación |
|------|-----------|
| **Microservicios** | StockService y NewsService en puertos separados |
| **API Gateway** | FinancialGateway centraliza acceso |
| **gRPC** | Comunicación entre Gateway y microservicios |
| **HTTP (cliente)** | FinancialClient consulta via HTTP |
| **Pool de hilos** | Gateway atiende requests con pool |
| **Concurrencia** | Cliente lanza 4 consultas en paralelo |
| **Comunicación UDP vs TCP** | Gateway usa TCP (HTTP); microservicios usan gRPC (HTTP/2) |

---

## 11. Caso 8 - Chat RMI con Callbacks Remotos

### 11.1 Descripción

Sistema de chat distribuido usando **Java RMI (Remote Method Invocation)**:
- Los clientes se conectan a un servidor central de salas.
- Cada cliente implementa una **interfaz remota callback** para recibir mensajes.
- El servidor mantiene la lista de clientes conectados y difunde los mensajes.
- Uso de `UnicastRemoteObject`, `LocateRegistry` y `Remote` interfaces.
- Demuestra **RMI Callbacks**, **reflexión** (el stub se invoca dinámicamente) y **concurrencia** (el servidor maneja múltiples clientes con un pool de hilos).

### 11.1.1 Scaffolding del Caso

```
edu/eci/arsw/repaso/caso8_rmi_chat/
│
├── model/                           # Capa de datos
│   └── ChatMessage.java             #   Mensaje serializable (viaja por RMI)
│
├── remote/                          # Capa de interfaces RMI
│   ├── ChatUser.java                #   Interfaz remota callback (recibirMensaje)
│   └── ChatRoom.java                #   Interfaz remota servicio (join, send, leave)
│
├── server/                          # Capa de servidor RMI
│   ├── ChatRoomImpl.java            #   Implementación remota (UnicastRemoteObject)
│   └── ChatServer.java              #   Publicación en Registry :23000
│
└── client/                          # Capa de cliente
    └── ChatClient.java              #   Cliente con callback exportado (CallbackImpl)
```

**Arquitectura por capas:**
| Capa | Responsabilidad | Tecnología |
|------|----------------|------------|
| `model` | Datos que viajan por RMI | `Serializable` |
| `remote` | Contratos remotos (interfaces) | `extends Remote`, `throws RemoteException` |
| `server` | Implementación y publicación | `UnicastRemoteObject`, `LocateRegistry`, `:23000` |
| `client` | Consumidor con callback | `UnicastRemoteObject` (cliente), `Proxy` dinámico |

**Patrón:** RMI con Callbacks (bidireccional) + Registry + Stubs generados por reflexión.

### 11.2 Arquitectura

#### 11.2.1 Diagrama de Secuencia

```mermaid
sequenceDiagram
    participant C1 as Cliente Alice
    participant SRV as ChatServer(Registry:23000)
    participant C2 as Cliente Bob

    C1->>SRV: join("Alice", callbackStub)
    SRV->>SRV: Registra callback<br/>en CopyOnWriteArrayList
    SRV-->>C1: OK: Bienvenido Alice

    C2->>SRV: join("Bob", callbackStub)
    SRV-->>C2: OK: Bienvenido Bob

    C1->>SRV: sendMessage("Bob", "Hola!")
    SRV->>C1: callback.recibirMensaje("Hola!")  ← RMI Callback
    SRV->>C2: callback.recibirMensaje("Hola!")

    C2->>SRV: leave("Bob")
    SRV->>SRV: Remove callback de lista
```

#### 11.2.2 Diagrama de Componentes

```mermaid
flowchart TB
    subgraph CLIENTES["Clientes RMI"]
        ALICE["«component»<br/>ChatClient (Alice)<br/>RMI Callback Stub<br/>Puerto efímero"]
        BOB["«component»<br/>ChatClient (Bob)<br/>RMI Callback Stub<br/>Puerto efímero"]
    end

    subgraph SERVER["Servidor RMI"]
        SRV["«component»<br/>ChatServer<br/>RMI Registry:23000"]
        ROOM["«component»<br/>ChatRoomImpl<br/>UnicastRemoteObject"]
        CLIENTS["«component»<br/>CopyOnWriteArrayList&lt;ChatUser&gt;<br/>(clientes conectados)"]
    end

    subgraph INTERFACES["Interfaces Remotas"]
        CHATROOM["«remote interface»<br/>ChatRoom<br/>+ join(nombre, callback)<br/>+ sendMessage(dest, msg)<br/>+ leave(nombre)"]
        CHATUSER["«remote interface»<br/>ChatUser<br/>+ recibirMensaje(msg)<br/>(callback remoto)"]
    end

    subgraph TRANSPORTE["Protocolo"]
        JRMP["JRMP<br/>(Java Remote Method Protocol)<br/>TCP puerto dinámico"]
    end

    ALICE -->|"lookup('chatRoom')"| CHATROOM
    BOB -->|"lookup('chatRoom')"| CHATROOM
    CHATROOM -->|"Registry :23000"| SRV
    SRV --> ROOM
    ROOM --> CLIENTS
    ALICE -.->|"callback.recibirMensaje()"| CHATUSER
    BOB -.->|"callback.recibirMensaje()"| CHATUSER
    ROOM -.->|"recibirMensaje() → clientes"| CHATUSER

    style ALICE fill:#aaf,stroke:#333,stroke-width:2px
    style BOB fill:#aaf,stroke:#333,stroke-width:2px
    style SRV fill:#dfd,stroke:#333,stroke-width:2px
    style ROOM fill:#dfd,stroke:#333,stroke-width:2px
    style CLIENTS fill:#fda,stroke:#333,stroke-dasharray:5 5
    style CHATROOM fill:#f9f,stroke:#333,stroke-width:2px
    style CHATUSER fill:#f9f,stroke:#333,stroke-width:2px
```

#### 11.2.3 Diagrama de Clases

```mermaid
classDiagram
    class ChatUser {
        <<interface>>
        +recibirMensaje(remitente, mensaje)
    }

    class ChatMessage {
        +String remitente
        +String contenido
        +long timestamp
        +toString()
    }

    class ChatRoom {
        <<interface>>
        +join(nombre, callback): String
        +sendMessage(destinatario, mensaje): String
        +leave(nombre): String
    }

    class ChatRoomImpl {
        -List~ChatUser~ clientes
        -Map~String, ChatUser~ usuarios
        +join(nombre, callback)
        +sendMessage(destinatario, mensaje)
        +leave(nombre)
    }

    class ChatServer {
        +main(args)
    }

    class ChatClient {
        -ChatUser callback
        -String nombre
        +main(args)
    }

    ChatRoomImpl ..|> ChatRoom
    ChatRoomImpl --> ChatUser : invoca callback
    ChatClient ..|> ChatUser : exporta callback
    ChatClient --> ChatRoom : consume
    ChatServer --> ChatRoomImpl
```

### 11.3 Implementación

#### ChatUser.java — Interfaz remota del callback

```java
package edu.eci.arsw.repaso.caso8_rmi_chat.remote;

import java.rmi.Remote;
import java.rmi.RemoteException;

public interface ChatUser extends Remote {
    /**
     * Método callback: el servidor invoca este método
     * para enviar un mensaje al cliente.
     */
    void recibirMensaje(String remitente, String mensaje) throws RemoteException;
}
```

**Explicación paso a paso:**
1. Extiende `Remote` — requisito de RMI para que el objeto pueda ser invocado remotamente.
2. Todos los métodos deben lanzar `RemoteException` (fallos de red).
3. Este es el **callback**: el servidor tendrá una referencia remota a este objeto y lo invocará para notificar mensajes.

---

#### ChatMessage.java — Objeto serializable

```java
package edu.eci.arsw.repaso.caso8_rmi_chat.model;

import java.io.Serializable;

public class ChatMessage implements Serializable {
    private final String remitente;
    private final String contenido;
    private final long timestamp;

    public ChatMessage(String remitente, String contenido) {
        this.remitente = remitente;
        this.contenido = contenido;
        this.timestamp = System.currentTimeMillis();
    }

    public String getRemitente() { return remitente; }
    public String getContenido() { return contenido; }

    @Override
    public String toString() {
        return "[" + remitente + "]: " + contenido;
    }
}
```

**Explicación paso a paso:**
1. Implementa `Serializable` — necesario para que los objetos viajen por RMI (se serializan y deserializan en el otro lado).
2. Inmutable (campos `final`).
3. `timestamp` permite ordenar mensajes en el cliente.

---

#### ChatRoom.java — Interfaz remota del servidor

```java
package edu.eci.arsw.repaso.caso8_rmi_chat.remote;

import java.rmi.Remote;
import java.rmi.RemoteException;

public interface ChatRoom extends Remote {
    String join(String nombre, ChatUser callback) throws RemoteException;
    String sendMessage(String destinatario, String mensaje) throws RemoteException;
    String leave(String nombre) throws RemoteException;
}
```

**Explicación paso a paso:**
1. Interfaz que expone las operaciones del servidor de chat.
2. `join()`: registra un usuario con su **callback** para recibir mensajes.
3. `sendMessage()`: envía un mensaje a un destinatario específico.
4. `leave()`: desconecta al usuario.

---

#### ChatRoomImpl.java — Implementación del servidor

```java
package edu.eci.arsw.repaso.caso8_rmi_chat.server;

import java.rmi.RemoteException;
import java.rmi.server.UnicastRemoteObject;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import edu.eci.arsw.repaso.caso8_rmi_chat.remote.ChatRoom;
import edu.eci.arsw.repaso.caso8_rmi_chat.remote.ChatUser;

public class ChatRoomImpl extends UnicastRemoteObject implements ChatRoom {
    private final Map<String, ChatUser> usuarios = new ConcurrentHashMap<>();

    protected ChatRoomImpl() throws RemoteException {
        super(); // Exporta el objeto remoto automáticamente
    }

    @Override
    public String join(String nombre, ChatUser callback) throws RemoteException {
        usuarios.put(nombre, callback);
        System.out.println("[SERVER] " + nombre + " se ha conectado.");
        System.out.println("[SERVER] Usuarios activos: " + usuarios.size());
        return "OK: Bienvenido " + nombre + ". Usuarios conectados: " + usuarios.size();
    }

    @Override
    public String sendMessage(String destinatario, String mensaje) throws RemoteException {
        ChatUser callback = usuarios.get(destinatario);
        if (callback == null) {
            return "ERROR: Usuario '" + destinatario + "' no encontrado.";
        }
        // Invocación remota al callback del destinatario
        // Esto es una llamada RMI desde el servidor al cliente
        callback.recibirMensaje("Servidor", mensaje);
        return "OK: Mensaje enviado a " + destinatario;
    }

    @Override
    public String leave(String nombre) throws RemoteException {
        usuarios.remove(nombre);
        System.out.println("[SERVER] " + nombre + " se ha desconectado.");
        return "OK: Adiós " + nombre;
    }
}
```

**Explicación paso a paso:**
1. `extends UnicastRemoteObject`: Convierte esta clase en un objeto remoto RMI. El constructor `exporta` el objeto al RMI runtime.
2. `ConcurrentHashMap`: Mapa thread-safe que asocia nombres de usuario con sus callbacks.
3. `sendMessage()`: Busca el callback del destinatario e invoca `recibirMensaje()` **remotamente** en el cliente.
4. **RMI Callback:** El servidor tiene una referencia al stub del cliente y lo invoca — la comunicación fluye en ambas direcciones.

---

#### ChatServer.java — Publica el servicio

```java
package edu.eci.arsw.repaso.caso8_rmi_chat.server;

import java.rmi.registry.LocateRegistry;
import java.rmi.registry.Registry;

public class ChatServer {
    public static void main(String[] args) throws Exception {
        // Crear el registro RMI en el puerto 23000
        Registry registry = LocateRegistry.createRegistry(23000);

        // Crear instancia del servicio
        ChatRoom chatRoom = new ChatRoomImpl();

        // Publicar bajo el nombre "chatRoom"
        registry.rebind("chatRoom", chatRoom);

        System.out.println("=== Servidor de Chat RMI ===");
        System.out.println("Registro RMI en puerto 23000");
        System.out.println("Servicio publicado como 'chatRoom'");
        System.out.println("Esperando clientes...\n");
    }
}
```

**Explicación paso a paso:**
1. `LocateRegistry.createRegistry(23000)`: Inicia el registro RMI en el puerto 23000. El registro es como un DNS local que asocia nombres a objetos remotos.
2. `registry.rebind("chatRoom", chatRoom)`: Publica el objeto remoto bajo el nombre "chatRoom".
3. Los clientes buscarán `"chatRoom"` en el registro para obtener el stub.

---

#### ChatClient.java — Cliente con callback

```java
package edu.eci.arsw.repaso.caso8_rmi_chat.client;

import java.rmi.RemoteException;
import java.rmi.server.UnicastRemoteObject;
import java.rmi.registry.LocateRegistry;
import java.rmi.registry.Registry;
import java.util.Scanner;
import edu.eci.arsw.repaso.caso8_rmi_chat.remote.ChatRoom;
import edu.eci.arsw.repaso.caso8_rmi_chat.remote.ChatUser;

public class ChatClient {
    private String nombre;

    // Implementación del callback local
    private class CallbackImpl extends UnicastRemoteObject implements ChatUser {
        protected CallbackImpl() throws RemoteException {
            super();
        }

        @Override
        public void recibirMensaje(String remitente, String mensaje) throws RemoteException {
            System.out.println("\n[" + remitente + "]: " + mensaje);
            System.out.print("> ");
            System.out.flush();
        }
    }

    public ChatClient(String nombre, String host, int puerto) throws Exception {
        this.nombre = nombre;

        // Obtener el registro remoto
        Registry registry = LocateRegistry.getRegistry(host, puerto);

        // Buscar el servicio
        ChatRoom chatRoom = (ChatRoom) registry.lookup("chatRoom");

        // Crear y exportar el callback
        ChatUser callback = new CallbackImpl();
        System.out.println("Callback exportado en puerto: "
                + UnicastRemoteObject.getPort(callback));

        // Unirse al chat
        String respuesta = chatRoom.join(nombre, callback);
        System.out.println(respuesta);

        // Bucle de envío de mensajes
        try (Scanner scanner = new Scanner(System.in)) {
            System.out.println("\nEscribe 'msg:<destino>:<texto>' o '/exit':");
            System.out.print("> ");

            while (scanner.hasNextLine()) {
                String input = scanner.nextLine().trim();
                if ("/exit".equalsIgnoreCase(input)) {
                    chatRoom.leave(nombre);
                    break;
                }

                if (input.startsWith("msg:")) {
                    String[] parts = input.split(":", 3);
                    if (parts.length == 3) {
                        String destino = parts[1];
                        String texto = parts[2];
                        String response = chatRoom.sendMessage(destino, texto);
                        System.out.println(response);
                    }
                } else {
                    System.out.println("Usa: msg:<destino>:<texto>");
                }
                System.out.print("> ");
            }
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 1) {
            System.out.println("Uso: ChatClient <nombre> [host] [puerto]");
            return;
        }
        String nombre = args[0];
        String host = args.length > 1 ? args[1] : "127.0.0.1";
        int puerto = args.length > 2 ? Integer.parseInt(args[2]) : 23000;
        new ChatClient(nombre, host, puerto);
    }
}
```

**Explicación paso a paso:**
1. **Callback exportado:** `CallbackImpl extends UnicastRemoteObject` exporta el callback al RMI runtime. El servidor tiene un stub a este objeto.
2. `LocateRegistry.getRegistry(host, puerto)`: Obtiene el **stub** del registro remoto.
3. `registry.lookup("chatRoom")`: Obtiene el **stub** del servicio remoto. Con el stub, el cliente puede invocar métodos remotos como si fueran locales.
4. `chatRoom.join(nombre, callback)`: Envía el callback al servidor para que pueda invocarlo cuando lleguen mensajes.
5. **Reflexión internamente:** RMI usa `java.lang.reflect.Proxy` para crear los stubs dinámicamente. Cuando el cliente llama `registry.lookup()`, RMI genera un proxy que implementa la interfaz remota y redirige las llamadas al servidor.

---

### 11.4 Temas cubiertos

| Tema | Aplicación |
|------|-----------|
| **RMI (Remote Method Invocation)** | `UnicastRemoteObject`, `Registry`, `lookup` |
| **Interfaces remotas** | `ChatRoom` y `ChatUser` extienden `Remote` |
| **Callbacks RMI** | Servidor invoca `recibirMensaje()` en el cliente |
| **Serialización** | `ChatMessage` implements `Serializable` |
| **Reflexión** | RMI usa `Proxy` dinámico para stubs |
| **ConcurrentHashMap** | Almacén thread-safe de usuarios conectados |
| **Comparativa RMI vs gRPC** | RMI es Java-only, gRPC es lenguaje-neutral |

---

## 12. Caso 9 - Spring Boot REST API con Procesamiento Asincrono

### 12.1 Descripción

API REST con **Spring Boot** que:
- Expone endpoints REST para tareas de procesamiento pesado (simulado).
- Usa `@Async` con `CompletableFuture` para ejecución asíncrona.
- Pool de hilos configurable.
- Cliente concurrente que lanza múltiples peticiones.
- Demuestra **Spring Boot**, **@RestController**, **@Service**, **@Async**, **CompletableFuture**, y bean configuration.

### 12.1.1 Scaffolding del Caso

```
edu/eci/arsw/repaso/caso9_spring_async/
│
├── pom.xml                              # Build: Spring Boot Starter Web + Maven plugin
│
├── app/                                 # Capa de aplicación
│   └── AsyncApplication.java            #   @SpringBootApplication + @EnableAsync
│
├── config/                              # Capa de configuración
│   └── AsyncConfig.java                 #   @Configuration → ThreadPoolTaskExecutor
│
├── controller/                          # Capa de presentación REST
│   └── TaskController.java              #   @RestController (POST/GET /api/tasks)
│
├── service/                             # Capa de negocio
│   ├── TaskService.java                 #   @Service + @Async + CompletableFuture
│   └── model/
│       └── TaskResult.java              #   POJO (Jackson serializable)
│
└── client/                              # Capa de cliente externo
    └── AsyncRestClient.java             #   Cliente con HttpClient + CompletableFuture
```

**Arquitectura por capas:**
| Capa | Responsabilidad | Tecnología/Anotación |
|------|----------------|---------------------|
| `app` | Bootstrap de la aplicación | `@SpringBootApplication` |
| `config` | Configuración del pool de hilos | `@Configuration`, `ThreadPoolTaskExecutor` |
| `controller` | Endpoints REST | `@RestController`, `@RequestMapping` |
| `service` | Lógica de negocio asíncrona | `@Service`, `@Async`, `CompletableFuture` |
| `service/model` | Objetos de transferencia (DTO) | POJO + Jackson |
| `client` | Consumidor del API | `java.net.http.HttpClient` |

**Patrón:** Spring Boot REST + @Async + CompletableFuture + Pool de hilos configurable.

### 12.2 Arquitectura

#### 12.2.1 Diagrama de Componentes

```mermaid
flowchart TB
    subgraph CLIENTE["Capa Cliente"]
        RC["«component»<br/>AsyncRestClient<br/>Apache HttpClient / RestTemplate"]
    end

    subgraph SPRING["Spring Boot Application :8080"]
        CTRL["«component»<br/>TaskController<br/>@RestController"]
        SVC["«component»<br/>TaskService<br/>@Service + @Async"]
        CONF["«component»<br/>AsyncConfig<br/>@EnableAsync<br/>ThreadPoolTaskExecutor(4)"]
    end

    subgraph INTERNOS["Modelo"]
        RESULT["«POJO»<br/>TaskResult<br/>id, status, data"]
        POOL["«component»<br/>ThreadPoolTaskExecutor<br/>Core: 4, Max: 8"]
    end

    subgraph REST["Endpoints REST"]
        POST_TASK["POST /api/tasks<br/>→ 202 Accepted<br/>Location: /api/tasks/{id}"]
        GET_TASK["GET /api/tasks/{id}<br/>→ 200 Ok / 404 Not Found"]
    end

    RC -->|"POST /api/tasks"| REST
    REST --> CTRL
    CTRL -->|"llama"| SVC
    SVC -->|"@Async<br/>CompletableFuture"| POOL
    SVC --> RESULT
    RC -->|"GET /api/tasks/{id}"| CTRL
    CTRL -->|"consulta"| RESULT

    style RC fill:#aaf,stroke:#333,stroke-width:2px
    style CTRL fill:#dfd,stroke:#333,stroke-width:2px
    style SVC fill:#dfd,stroke:#333,stroke-width:2px
    style CONF fill:#fda,stroke:#333,stroke-dasharray:5 5
    style RESULT fill:#ddd,stroke:#333
    style POOL fill:#bfb,stroke:#333,stroke-width:2px
```

#### 12.2.2 Diagrama de Clases

```mermaid
classDiagram
    class AsyncApplication {
        +main(args)
    }

    class AsyncConfig {
        +taskExecutor(): Executor
    }

    class TaskController {
        -TaskService service
        -Map~String, TaskResult~ results
        +createTask(request): ResponseEntity
        +getTask(id): ResponseEntity
    }

    class TaskService {
        +processTask(id, data): CompletableFuture~TaskResult~
    }

    class TaskResult {
        +String id
        +String status
        +String data
        +long processingTime
    }

    AsyncApplication --> AsyncConfig : @EnableAsync
    TaskController --> TaskService
    TaskService --> TaskResult
    AsyncConfig --> "ThreadPoolTaskExecutor"
```

### 12.3 Implementación

#### pom.xml (dependencias Spring Boot)

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0
         https://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>
    <parent>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-parent</artifactId>
        <version>3.2.5</version>
    </parent>
    <groupId>edu.eci.arsw</groupId>
    <artifactId>caso9-spring-async</artifactId>
    <version>1.0-SNAPSHOT</version>
    <properties>
        <java.version>21</java.version>
    </properties>
    <dependencies>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-web</artifactId>
        </dependency>
    </dependencies>
    <build>
        <plugins>
            <plugin>
                <groupId>org.springframework.boot</groupId>
                <artifactId>spring-boot-maven-plugin</artifactId>
            </plugin>
        </plugins>
    </build>
</project>
```

**Explicación paso a paso:**
1. `spring-boot-starter-parent` proporciona gestión de dependencias preconfigurada.
2. `spring-boot-starter-web` incluye Tomcat embebido, Jackson, y anotaciones REST.
3. `spring-boot-maven-plugin` empaqueta en un JAR ejecutable.

---

#### AsyncApplication.java — Punto de entrada

```java
package edu.eci.arsw.repaso.caso9_spring_async.app;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableAsync;

@SpringBootApplication
@EnableAsync
public class AsyncApplication {
    public static void main(String[] args) {
        SpringApplication.run(AsyncApplication.class, args);
    }
}
```

**Explicación paso a paso:**
1. `@SpringBootApplication` = `@Configuration` + `@EnableAutoConfiguration` + `@ComponentScan`.
2. `@EnableAsync` activa el procesamiento de métodos anotados con `@Async`. Sin esta anotación, los métodos `@Async` se ejecutarían sincrónicamente.

---

#### AsyncConfig.java — Configuración del pool de hilos

```java
package edu.eci.arsw.repaso.caso9_spring_async.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.AsyncConfigurer;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import java.util.concurrent.Executor;

@Configuration
public class AsyncConfig implements AsyncConfigurer {

    @Bean(name = "taskExecutor")
    @Override
    public Executor getAsyncExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(4);      // Hilos mínimos en el pool
        executor.setMaxPoolSize(8);       // Máximo de hilos
        executor.setQueueCapacity(100);   // Capacidad de la cola
        executor.setThreadNamePrefix("AsyncWorker-");
        executor.setWaitForTasksToCompleteOnShutdown(true);
        executor.initialize();
        return executor;
    }
}
```

**Explicación paso a paso:**
1. `ThreadPoolTaskExecutor` es la implementación de Spring para `Executor`.
2. `setCorePoolSize(4)` → 4 hilos siempre disponibles.
3. `setMaxPoolSize(8)` → hasta 8 si la cola se llena.
4. `setQueueCapacity(100)` → máximo 100 tareas encoladas.
5. `setThreadNamePrefix("AsyncWorker-")` → para debugging: los hilos se llamarán `AsyncWorker-1`, etc.

---

#### TaskResult.java — Modelo de respuesta

```java
package edu.eci.arsw.repaso.caso9_spring_async.service.model;

public class TaskResult {
    private String id;
    private String status;  // "PROCESSING", "COMPLETED", "FAILED"
    private String data;
    private long processingTime;

    public TaskResult() {}

    public TaskResult(String id, String status, String data, long processingTime) {
        this.id = id;
        this.status = status;
        this.data = data;
        this.processingTime = processingTime;
    }

    // Getters y Setters (Jackson los necesita para serialización)
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }
    public String getData() { return data; }
    public void setData(String data) { this.data = data; }
    public long getProcessingTime() { return processingTime; }
    public void setProcessingTime(long processingTime) { this.processingTime = processingTime; }
}
```

**Explicación paso a paso:**
1. POJO con constructor vacío (para Jackson) y getters/setters.
2. `status` permite al cliente saber si la tarea está en proceso o ya terminó.
3. Jackson serializa/deserializa automáticamente en las respuestas REST.

---

#### TaskService.java — Servicio con @Async

```java
package edu.eci.arsw.repaso.caso9_spring_async.service;

import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Service;
import java.util.concurrent.CompletableFuture;

@Service
public class TaskService {

    /**
     * Procesa una tarea de forma asíncrona.
     * El hilo que llama retorna inmediatamente con un CompletableFuture.
     * El procesamiento real ocurre en un hilo del ThreadPoolTaskExecutor.
     */
    @Async("taskExecutor")
    public CompletableFuture<TaskResult> processTask(String id, String data) {
        long start = System.currentTimeMillis();

        // Simular procesamiento pesado
        try {
            Thread.sleep(3000 + (int)(Math.random() * 3000));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return CompletableFuture.completedFuture(
                    new TaskResult(id, "FAILED", data, 0));
        }

        long elapsed = System.currentTimeMillis() - start;
        String processedData = "Procesado: " + data.toUpperCase();

        return CompletableFuture.completedFuture(
                new TaskResult(id, "COMPLETED", processedData, elapsed));
    }
}
```

**Explicación paso a paso:**
1. `@Async("taskExecutor")`: Spring ejecuta este método en un hilo del pool `taskExecutor` en lugar del hilo que invoca.
2. Retorna `CompletableFuture<TaskResult>`: el invocador obtiene un Future inmediato y puede consultar el resultado más tarde.
3. `CompletableFuture.completedFuture()`: crea un Future ya completado con el resultado.
4. **Simulación:** Sleep de 3-6 segundos representa procesamiento pesado (cálculos, E/S, etc.).

---

#### TaskController.java — Controlador REST

```java
package edu.eci.arsw.repaso.caso9_spring_async.controller;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

@RestController
@RequestMapping("/api/tasks")
public class TaskController {

    @Autowired
    private TaskService taskService;

    private final Map<String, TaskResult> results = new ConcurrentHashMap<>();
    private int counter = 0;

    /**
     * POST /api/tasks
     * Crea una tarea asíncrona y retorna 202 Accepted con la URL de consulta.
     * Body: { "data": "algo a procesar" }
     */
    @PostMapping
    public ResponseEntity<Map<String, String>> createTask(@RequestBody Map<String, String> body) {
        String data = body.getOrDefault("data", "default");
        String id = "task-" + (++counter);

        // Marcar como en proceso
        results.put(id, new TaskResult(id, "PROCESSING", null, 0));

        // Llamada asíncrona — retorna inmediatamente
        CompletableFuture<TaskResult> future = taskService.processTask(id, data);

        // Cuando termine, actualizar el mapa de resultados
        future.thenAccept(result -> results.put(id, result));

        return ResponseEntity
                .accepted()
                .header("Location", "/api/tasks/" + id)
                .body(Map.of("id", id, "status", "PROCESSING"));
    }

    /**
     * GET /api/tasks/{id}
     * Consulta el estado de una tarea.
     */
    @GetMapping("/{id}")
    public ResponseEntity<TaskResult> getTask(@PathVariable String id) {
        TaskResult result = results.get(id);
        if (result == null) {
            return ResponseEntity.notFound().build();
        }
        return ResponseEntity.ok(result);
    }
}
```

**Explicación paso a paso:**
1. `@RestController` indica que esta clase maneja peticiones REST y serializa respuestas automáticamente.
2. `ConcurrentHashMap` almacena los resultados accesibles por ID.
3. **POST /api/tasks:** Recibe datos, genera un ID, inicia el procesamiento asíncrono y retorna `202 Accepted` con la URL para consultar el progreso.
4. `future.thenAccept()`: Callback que se ejecuta cuando el `CompletableFuture` se completa, actualizando el mapa de resultados.
5. **GET /api/tasks/{id}:** Consulta el estado de una tarea específica.
6. **Patrón async-response:** Similar al Caso 6, pero con Spring Boot y CompletableFuture.

---

#### AsyncRestClient.java — Cliente concurrente

```java
package edu.eci.arsw.repaso.caso9_spring_async.client;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;

public class AsyncRestClient {
    public static void main(String[] args) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(4);
        HttpClient httpClient = HttpClient.newBuilder()
                .executor(pool)
                .build();

        List<CompletableFuture<String>> futures = new ArrayList<>();

        // Lanzar 8 tareas concurrentes
        for (int i = 1; i <= 8; i++) {
            final int taskNum = i;
            CompletableFuture<String> future = CompletableFuture.supplyAsync(() -> {
                try {
                    String json = "{\"data\":\"Payload-" + taskNum + "\"}";
                    HttpRequest request = HttpRequest.newBuilder()
                            .uri(URI.create("http://localhost:8080/api/tasks"))
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString(json))
                            .build();

                    HttpResponse<String> response = httpClient.send(request,
                            HttpResponse.BodyHandlers.ofString());
                    return "Task " + taskNum + ": " + response.body();

                } catch (Exception e) {
                    return "Task " + taskNum + ": ERROR " + e.getMessage();
                }
            }, pool);

            futures.add(future);
        }

        // Recolectar respuestas
        for (CompletableFuture<String> f : futures) {
            System.out.println(f.get());
        }

        pool.shutdown();
    }
}
```

**Explicación paso a paso:**
1. Usa `java.net.http.HttpClient` (Java 11+) con un pool de hilos compartido.
2. `CompletableFuture.supplyAsync()` lanza cada petición en un hilo del pool.
3. Envía 8 POST concurrentes al servidor. Spring Boot las procesa con su pool de 4 hilos.
4. `f.get()` bloquea hasta obtener cada respuesta.

---

### 12.4 Temas cubiertos

| Tema | Aplicación |
|------|-----------|
| **Spring Boot** | `@SpringBootApplication`, `@RestController`, `@Service` |
| **@Async / CompletableFuture** | Procesamiento asíncrono con pool configurable |
| **ThreadPoolTaskExecutor** | Configuración de pool: core 4, max 8, queue 100 |
| **REST API** | POST para crear, GET para consultar (patrón async) |
| **HTTP Client Java 11+** | `HttpClient` con `sendAsync()` |
| **ConcurrentHashMap** | Almacén thread-safe de resultados |
| **Maven con Spring Boot** | `spring-boot-starter-parent` y `spring-boot-maven-plugin` |

---

## 13. Caso 10 - Analizador de Archivos Concurrente con Reflexion

### 13.1 Descripción

Herramienta que analiza archivos Java en un directorio usando:
- **Reflexión:** `Class.forName()`, `Method.invoke()` para invocar analizadores dinámicamente.
- **Exploración concurrente:** `ConcurrentLinkedQueue` para compartir archivos entre workers.
- **CountDownLatch** para coordinar el fin de todos los workers.
- **Callable/Future** para recolectar resultados.
- Demuestra **reflexión**, **CountDownLatch**, **ConcurrentLinkedQueue**, **recursión** y **pattern matching**.

### 13.1.1 Scaffolding del Caso

```
edu/eci/arsw/repaso/caso10_file_analyzer/
│
├── scanner/                          # Capa de descubrimiento de archivos
│   └── FileScanner.java              #   DFS recursivo + ConcurrentLinkedQueue
│
├── task/                             # Capa de análisis unitario
│   └── FileAnalysisTask.java         #   Callable<Report> + reflexión (Class.forName)
│
├── processor/                        # Capa de procesamiento concurrente
│   └── AnalyzerProcessor.java        #   CountDownLatch + ExecutorService
│
└── app/                              # Capa de aplicación
    └── FileAnalyzerMain.java         #   Punto de entrada (scan → process → report)
```

**Arquitectura por capas:**
| Capa | Responsabilidad | Tecnología |
|------|----------------|------------|
| `scanner` | Exploración recursiva del sistema de archivos | `File`, `ConcurrentLinkedQueue` (CAS lock-free) |
| `task` | Análisis de archivo individual + plugins | `Callable`, `Class.forName()`, `Method.invoke()` |
| `processor` | Coordinación de workers concurrentes | `CountDownLatch`, `ExecutorService` |
| `app` | Orquestación del pipeline completo | Fases secuenciales: Scan → Process → Report |

**Patrón:** Pipeline de fases (scan → process → report) + Work stealing (cola concurrente) + Plugins por reflexión.

### 13.2 Arquitectura

#### 13.2.1 Diagrama de Componentes

```mermaid
flowchart TB
    subgraph ENTRY["Punto de Entrada"]
        MAIN["«component»<br/>FileAnalyzerMain<br/>args: dir, analyzerClass"]
    end

    subgraph SCANNER["Exploración"]
        SCAN["«component»<br/>FileScanner<br/>Walk recursivo<br/>ConcurrentLinkedQueue"]
        FILES["«resource»<br/>Queue&lt;File&gt;<br/>(archivos .java)"]
    end

    subgraph POOL["Procesamiento Concurrente"]
        AP["«component»<br/>AnalyzerProcessor<br/>ExecutorService(4)"]
        WORKERS["«component»<br/>FileAnalysisTask x4<br/>Callable&lt;Report&gt;"]
        LATCH["«sync»<br/>CountDownLatch(4)<br/>(esperar fin workers)"]
    end

    subgraph REFLEXION["Análisis por Reflexión"]
        FORNAME["Class.forName(analyzerClass)"]
        METHOD["Method.invoke(analyze, file)"]
        RESULT["Report: fileName, lines, classes, methods"]
    end

    subgraph ANALIZADORES["Analizadores Concretos"]
        A1["«plugin»<br/>JavaClassCounter<br/>+analyze(File): Report"]
        A2["«plugin»<br/>JavaMethodCounter<br/>+analyze(File): Report"]
    end

    MAIN --> SCAN
    SCAN -->|"descubre archivos"| FILES
    MAIN -->|"configura"| AP
    AP -->|"submit(FileAnalysisTask)"| WORKERS
    WORKERS -->|"poll() archivo"| FILES
    WORKERS -->|"await()"| LATCH
    WORKERS -->|"Class.forName()"| FORNAME
    FORNAME -->|"newInstance()"| ANALIZADORES
    ANALIZADORES -->|"Method.invoke()"| METHOD
    METHOD --> RESULT
    WORKERS -->|"future.get() → Report"| AP

    style MAIN fill:#aaf,stroke:#333,stroke-width:2px
    style SCAN fill:#dfd,stroke:#333,stroke-width:2px
    style FILES fill:#fda,stroke:#333,stroke-dasharray:5 5
    style AP fill:#bfb,stroke:#333,stroke-width:2px
    style WORKERS fill:#bbf,stroke:#333,stroke-width:2px
    style LATCH fill:#f9f,stroke:#333,stroke-width:2px
    style FORNAME fill:#ddd,stroke:#333
    style METHOD fill:#ddd,stroke:#333
    style A1 fill:#ffb,stroke:#333,stroke-width:2px
    style A2 fill:#ffb,stroke:#333,stroke-width:2px
```

#### 13.2.2 Diagrama de Clases

```mermaid
classDiagram
    class FileScanner {
        -ConcurrentLinkedQueue~File~ archivos
        +scan(directorio)
        +getArchivos(): Queue~File~
    }

    class FileAnalysisTask {
        -File archivo
        -String analyzerClassName
        +call(): Report
    }

    class AnalyzerProcessor {
        -ExecutorService pool
        -CountDownLatch latch
        -List~Future~Report~~ futures
        +analyzeAll(archivos, analyzerClass): List~Report~
        +awaitCompletion()
    }

    class Report {
        +String fileName
        +int totalLines
        +int classCount
        +int methodCount
        +toString()
    }

    class FileAnalyzerMain {
        +main(args)
    }

    FileAnalysisTask ..> FileScanner : toma archivos
    FileAnalysisTask --> Report : produce
    AnalyzerProcessor --> FileAnalysisTask : submit
    FileAnalyzerMain --> FileScanner
    FileAnalyzerMain --> AnalyzerProcessor
```

### 13.3 Implementación

#### FileScanner.java — Exploración concurrente

```java
package edu.eci.arsw.repaso.caso10_file_analyzer.scanner;

import java.io.File;
import java.util.concurrent.ConcurrentLinkedQueue;

public class FileScanner {
    private final ConcurrentLinkedQueue<File> archivos = new ConcurrentLinkedQueue<>();
    private final String extension;

    public FileScanner(String extension) {
        this.extension = extension;
    }

    /**
     * Explora recursivamente un directorio y añade los archivos
     * que coinciden con la extensión a la cola concurrente.
     */
    public void scan(String directorioPath) {
        File dir = new File(directorioPath);
        if (!dir.exists() || !dir.isDirectory()) {
            System.err.println("Directorio inválido: " + directorioPath);
            return;
        }
        scanRecursive(dir);
        System.out.println("[SCANNER] Archivos encontrados: " + archivos.size());
    }

    private void scanRecursive(File dir) {
        File[] files = dir.listFiles();
        if (files == null) return;

        for (File file : files) {
            if (file.isDirectory()) {
                scanRecursive(file); // Búsqueda recursiva
            } else if (file.getName().endsWith(extension)) {
                archivos.add(file); // ConcurrentLinkedQueue es thread-safe
            }
        }
    }

    public ConcurrentLinkedQueue<File> getArchivos() {
        return archivos;
    }
}
```

**Explicación paso a paso:**
1. `ConcurrentLinkedQueue`: Cola thread-safe basada en CAS (no bloqueante). Varios workers pueden tomar archivos simultáneamente sin contención.
2. `scanRecursive()`: DFS recursivo sobre el árbol de directorios.
3. **Búsqueda recursiva en directorios:** Demuestra manejo de estructuras de datos anidadas.

---

#### FileAnalysisTask.java — Tarea con reflexión

```java
package edu.eci.arsw.repaso.caso10_file_analyzer.task;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileReader;
import java.lang.reflect.Method;
import java.util.concurrent.Callable;

public class FileAnalysisTask implements Callable<FileAnalysisTask.Report> {

    public static class Report {
        public final String fileName;
        public final int totalLines;
        public final int classCount;
        public final int methodCount;

        public Report(String fileName, int totalLines, int classCount, int methodCount) {
            this.fileName = fileName;
            this.totalLines = totalLines;
            this.classCount = classCount;
            this.methodCount = methodCount;
        }

        @Override
        public String toString() {
            return String.format("%-40s lines=%-5d classes=%-3d methods=%-3d",
                    fileName, totalLines, classCount, methodCount);
        }
    }

    private final File archivo;
    private final String analyzerClassName;

    public FileAnalysisTask(File archivo, String analyzerClassName) {
        this.archivo = archivo;
        this.analyzerClassName = analyzerClassName;
    }

    @Override
    public Report call() throws Exception {
        int totalLines = 0;
        int classCount = 0;
        int methodCount = 0;

        // Análisis básico: contar líneas, clases y métodos
        try (BufferedReader reader = new BufferedReader(new FileReader(archivo))) {
            String line;
            while ((line = reader.readLine()) != null) {
                totalLines++;
                String trimmed = line.trim();
                if (trimmed.startsWith("class ") || trimmed.startsWith("interface ")
                        || trimmed.startsWith("enum ") || trimmed.startsWith("@interface ")) {
                    classCount++;
                }
                if (trimmed.contains("public ") || trimmed.contains("private ")
                        || trimmed.contains("protected ")) {
                    if (trimmed.contains("(") && trimmed.contains(")")
                            && !trimmed.contains("class") && !trimmed.contains("interface")) {
                        methodCount++;
                    }
                }
            }
        }

        // REFLEXIÓN: Invocar analizador plugin dinámicamente
        if (analyzerClassName != null && !analyzerClassName.isEmpty()) {
            try {
                // Class.forName() carga la clase dinámicamente
                Class<?> analyzerClass = Class.forName(analyzerClassName);
                Object analyzer = analyzerClass.getDeclaredConstructor().newInstance();

                // Method.invoke() invoca el método 'analyze'
                Method analyzeMethod = analyzerClass.getMethod("analyze", File.class);
                Object pluginResult = analyzeMethod.invoke(analyzer, archivo);

                System.out.println("[REFLEXIÓN] Plugin " + analyzerClassName
                        + " retornó: " + pluginResult);
            } catch (ClassNotFoundException e) {
                System.out.println("[REFLEXIÓN] Plugin " + analyzerClassName
                        + " no encontrado. Usando análisis básico.");
            } catch (NoSuchMethodException e) {
                System.out.println("[REFLEXIÓN] El plugin no tiene método analyze(File).");
            }
        }

        return new Report(archivo.getName(), totalLines, classCount, methodCount);
    }
}
```

**Explicación paso a paso:**
1. **Análisis básico:** Cuenta líneas totales, declaraciones de clase/interface/enum, y métodos.
2. **Reflexión (`Class.forName()`):** Carga dinámicamente una clase analizadora cuyo nombre se pasa como argumento. Esto permite plugins sin compilar contra ellos.
3. **`Method.invoke()`:** Busca y ejecuta el método `analyze(File)` del plugin cargado dinámicamente.
4. **`getDeclaredConstructor().newInstance()`:** Crea una instancia del plugin sin saber su tipo en tiempo de compilación.
5. **Manejo de excepciones de reflexión:** `ClassNotFoundException`, `NoSuchMethodException` se capturan para que el análisis básico continúe si el plugin no está disponible.

---

#### AnalyzerProcessor.java — Coordinación con CountDownLatch

```java
package edu.eci.arsw.repaso.caso10_file_analyzer.processor;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;

public class AnalyzerProcessor {
    private final ExecutorService pool;
    private final CountDownLatch latch;

    public AnalyzerProcessor(int numWorkers) {
        this.pool = Executors.newFixedThreadPool(numWorkers);
        // CountDownLatch: coordina que los N workers terminen
        this.latch = new CountDownLatch(numWorkers);
    }

    /**
     * Distribuye los archivos entre los workers y retorna los reportes.
     * Cada worker toma archivos de la cola concurrente hasta que se vacíe.
     */
    public List<Report> analyzeAll(ConcurrentLinkedQueue<File> archivos,
                                    String analyzerClassName) throws Exception {
        List<Future<Report>> futures = new ArrayList<>();
        int numWorkers = (int) latch.getCount();

        for (int i = 0; i < numWorkers; i++) {
            Callable<Report> worker = () -> {
                List<Report> reports = new ArrayList<>();
                try {
                    File file;
                    // Toma archivos de la cola hasta vaciarla
                    while ((file = archivos.poll()) != null) {
                        FileAnalysisTask task = new FileAnalysisTask(file, analyzerClassName);
                        reports.add(task.call());
                    }
                } finally {
                    latch.countDown(); // Señal: un worker terminó
                }
                return reports.isEmpty() ? null : reports.get(0);
            };
            futures.add(pool.submit(worker));
        }

        // Espere bloqueante hasta que todos los workers terminen
        latch.await(); // CountDownLatch: espera a que countDown() se llame N veces

        List<Report> allReports = new ArrayList<>();
        for (Future<Report> f : futures) {
            allReports.add(f.get());
        }
        return allReports;
    }

    public void shutdown() {
        pool.shutdown();
    }
}
```

**Explicación paso a paso:**
1. **`CountDownLatch(numWorkers)`:** Inicializado en N (número de workers).
2. Cada worker llama `latch.countDown()` al terminar. El hilo principal llama `latch.await()` y se bloquea hasta que los N workers llamen `countDown()`.
3. **Diferencia con CyclicBarrier:** `CountDownLatch` es de **un solo uso** (no se reinicia). `CyclicBarrier` es reutilizable.
4. **`archivos.poll()`:** Toma un archivo de la cola concurrente de forma atómica (CAS internamente). Cuando la cola está vacía, retorna `null` y el worker termina.
5. **Work stealing implícito:** Los workers más rápidos toman más archivos, los más lentos toman menos. No hay asignación fija.

---

#### FileAnalyzerMain.java — Punto de entrada

```java
package edu.eci.arsw.repaso.caso10_file_analyzer.app;

import java.io.File;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;

public class FileAnalyzerMain {
    public static void main(String[] args) throws Exception {
        if (args.length < 1) {
            System.out.println("Uso: FileAnalyzerMain <directorio> [analyzerClass]");
            System.out.println("Ej:  FileAnalyzerMain ./src edu.eci.arsw.repaso.caso10_file_analyzer.plugins.JavaClassCounter");
            return;
        }

        String directorio = args[0];
        String analyzerClass = args.length > 1 ? args[1] : "";

        // Fase 1: Escanear archivos
        System.out.println("=== Escaneando: " + directorio + " ===\n");
        FileScanner scanner = new FileScanner(".java");
        scanner.scan(directorio);
        ConcurrentLinkedQueue<File> archivos = scanner.getArchivos();

        if (archivos.isEmpty()) {
            System.out.println("No se encontraron archivos .java.");
            return;
        }

        // Fase 2: Procesar concurrentemente
        System.out.println("\n=== Procesando con 4 workers ===\n");
        AnalyzerProcessor processor = new AnalyzerProcessor(4);
        List<FileAnalysisTask.Report> reports = processor.analyzeAll(archivos, analyzerClass);

        // Fase 3: Mostrar resultados
        System.out.println("\n=== Reporte Final ===\n");
        int totalLines = 0;
        int totalClasses = 0;
        int totalMethods = 0;

        for (FileAnalysisTask.Report r : reports) {
            if (r != null) {
                System.out.println(r);
                totalLines += r.totalLines;
                totalClasses += r.classCount;
                totalMethods += r.methodCount;
            }
        }

        System.out.println("\n── Resumen ──");
        System.out.println("Archivos analizados: " + reports.size());
        System.out.println("Líneas totales: " + totalLines);
        System.out.println("Clases totales: " + totalClasses);
        System.out.println("Métodos totales: " + totalMethods);

        processor.shutdown();
    }
}
```

**Explicación paso a paso:**
1. **Fase 1 - Scan:** Escanea recursivamente el directorio y llena una cola concurrente con archivos `.java`.
2. **Fase 2 - Process:** Lanza 4 workers que toman archivos de la cola y los analizan en paralelo.
3. **Fase 3 - Report:** Recolecta y resume los reportes.
4. **Plugin architecture:** Si se pasa un `analyzerClass`, cada worker carga la clase por reflexión e invoca su método `analyze()`.

---

### 13.4 Temas cubiertos

| Tema | Aplicación |
|------|-----------|
| **Reflexión (Class.forName, Method.invoke)** | Carga dinámica de analizadores plugin |
| **ConcurrentLinkedQueue** | Cola thread-safe lock-free (CAS) |
| **CountDownLatch** | Coordinación de fin de workers |
| **Callable/Future** | Recolección de reportes |
| **Búsqueda recursiva** | DFS sobre árbol de directorios |
| **Work stealing implícito** | Workers toman archivos hasta vaciar cola |
| **ExecutorService** | Pool de 4 hilos |

---

## Resumen de Conceptos Cubiertos

| # | Concepto | Caso(s) |
|---|----------|---------|
| 1 | Concurrencia y paralelismo | 1, 2, 3, 5, 6, 7, 9, 10 |
| 2 | Thread, join(), Runnable | 1, 3, 5 |
| 3 | Goroutines, WaitGroup | 5 |
| 4 | CAS (AtomicLong, sync/atomic) | 5, 10 |
| 5 | Comparativa Java vs Go | 5 |
| 6 | Buffering de E/S (bufio, BufferedReader) | 2 |
| 7 | Memoria compartida vs paso de mensajes | 2, 5 |
| 8 | synchronized, wait/notify, CyclicBarrier, Lock, Semaphore, CountDownLatch | 1, 3, 10 |
| 9 | Productor-Consumidor, Pool de hilos, Callable/Future | 2, 3, 6, 9, 10 |
| 10 | Deadlock y condiciones de carrera | 3 |
| 11 | Sistema de Restaurante Concurrente | 3 |
| 12 | URLs, HTTP, Sockets TCP | 1, 2, 6, 7, 9 |
| 13 | UDP, DatagramSocket | 4 |
| 14 | RMI (Remote Method Invocation) | 8 |
| 15 | Callbacks remotos RMI | 8 |
| 16 | Reflexión en Java (Class.forName, Method.invoke) | 10 |
| 17 | Spring Boot, @Async, CompletableFuture | 9 |
| 18 | gRPC, Protocol Buffers | 7 |
| 19 | Microservicios, API Gateway | 7 |
| 20 | Protocolo HTTP (GET, headers, status) | 6, 7, 9 |
| 21 | Protocolo de aplicación stateful | 1, 4 |
| 22 | Manejo de excepciones | Todos |
| 23 | Maven (estructura multi-módulo) | Todos |
| 24 | ConcurrentLinkedQueue (lock-free) | 10 |
| 25 | CountDownLatch vs CyclicBarrier | 3, 10 |
| 26 | Diagramas de componentes arquitectónicos | Todos |

---

## Instrucciones de Ejecucion

### Compilar todo con Maven
```bash
mvn clean compile
```

### Caso 1 — Turnos
```bash
# Terminal 1: Servidor
java -cp target/classes edu.eci.arsw.repaso.caso1_turnos.TurnServer

# Terminal 2: Admin
java -cp target/classes edu.eci.arsw.repaso.caso1_turnos.TurnAdminClient

# Terminal 3: Display (usar telnet o Netcat)
telnet 127.0.0.1 36000
# Enviar: ESPERAR_TURNO
```

### Caso 2 — Alpha Vantage
```bash
java -cp target/classes edu.eci.arsw.repaso.caso2_alphavantage.StockConcurrentClient
```

### Caso 3 — Restaurante
```bash
java -cp target/classes edu.eci.arsw.repaso.caso3_restaurante.SimulacionRestaurante
```

### Caso 4 — Chat UDP
```bash
# Terminal 1 (Alice):
java -cp target/classes edu.eci.arsw.repaso.caso4_chat_udp.PeerChat Alice 7000 127.0.0.1 7001

# Terminal 2 (Bob):
java -cp target/classes edu.eci.arsw.repaso.caso4_chat_udp.PeerChat Bob 7001 127.0.0.1 7000
```

### Caso 5 — Primos Benchmark
```bash
java -cp target/classes edu.eci.arsw.repaso.caso5_primos.PrimeBenchmark
```

### Caso 6 — HTTP Pool
```bash
# Terminal 1: Servidor
java -cp target/classes edu.eci.arsw.repaso.caso6_http_pool.HttpPoolServer

# Terminal 2: Cliente concurrente
java -cp target/classes edu.eci.arsw.repaso.caso6_http_pool.ConcurrentClient
```

### Caso 7 — Microservicios Financieros
```bash
# Terminal 1: StockService
java -cp target/classes edu.eci.arsw.repaso.caso7_gateway_financiero.StockServiceServer

# Terminal 2: NewsService
java -cp target/classes edu.eci.arsw.repaso.caso7_gateway_financiero.NewsServiceServer

# Terminal 3: Gateway
java -cp target/classes edu.eci.arsw.repaso.caso7_gateway_financiero.FinancialGateway

# Terminal 4: Cliente
java -cp target/classes edu.eci.arsw.repaso.caso7_gateway_financiero.FinancialClient
```

### Caso 8 — Chat RMI
```bash
# Terminal 1: Servidor RMI
java -cp target/classes edu.eci.arsw.repaso.caso8_rmi_chat.ChatServer

# Terminal 2: Alice
java -cp target/classes edu.eci.arsw.repaso.caso8_rmi_chat.ChatClient Alice

# Terminal 3: Bob
java -cp target/classes edu.eci.arsw.repaso.caso8_rmi_chat.ChatClient Bob

# Alice escribe: msg:Bob:Hola desde Alice!
# Bob escribe: msg:Alice:Recibido!
```

### Caso 9 — Spring Boot Async
```bash
# Compilar y ejecutar con Maven
cd src/edu/eci/arsw/repaso/caso9_spring_async
mvn spring-boot:run

# En otra terminal: Cliente concurrente
java -cp target/classes edu.eci.arsw.repaso.caso9_spring_async.AsyncRestClient

# Alternativa con curl:
curl -X POST http://localhost:8080/api/tasks -H "Content-Type: application/json" -d '{"data":"hola"}'
# → {"id":"task-1","status":"PROCESSING"}
curl http://localhost:8080/api/tasks/task-1
# → {"id":"task-1","status":"COMPLETED","data":"Procesado: HOLA","processingTime":3456}
```

### Caso 10 — File Analyzer con Reflexión
```bash
# Analizar archivos .java en el proyecto con analizador básico
java -cp target/classes edu.eci.arsw.repaso.caso10_file_analyzer.FileAnalyzerMain ./src

# Con plugin de reflexión (si existe)
java -cp target/classes edu.eci.arsw.repaso.caso10_file_analyzer.FileAnalyzerMain ./src mi.plugin.AnalyzerClass
```
