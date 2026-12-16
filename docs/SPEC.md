# Yavanna

> Adaptive execution. Protected infrastructure.

**Especificação de produto, constituição arquitetural e plano de desenvolvimento**  
Revisão: 0.2 — 16/12/2026 | Estado: proposta para implementação  
Pacote npm proposto: `@ereborcodeforge/yavanna` | Licença proposta: MIT

Este documento é o ponto de partida para desenvolvimento humano ou assistido por agentes. Define requisitos, contratos, decisões, testes e critérios de release. Não representa uma biblioteca já implementada, benchmark executado ou pacote publicado. Yavanna é o nome definido pelo mantenedor; AdaptiveWorkerPool permanece como a classe pública central. A disponibilidade do nome npm, a licença e o repositório ainda precisam ser confirmados.

## 1. Resumo executivo

Yavanna é uma biblioteca Node.js/TypeScript proposta, agnóstica de negócio, capaz de receber workers dinamicamente, persistir jobs, descobrir os recursos efetivos da máquina e ajustar sua concorrência com base em produtividade e saúde operacional. O motor deve conter falhas, preservar estados, aplicar backpressure e recuperar tarefas e instâncias somente quando seguro.

A aplicação define **o que executar**; a pool decide **como, quando e com quais recursos**; o sistema operacional e hardware determinam o paralelismo possível; políticas impõem limites. Uma CPU lógica pode executar vários workers concorrentemente, mas isso não cria paralelismo adicional entre threads. SMT, superscalar e SIMD pertencem ao hardware/runtime, não são recursos que a biblioteca particiona diretamente. Quotas são limites de tempo de CPU, não divisões físicas. O objetivo é aumentar trabalho útil, não quantidade de workers ou utilização de CPU isoladamente.

### Objetivos

- DX simples: registrar um módulo JS/TS executável e submeter payloads, sem declarar complexidade ou quantidade de workers.
- Execução local primeiro; preparação para filas compartilhadas e múltiplos nós.
- Persistência intercambiável: memória, SQLite e Redis, com garantias explicitadas.
- Isolamento, supervisão e recuperação de falhas de workers, inclusive quando o código é mal projetado.
- Controle adaptativo de CPU, memória, concorrência, fila e pressão de dependências.
- Publicação open source no npm, exemplos executáveis, testes automatizados e métricas reproduzíveis para validar casos reais.

### Não objetivos da v1

Orquestrar clusters inteiros, executar código arbitrário enviado anonimamente, criar sandbox própria, substituir Kubernetes/systemd, fornecer exatamente-uma-vez para efeitos externos, migrar jobs em execução, particionar ALUs, autoajustar código de negócio, usar LLM para decisões ou oferecer garantia absoluta de disponibilidade.

## 2. Constituição arquitetural (normativa)

MUST = obrigatório; SHOULD = recomendado; MAY = opcional. Em conflito, integridade > segurança > estabilidade > disponibilidade > throughput.

| ID | Regra obrigatória |
|---|---|
| C01 | Workers são unidades descartáveis; estado durável pertence ao core, não à memória do worker. |
| C02 | Nunca carregar código de negócio dinamicamente no Control Plane. |
| C03 | Toda fila, payload, saída, espera, log, processo, tentativa e retenção possui limite. |
| C04 | Acknowledgement de submissão durável somente após confirmação do storage no nível declarado. |
| C05 | Não usar fallback silencioso para memória quando storage persistente falhar. |
| C06 | Transições, deduplicação, reserva de capacidade da fila e claim devem ser atômicos dentro do domínio do adapter. |
| C07 | Somente a lease vigente pode confirmar um resultado; commits antigos são rejeitados. |
| C08 | Retry de resultado incerto é proibido por padrão; requer contrato de repetição segura. |
| C09 | Falhas de negócio não reiniciam automaticamente um worker saudável. |
| C10 | Otimizador não pode ultrapassar guardrails; dados de métricas ausentes levam a comportamento conservador. |
| C11 | Reinícios possuem orçamento, backoff, jitter, timeout e quarentena. |
| C12 | Estado inválido ou indisponibilidade crítica implica fail-closed no domínio afetado. |
| C13 | Versionamento imutável de workers; cada job fixa definição, versão e digest. |
| C14 | Sem acesso do worker ao banco interno, credenciais administrativas ou controle de outros workers. |
| C15 | Decisões de admissão, scaling, recuperação e operações administrativas são auditáveis. |
| C16 | Cada adapter passa por suíte comum de conformidade; capacidades não implementadas são rejeitadas, não simuladas. |
| C17 | Segurança e consistência são gates de release, não funcionalidades a adicionar após a otimização. |

A garantia é contenção de falhas dentro do modelo suportado, não impossibilidade de falha do core. OOM global, disco defeituoso, bugs do kernel ou perda do host exigem mecanismos externos e backups. Processos separados não são sandbox de segurança.

## 3. Arquitetura

```mermaid
flowchart TD
    P[Aplicação / produtor] --> SDK[SDK local]
    SDK --> A[Admission Controller]
    SDK --> R[Worker Registry]
    A --> Q[Job Queue / Job Store]
    R --> S[Storage Port]
    Q --> S
    subgraph CP[Protected Control Plane]
      C[AdaptiveWorkerPool Controller]
      SC[Scheduler / Resource Budget]
      PO[Policy Engine / Invariants]
      SU[Supervisor / Recovery]
      OP[Profiler / Optimizer]
      C --> SC
      C --> PO
      C --> SU
      C --> OP
    end
    Q <--> SC
    R --> SC
    SC --> E[Execution Port]
    E --> W1[Process worker A]
    E --> W2[Process worker B]
    E -. opcional .-> W3[Thread worker C]
    SU --> E
    S --> M[Memory]
    S --> L[SQLite]
    S --> D[Redis]
    H[CPU RAM I/O cgroups] --> OP
    H --> PO
    C --> T[Telemetry]
```

| Concern | Responsabilidade e limite |
|---|---|
| SDK | Fachada pública, erros tipados e lifecycle; não acessa storage diretamente pelo consumidor. |
| Registry | Definições, versões, ativação, digest, capabilities e quarentena. |
| Admission | Autorização, schema, tamanho, dedup e limites globais/por grupo. |
| Scheduler | Pull, prioridade, fairness, elegibilidade e orçamento local. |
| Execution | Spawn/IPC, handshake, timeout, drain, terminate, métricas. |
| Resource Manager | Descoberta, pressão de recursos, reservas e quotas efetivas. |
| Policies | Decisões puras, motivos, veto de segurança. |
| Supervisor | Classificar falhas, gerenciar saúde, reinício e quarantine. |
| Recovery | Reconciliar leases, estado e processos; retomar gradualmente. |
| Optimizer | Experimentar concorrência dentro do budget, medir e reverter. |
| Storage | Operações de domínio atômicas e capacidades declaradas. |
| Telemetry | Métricas, tracing e logs limitados, sem payloads por padrão. |

Control Plane é confiável e separado do Execution Plane. Um scheduler por domínio de orçamento local; múltiplas pools no mesmo host precisam de quotas independentes ou coordenador compartilhado. Não permitir que cada pool suponha possuir toda a máquina.

## 4. DX e API pública proposta

API assíncrona, tipada, sem efeitos colaterais no import. Exemplos ilustrativos, ainda não executáveis até o desenvolvimento do pacote.

```bash
npm install @ereborcodeforge/yavanna
```

```js
// workers/normalize.cjs — não importa SDK, Redis ou worker_threads
module.exports = async function execute(payload) {
  return payload.map(item => ({ ...item, name: item.name.trim().toUpperCase() }));
};
```

```ts
import { AdaptiveWorkerPool } from '@ereborcodeforge/yavanna';
import { SQLiteAdapter } from '@ereborcodeforge/yavanna/sqlite';

const pool = new AdaptiveWorkerPool({
  namespace: 'my-app',
  storage: new SQLiteAdapter({ path: './pool.db' }),
  execution: { adapter: 'process', mode: 'adaptive' },
});

await pool.start();
try {
  await pool.register({
    name: 'normalize', version: '1.0.0',
    handler: new URL('./workers/normalize.cjs', import.meta.url),
    retrySafety: 'idempotent',
  });
  const job = await pool.submit({
    worker: 'normalize', payload: [{ name: '  maria  ' }],
    idempotencyKey: 'batch-123',
  });
  const outcome = await pool.jobs.wait(job.id, { timeoutMs: 30_000 });
  console.log(outcome);
} finally {
  await pool.close({ mode: 'drain', timeoutMs: 30_000 });
}
```

Para JS/TS o handler deve ser módulo executável pelo Node suportado; TypeScript de negócio deve ser compilado antes de registrar, inicialmente. Suportar ESM e CommonJS com testes no pacote instalado. Payload/result/checkpoint v1: JSON serializável, sem funções, streams, referências cíclicas, NaN ou BigInt. Binários grandes via referência autorizada em storage externo; sem transferir objetos gigantes pelo IPC.

### API

| Método | Semântica |
|---|---|
| `start()` | Idempotente; valida config, conecta, reconcilia, inicia loops. |
| `register(definition)` | Valida e registra versão imutável, idempotente por identidade+digest; primeira versão pode ser ativada após validação. |
| `workers.activate(name, version)` | Ativação explícita de atualização; troca ponteiro ativo. |
| `workers.drain(name, version)` | Impede novas submissões para a versão, permite concluir backlog existente. |
| `workers.disable(...)` | Bloqueia novos claims; jobs já aceitos permanecem consultáveis. |
| `submit(request)` | Retorna receipt de aceitação, não resultado; resolve versão ativa e valida capacidade atomicamente. |
| `jobs.get(id)` | Consulta estado/resultado. |
| `jobs.wait(id, opts)` | Aguarda estado terminal, timeout/AbortSignal afeta apenas a espera. |
| `jobs.cancel(id)` | Cancelamento pendente ou solicitação cooperativa; resultado incerto não é declarado cancelado definitivamente. |
| `jobs.retry(id)` | Reprocessamento autorizado, auditado; não contorna retry safety. |
| `status()` / `metrics()` | Estado, capacidade, motivos e limites. |
| `close(opts)` | Suspende admissão, drena, encerra instâncias e storage; idempotente. |

Erros públicos: `QueueFull`, `PayloadTooLarge`, `UnknownWorker`, `WorkerUnavailable`, `VersionConflict`, `IdempotencyConflict`, `StorageUnavailable`, `AdmissionUnknown`, `InvalidTransition`, `LeaseLost`, `WaitTimeout`, `PoolClosed`, `UnsupportedCapability`. Incluir `code`, `retryable`, `retryAfterMs` quando aplicável; não expor segredos.

### Contrato de negócio opcional

```ts
type Handler<I, O> = (payload: I, context?: WorkerContext) => O | Promise<O>;
interface WorkerContext {
  jobId: string;
  attempt: number;
  idempotencyKey?: string;
  signal: AbortSignal;
  checkpoint(value: JsonValue): Promise<void>;
  previousCheckpoint?: JsonValue;
}
```

Cancelamento cooperativo pode ser ignorado por código defeituoso. O supervisor deve ter deadline externo e possibilidade de terminar a instância. Checkpoint não serializa pilha/memória JS: o handler deve cooperar. Contexto não disponibiliza client do banco ou comandos administrativos.

## 5. Ingestão dinâmica de workers

### Decisão: SDK como entrada universal, não INSERT direto no banco

- **Managed (v1):** aplicação registra módulo local autorizado; pool instancia/reutiliza processos isolados por versão. O handler não se autorregistra nem se importa com a pool; bootstrap do serviço é responsável pelo registro.
- **External (futuro):** SDK/agent remoto anuncia capacidade autorizada, versão e identidade da implementação; mantém sessão/heartbeat e pede jobs por pull. O motor não recebe seu código necessariamente. Recursos do nó são administrados localmente.
- **Artifact upload (futuro):** gateway administrativo autentica, valida assinatura/digest, armazena pacote imutável, testa fora do core, promove versão. Não aceitar código inline ou executar `npm install` de artefatos não confiáveis no host.

### Registro

```ts
interface WorkerDefinition {
  name: string;
  version: string;
  mode: 'managed' | 'external';
  handler?: URL; // somente managed, resolvido em raiz autorizada
  artifactDigest?: string;
  retrySafety?: 'unknown' | 'idempotent' | 'checkpointed';
  timeoutMs?: number;
  inputSchema?: JsonValue;
  outputSchema?: JsonValue;
}
```

Na v1, armazenar identidade e digest do artefato de implantação (entrypoint e dependências empacotadas/lockfile conforme estratégia documentada), e referência para diretório de release imutável. Hash de um único JS não garante integridade do grafo de imports. Resolver realpath, rejeitar escape por symlink/path traversal, não carregar arquivos mutáveis em produção; validar novamente antes de spawn. Persistir artefatos antigos enquanto jobs/version references existirem; registro durável sem artefato acessível após restart mantém versão indisponível, nunca substitui por outra automaticamente.

Ciclo: `REGISTERED -> VALIDATING -> READY -> ACTIVE -> DRAINING -> RETIRED`. Falha de validação -> `REJECTED`; falhas recorrentes -> `QUARANTINED`. Quarentena é por versão, não necessariamente por toda pool. Registrar mesma versão e digest é no-op; digest diferente -> conflito. A ativação de versão é transacional; jobs existentes continuam fixados na versão antiga.

## 6. Fila, persistência e consistência

Fila lógica por namespace/worker/versão; estados e índices pertencem ao mesmo storage. Não criar fila física para cada worker como requisito. Jobs elegíveis por prioridade, `availableAt`, versão e orçamento. FIFO dentro da mesma prioridade e grupo; fair scheduling (round-robin ponderado/aging) para evitar starvation; reordenação por saúde/capacidade é permitida. Work stealing de filas locais não é requisito quando já existe pull de fila compartilhada.

### Storage Port

```ts
interface StorageAdapter {
  readonly capabilities: StorageCapabilities;
  connect(): Promise<void>;
  health(): Promise<StorageHealth>;
  register(def: ResolvedWorkerDefinition): Promise<RegistrationReceipt>;
  activate(ref: WorkerRef): Promise<void>;
  enqueue(req: AdmissionRequest): Promise<JobReceipt>;
  claim(req: ClaimRequest): Promise<JobLease | null>;
  markRunning(lease: JobLease): Promise<boolean>;
  renew(lease: JobLease): Promise<boolean>;
  complete(lease: JobLease, result: JsonValue): Promise<CommitResult>;
  fail(lease: JobLease, error: JobFailure): Promise<CommitResult>;
  recoverExpired(limit: number): Promise<RecoverySummary>;
  cancel(id: string): Promise<CancelResult>;
  getJob(id: string): Promise<JobRecord | null>;
  close(): Promise<void>;
}
```

Contratos adicionais: catálogo, tentativas, checkpoint CAS, retry agendado, quotas, perfil, orçamento de reinícios, auditoria e retenção. Não oferecer CRUD genérico que permita burlar state machine. `capabilities` inclui persistent/distributed/atomicClaim/lease/ackLevel; engine recusa configuração incompatível. Todos os adapters compartilham schema lógico e regras, não implementação física.

| Adapter | Garantias e escopo |
|---|---|
| Memory | Map/filas limitadas; serialização de mutações no processo; volátil, não distribuído; testes e tarefas descartáveis. |
| SQLite | Default local durável; arquivo em disco local, WAL, FULL, busy timeout, foreign keys; transações curtas, um escritor por vez; não usar filesystem de rede para cluster. |
| Redis | Opcional compartilhado; Hash/ZSET, Lua e índices atômicos; persistência e HA dependem da configuração e infra; não usar Pub/Sub como fonte de verdade. |

### Modelo de dados

`worker_definitions`, `worker_versions`, `worker_instances`, `jobs`, `job_attempts`, `job_checkpoints`, `worker_profiles`, `pool_state`, `restart_budget`, `audit_events`, `schema_version`. DLQ é estado/index, não cópia obrigatória do job.

Job: id, namespace, workerRef/version/digest, payload, payloadDigest, priority, status, attempts, maxAttempts, availableAt, timestamps, leaseOwner, leaseToken, generation, leaseUntil, idempotencyKey, result/error, checkpoint. Escopo de idempotência: namespace+worker lógico+key; mesma chave e mesmo conteúdo retorna receipt original; conteúdo/versão explícita divergente gera conflito. TTL de idempotência >= janela de redelivery/retry; documentar retenção. Não expirar jobs ativos nem apagar registros ainda referenciados.

### SQLite

```sql
PRAGMA journal_mode = WAL;
PRAGMA synchronous = FULL;
PRAGMA busy_timeout = 5000;
PRAGMA foreign_keys = ON;
```

Migrations versionadas e transacionais quando suportadas; `BEGIN IMMEDIATE` para mutações de reserva; claim com update condicional. Índices por namespace/status/worker/version/availableAt/priority; lease expiry e dedup. Testar busy, disk-full, checkpoint, backup e reopen. Driver síncrono deve ser deslocado para executor de storage dedicado se bloquear o loop do core; não compartilhar conexão fora do adapter. Revalidar opções em cada conexão aplicável.

### Redis

Prefixo `awp:{namespace}:...` (namespace validado, sem chaves arbitrárias): `jobs`, `ready:<worker>:<version>`, `delayed`, `leased`, `dead-letter`, `registry`, `dedup`, `counters`, `events`, `restart-budget`. Hash contém estado canônico; ZSETs índices. Scripts pequenos e limitados para enqueue/claim/renew/complete/fail/recovery. Validar argumentos e tipos antes da primeira mutação: atomicidade de Lua não significa rollback em erro de runtime. Nenhum `KEYS` ou varredura ilimitada no hot path. Usar tempo do backend para leases; scripts recebem chaves explicitamente. TTL só para efêmeros ou retenção autorizada. Stream opcional para auditoria limitada; Pub/Sub somente wakeup não confiável, sempre com polling de fallback.

Redis dedicado: `maxmemory-policy noeviction`, AOF habilitado; `appendfsync always` em modo de maior durabilidade ou `everysec` em modo explicitamente menos rigoroso. `WAITAOF` quando disponível/configurado para nível de confirmação requerido, na mesma conexão após escrita, verificando retorno; timeout => confirmação incerta, resolver por idempotency key, nunca assumir rollback. Replicação/failover não garantem perda zero. Documentar RPO, backups, ACL/TLS, limites e cenários de perda. Redis Cluster posterior: co-localizar chaves por hash tag; não assumir escala horizontal dentro de uma única namespace/slot. v1 Redis standalone; HA/cluster experimental até testes específicos.

### State machines

Pool: `STOPPED -> BOOTING -> RECOVERING -> RUNNING -> DRAINING -> STOPPED`; saúde `HEALTHY/DEGRADED/FAILED` e admissão `OPEN/THROTTLED/CLOSED` são dimensões separadas para evitar estados combinatórios.

Instância: `STARTING -> IDLE -> BUSY -> IDLE`; falha -> `UNHEALTHY -> TERMINATING -> TERMINATED`; supervisor pode recriar com nova identidade, ou quarentenar versão.

Job: `PENDING -> LEASED -> RUNNING -> COMPLETED | FAILED | RETRY_WAIT | UNKNOWN_OUTCOME`; `RETRY_WAIT -> PENDING`; limite de tentativas seguras -> `DEAD_LETTER`; cancelamento pendente -> `CANCELLED`. `UNKNOWN_OUTCOME` bloqueia retry até reconciliação/decisão autorizada. `FAILED` é erro definitivo conhecido; não confundir com incerteza. Cancelamento em execução requer confirmação segura; não inferir ausência de efeito externo.

### Protocolo lease e fencing

1. Admission atomiza dedup, versão, contadores e inserção; receipt somente no nível de confirmação requerido.
2. Scheduler reserva slot local e claim atômico de job elegível, com lease/token únicos; entrega somente após claim confirmado.
3. Marcar RUNNING antes de iniciar handler; deadline externo e renovação supervisionada, não dependente de event loop do worker.
4. Resultado e estado terminal são gravados na mesma operação condicional pelo token/generation vigente e lease válida.
5. Expiração/recovery revoga atribuição, registra tentativa e libera contadores atomicamente. Se o executor antigo ainda puder estar rodando, há risco de efeitos simultâneos; token protege apenas estado interno.
6. Retry de execução iniciada exige segurança declarada/autorizada; caso contrário UNKNOWN_OUTCOME. LEASED sem execução iniciada pode voltar à fila somente com protocolo que garanta ausência de início.
7. Se confirmação se perder, consultar estado e repetir comando idempotente; nunca criar job novo sem mesma chave.

At-least-once somente para jobs reexecutáveis, dentro das hipóteses de durabilidade. Exactly-once de efeitos externos não é garantido. Fencing externo depende da cooperação do destino e monotonicidade garantida pelo storage; após failover com perda de estado, não presumir monotonicidade global. O sistema preserva incerteza em vez de inventar sucesso.

## 7. Resource Manager e concorrência adaptativa

Discovery inicial e periódico: `os.availableParallelism()`, afinidade, CPU quota (cgroups v1/v2), CPU throttling, memória efetiva (limite do cgroup e pressão), RSS do core e dos processos filhos, disco/storage e Event Loop Delay. Linux como plataforma de referência; Windows/macOS em modo best-effort com capacidades reportadas. Não interpretar CPUs do host como quota do container. Para CPU, considerar mínimo entre afinidade e quota efetiva incluindo limites ancestrais quando acessíveis; usar quota fracionária. Se não mensurável, modo conservador e configuração explícita.

O orçamento é global ao nó, com reserva de control plane e limites por grupo. A concorrência é consequência do orçamento, não sua definição. Uma tarefa CPU-bound pode saturar uma CPU com um worker; mais workers podem reduzir throughput. Tarefas com espera I/O podem justificar oversubscription; preferir async nativo para I/O simples quando isolamento não for necessário. Perfil não é garantia de uso máximo.

### Workload Profiler

Chave: definição+versão+classe opcional de payload+ambiente. Coletar CPU time do processo/worker quando suportado, wall time, RSS/peak observado, fila, falhas, throughput, p95/p99. CPU intensity = CPU time / wall time (pode superar 1 núcleo em workloads nativos multithread). Usar EWMA, histogramas limitados e contagem mínima de amostras; não registrar dados sensíveis. Não exigir `complexity` ou classificação manual de workloads.

Em v1, ProcessAdapter usa medidas de CPU do processo filho (instrumentação no runtime e/ou SO), sem atribuir erroneamente `process.cpuUsage()` do pai ao filho. ThreadAdapter só declara métricas por thread se API disponível na versão de Node; caso contrário usar dados agregados e marcar precisão limitada. Métricas não confiáveis não autorizam escalada agressiva.

### Dois ciclos de controle

Safety Loop (rápido, eventos + ~1s): verifica limites, storage, timeouts, saúde e invariantes; pausa admissão/claim, interrompe runaway e aplica recovery conforme policy. Optimization Loop (~5s): snapshot, propõe alteração, submete ao safety gate e compara resultado. Ambos usam reconciler serializado; nada de ticks concorrentes ou timers que se acumulam.

```ts
async function reconcileOnce() {
  const snapshot = await monitor.snapshot();
  const guard = safety.evaluate(snapshot);
  if (guard.requiresAction) return reconciler.applySafety(guard);
  if (!guard.mayOptimize) return;
  const proposal = optimizer.propose(snapshot);
  if (policies.authorize(proposal, snapshot)) {
    await reconciler.apply(proposal);
  }
}
```

Hill Climbing inicial: iniciar com 1 slot; sob backlog suficiente e saúde estável testar +1 slot; medir janelas comparáveis após warmup; aceitar se throughput útil melhorar acima de margem de ruído (ex. 5%) sem violar p95, RAM, pressão ou erro; caso contrário voltar a última configuração estável. Cooldown, histerese, amostra mínima e teto de slots; reavaliar quando mix de workload ou recursos mudar. Redução normal drena slots, não mata jobs. Safety pode interromper em situação crítica. CPU 100% não é falha por si só; avaliar throttling, latência e reserva do core. Não otimizar sem backlog ou amostras confiáveis.

## 8. Isolamento e resiliência

### Execution Port

```ts
interface ExecutionAdapter {
  readonly capabilities: ExecutionCapabilities;
  spawn(spec: ResolvedWorkerDefinition, limits: ResourceLimits): Promise<InstanceHandle>;
  execute(instance: InstanceHandle, job: JobLease): Promise<ExecutionOutcome>;
  health(instance: InstanceHandle): Promise<InstanceHealth>;
  terminate(instance: InstanceHandle, deadlineMs: number): Promise<void>;
  close(): Promise<void>;
}
```

| Adapter | Uso e fronteira |
|---|---|
| Process (default) | `child_process.fork`, IPC validado, um job ativo por instância inicialmente; processos filhos reutilizados por versão; fault containment de falhas JS e crashes comuns. |
| Thread (opcional) | `worker_threads`, baixo overhead; código confiável; falhas globais/nativas/OOM podem atingir pool. |
| Container (futuro) | Código não confiável, limites OS, UID, filesystem e rede restritos; não implementar sandbox improvisada. |
| Remote (futuro) | Protocolo autenticado, sessões, leases e recursos geridos por nó remoto. |

ProcessAdapter: ambiente allowlist, sem herdar segredos do core, cwd controlado, protocolo IPC versionado, handshake, tamanho de mensagens e saída/logs limitados, consumir stdout/stderr com política de descarte/limite, validar tipos e tokens; tratar eventos `error`, `exit`, `disconnect` de forma idempotente. Timeout inclui startup e job; cancelamento, SIGTERM e encerramento forçado quando permitido; cleanup de subprocessos conforme plataforma. Nenhum shell para executar handler. Limite de heap V8 não limita toda RSS. Hard limits de memória/CPU/processos exigem cgroups/container/job objects ou equivalente; modo strict exige capabilities do ambiente ou rejeita configuração que prometa hard isolation. ProcessAdapter comum suporta apenas workers confiáveis quanto a privilégios, embora possam ser defeituosos. Control Plane em processo separado da aplicação é evolução standalone para reduzir também falhas do host de aplicação.

### Supervisor / Watchdog

| Evento | Ação |
|---|---|
| Erro de negócio | Job falha; preservar instância saudável. |
| Loop infinito / crash / IPC inválido | Isolar instância, revogar lease conforme protocolo, matar/recriar com orçamento. |
| Memória alta | Bloquear novas alocações, drenar ou interromper instância conforme criticidade. |
| Dependência indisponível | Circuit breaker por grupo/chave configurada; adiar retries. |
| Storage indisponível | Fechar admissão/claim; não declarar conclusão sem commit; tentar renovar/encerrar quando seguro. |
| Reinícios excessivos | Quarentenar versão e preservar jobs pendentes. |
| Falha do core/host | Supervisor externo (systemd/Docker) reinicia; novo core reconcilia estados. |

One-for-one: reinicia somente instância afetada. RestartGuard verifica lifecycle, autorização, memória, orçamento global/por versão, ausência de restart concorrente, health da dependência e tempo de cooldown. Persistir orçamento para impedir que restart do core zere a proteção. Reset somente após janela saudável. Circuit breaker CLOSED -> OPEN -> HALF_OPEN com número limitado de probes. Retry com backoff exponencial + jitter e teto. Não reiniciar serviço externo genericamente: v1 fora de escopo. Futuro `ServiceAdapter` por allowlist, autorização explícita, health check, lock, rate limit, auditoria e sem credenciais administrativas genéricas.

Boot recovery: checar migrations e storage, impedir dupla propriedade local quando necessário, redescobrir recursos, reconciliar leases, identificar processos órfãos por identidade/geração (não matar PID reutilizado), verificar artefatos, restaurar orçamento de reinício, subir instâncias mínimas, abrir admissão progressivamente. Leases válidas de outro nó não devem ser revogadas indiscriminadamente. Graceful shutdown fecha admissão e claim, aguarda jobs até deadline, persiste resultados, cancela/termina pendentes de execução conforme safety, fecha IPC/timers/conexões.

## 9. Backpressure e políticas iniciais

Backpressure é controle de fluxo, não retry: atua na entrada, tamanho da fila, execução, recursos, recuperação e dependências. Fila cheia não impede necessariamente continuar drenando. Modo `reject` retorna erro tipado e retryAfter quando conhecido; `pause` exige produtor cooperativo; `wait` limitado por número de waiters e deadline; `shed` desativado para jobs aceitos. Contadores e dedup atualizados no mesmo commit de admission. Jobs aceitos não somem por pressão de recursos.

Defaults propostos para POC (ajustáveis e sujeitos a benchmark, não promessas de hard limits):

```ts
const config = {
  infrastructure: { discovery: 'auto', cpuTarget: 0.85, memoryReserve: 0.20 },
  execution: { adapter: 'process', minWorkers: 1, maxWorkers: 'auto',
    absoluteMaxWorkers: 16, startupTimeoutMs: 10_000, taskTimeoutMs: 60_000 },
  queue: { maxPending: 1000, maxOutstandingBytes: 64 * 1024 * 1024,
    maxPayloadBytes: 1024 * 1024, maxResultBytes: 1024 * 1024,
    leaseMs: 30_000, renewIntervalMs: 5_000 },
  backpressure: { strategy: 'reject', highWatermark: 800, lowWatermark: 400,
    maxWaiters: 100, waitTimeoutMs: 5_000 },
  supervision: { maxRestarts: 3, restartWindowMs: 60_000,
    initialBackoffMs: 1000, maxBackoffMs: 30_000, jitter: true },
  retry: { maxAttempts: 3, requireSafeRetry: true },
  scaling: { intervalMs: 5_000, cooldownMs: 15_000, minSamples: 30 },
  safety: { failClosed: true, allowVolatileFallback: false },
};
```

`auto` é bounded por orçamento de memória, CPUs efetivas, número máximo de processos, overhead e teto absoluto. Se orçamento não permite sequer uma instância, manter admissão conforme policy e execução pausada; minWorkers não sobrepõe safety. Limites de memória devem incluir backlog, resultado, storage, IPC e logs, não só heap. Retenção de resultados, eventos e dedup com quotas separadas, configuráveis; tamanho da fila considera bytes e jobs ativos/pendentes conforme contrato. High/low watermarks aplicam histerese; uma configuração por versão/tenant previne monopolização.

## 10. Observabilidade e DX operacional

Métricas: `awp_jobs_accepted_total`, `awp_jobs_completed_total`, `awp_jobs_failed_total`, `awp_jobs_unknown_total`, `awp_jobs_pending`, `awp_jobs_running`, `awp_queue_bytes`, `awp_queue_wait_seconds`, `awp_job_duration_seconds`, `awp_cpu_usage_cores`, `awp_cpu_throttled_seconds_total`, `awp_memory_bytes`, `awp_workers_active`, `awp_worker_restarts_total`, `awp_lease_lost_total`, `awp_backpressure_total`, `awp_event_loop_delay_seconds`. Histograms de execução/fila; labels de baixa cardinalidade, sem jobId, payload ou segredo.

Eventos tipados: `pool.started`, `pool.degraded`, `worker.registered`, `worker.quarantined`, `job.accepted`, `job.completed`, `job.unknown`, `backpressure.enabled`, `scaling.proposed`, `scaling.applied`, `scaling.rolledBack`, `recovery.started`. Timestamp, namespace, identificador de correlação, reason code e before/after; callbacks de consumidores isolados de falhas, buffers limitados. Métricas são best-effort; auditoria de mutações críticas deve acompanhar persistência ou política fail-closed. Logger injetável, OpenTelemetry/Prometheus via integração opcional, sem exporter obrigatório.

## 11. Distribuição futura e serviço de entrada

A biblioteca embarcada não exige HTTP, Redis ou daemon. Quando necessário, `AdaptiveWorker` (SDK remoto) e `AdaptiveNode` (motor local por nó) anunciam definições/capacidade autorizadas, mantêm sessão/heartbeat, recebem leases por pull e reportam resultados. Heartbeat expirado invalida sessão, não apaga definição. Cada nó controla seu orçamento local; quotas globais por worker/tenant exigem reserva atômica no storage. Redis compartilhado não resolve por si só discovery, auth, partições ou failover.

Gateway opcional: autenticação e RBAC separados para deploy de código, produção de jobs e operação; endpoints `POST /v1/workers`, `POST /v1/workers/:id/activate`, `POST /v1/jobs`, `GET /v1/jobs/:id`, `POST /v1/jobs/:id/cancel`, `POST /v1/jobs/:id/retry`, `GET /health/live`, `/health/ready`, `/metrics`. HTTP 202 somente após aceitação no storage; 429 por quotas; 503 por dependência indisponível; resposta de aceitação incerta diferenciada e resolvível por idempotência. Workers de negócio não acessam banco. TLS, tokens rotativos, isolamento de tenants e rate limits. HA real exige storage e artefatos redundantes, backup/restore e testes de partições; não prometer na v1.

## 12. Repositório, stack e empacotamento

Node.js 22/24 como matriz inicial (fixar mínimos de patch após validar drivers/APIs); TypeScript strict; npm workspaces apenas se necessário para separar adapters posteriormente. Um pacote público inicialmente, subpath exports e dependências opcionais. Preferir poucas dependências, cliente Redis `redis`, driver SQLite a selecionar por compatibilidade de Node/OS (avaliar `node:sqlite` e alternativa), Vitest, fast-check, ESLint, Prettier, Changesets ou release script simples, GitHub Actions, Docker Compose/Testcontainers para testes Redis. Não exigir Redis/SQLite nativo para instalar modo Memory. Suporte ESM + CJS e `.d.ts`; runtime worker JS precisa estar presente no tarball e resolver caminhos no pacote instalado. Licença MIT proposta, README em inglês (guia PT-BR opcional), SECURITY.md, CONTRIBUTING.md, CHANGELOG.md, CODE_OF_CONDUCT.md, exemplos.

```text
yavanna/
  src/
    core/             # facade, controller, lifecycle, reconciler
    contracts/        # interfaces, json, errors, capabilities
    registry/         # definitions, validation, versions
    queue/            # admission, claim orchestration, fairness
    resources/        # discovery, monitor, budgets
    execution/        # runtime, IPC, lifecycle
    safety/           # policies, invariants, guards, backpressure
    supervision/      # watchdog, restart, recovery, breaker
    optimization/     # profiler, hill climbing, history
    state/            # transitions, domain models
    adapters/
      storage/{memory,sqlite,redis}/
      execution/{process,thread}/
      infrastructure/
    telemetry/
    index.ts
  tests/{unit,contract,integration,property,chaos,security,packaging}/
  benchmarks/{fixtures,scenarios,runner,reports}/
  examples/{basic,sqlite,redis,cpu-bound,mixed,recovery}/
  docs/{CONSTITUTION.md,PRD.md,ARCHITECTURE.md,SPEC.md,adr/}
  .github/workflows/{ci.yml,release.yml}
  package.json
  tsconfig.json
  README.md
  CHANGELOG.md
  SECURITY.md
  LICENSE
```

ADRs iniciais: 001 processos como default; 002 storage por operações atômicas; 003 lease/fencing e semântica de retry; 004 registro via SDK; 005 safety precede otimização; 006 SQLite default e Redis opt-in; 007 runtime JSON e versionamento imutável. Este documento consolida essas decisões; separar em arquivos à medida que o repositório evoluir, sem duplicar fonte de verdade.

## 13. Plano de desenvolvimento incremental

Estimativa proposta para um desenvolvedor experiente com apoio de agente: 8–12 semanas de trabalho focado para beta local robusta, adicionais 3–5 para Redis e estabilização v1 conforme resultados; não é cronograma contratado. Cada fase tem gate de qualidade; não avançar se invariantes falharem.

| Fase / release | Entrega | Gate de aceite |
|---|---|---|
| F0 / 0.0.x | Scaffold, ADRs, contratos, CI, exemplos, threat model | Build/typecheck/lint/test/pack verdes; API de referência documentada. |
| F1 / 0.1.0 | Memory, fila bounded, state machine, ProcessAdapter, SDK local | Processar jobs, capturar erro/timeout/crash, sem leak de child/timer; core sobrevive às falhas suportadas. |
| F2 / 0.2.0 | Registry dinâmico, versão/digest, admission, fairness, restart guard | Registrar A/B em runtime; atualizar versão sem perder jobs; saturação rejeitada; quarantine isolada. |
| F3 / 0.3.0 | SQLite, leases, dedup, checkpoint opcional, recovery | Kill/restart do core, recuperação de jobs, stale commit rejeitado, UNKNOWN preservado. |
| F4 / 0.4.0 | Discovery Linux/cgroups, monitor, resource budget, profiler | Testes com quota fracionária, pressão de RAM e métricas ausentes; safety veta scaling. |
| F5 / 0.5.0 | Adaptive controller, hill climbing, rollback e benchmarks | Ganho mensurado em workload misto, sem regressão inaceitável de CPU-bound; relatório reproduzível. |
| F6 / 0.6.0 | Redis standalone, scripts atômicos, multi-engine pull | Suíte comum + concorrência entre processos + restart Redis + falha de rede; durabilidade documentada. |
| F7 / 0.9.0-beta | ThreadAdapter opcional, ergonomia, hardening, exemplos, pilotagem | Smoke do tarball ESM/CJS, chaos/soak, cases reais e revisão de segurança. |
| F8 / 1.0.0 | API estável, compatibilidade, documentação e release | Todos os gates, issues críticos zerados, políticas de suporte e migração publicadas. |
| Futuro / 1.x–2.x | Gateway, AdaptiveNode/Worker remoto, sandbox, Redis HA/Cluster | Protocolo e threat model específicos, tests de partição e isolamento antes de declarar suporte. |

### Backlog executável (ordem recomendada)

- [ ] F0-01 — Criar repo, tsconfig strict, scripts npm, CI, lint, test e pack.
- [ ] F0-02 — Definir tipos JSON, JobRef, WorkerRef, Lease, Receipt, erros e capabilities.
- [ ] F0-03 — Implementar state transition tables, clock injetável e teste de invariantes.
- [ ] F1-01 — MemoryAdapter atômico, índices, counters, limites de bytes e dedup.
- [ ] F1-02 — Runtime child process, handshake, protocolo IPC e validação de mensagens.
- [ ] F1-03 — Pool lifecycle, dispatcher pull, slot reservation, timeout e cancelamento.
- [ ] F1-04 — Supervisor mínimo, exit/error idempotentes, cleanup e restart budget.
- [ ] F1-05 — SDK register/submit/get/wait/close, exemplo JS e TS.
- [ ] F2-01 — Registry, paths autorizados, digest, immutable version, activate/drain.
- [ ] F2-02 — Admission atomic, backpressure/histerese, quotas por grupo e fairness.
- [ ] F2-03 — Retry policy, circuit breaker, quarantine e eventos auditáveis.
- [ ] F3-01 — SQLite schema/migrations, transactions, common contract suite.
- [ ] F3-02 — Lease renew, conditional commit, expired recovery e unknown outcome.
- [ ] F3-03 — Graceful shutdown, restart recovery, retention, backup/restore docs.
- [ ] F4-01 — Discovery OS/cgroups v1/v2, mocks e capability fallback.
- [ ] F4-02 — ResourceBudget, reservations, health, telemetry bounded.
- [ ] F4-03 — Profiling CPU/wall/RSS e baseline por versão.
- [ ] F5-01 — Safety loop e optimization loop serializados; cooldown/rollback.
- [ ] F5-02 — Benchmark harness com workloads e quotas reproduzíveis.
- [ ] F5-03 — Comparar fixed vs adaptive; ajustar defaults com evidência.
- [ ] F6-01 — Redis key schema, Lua bounded, atomic counters/dedup/claim.
- [ ] F6-02 — Durability mode, ACK ambiguity, lease expiry e reconnect.
- [ ] F6-03 — Contract suite multi-process, Redis outage/restart, ACL docs.
- [ ] F7-01 — ThreadAdapter explícito, suporte a métricas por versão e limites documentados.
- [ ] F7-02 — Chaos/soak, security, OS matrix e tarball ESM/CJS.
- [ ] F7-03 — Pilotos reais, README, quickstart e exemplos reproduzíveis.
- [ ] F8-01 — npm name/scope, licença, trusted publishing, changelog e provenance.
- [ ] F8-02 — Release beta, feedback, correções, tag estável e roadmap público.

## 14. Testes automatizados e definição de pronto

| Suíte | Casos mínimos / asserts |
|---|---|
| Unit | Policies, guards, transitions, fairness, retry/backoff, dedup, quota, optimizer e relógio virtual. |
| Property-based | Sequências aleatórias de submit/claim/renew/complete/fail/recover/cancel; invariantes preservadas, model checking simplificado por referência Memory. |
| Storage contract | Mesmos cenários em Memory/SQLite/Redis; concorrência, atomic admission, dedup conflitante, claim único, stale/expired commit, recovery, retention e capabilities. |
| Integration | Process IPC real, register dinâmico, two versions, drain, cancel, wait timeout, restart, Redis real, SQLite reopen. |
| Chaos | Loop infinito, crash, unhandled rejection, OOM de filho em ambiente limitado, IPC inválido, flood de logs, kill core antes/depois de commit, perda de lease, storage outage, disk-full, CPU quota reduzida, clock skew, restart storm. |
| Security | Path traversal, symlink escape, digest mismatch, payload/resultado excessivos, secrets não herdados, schema malicioso, namespaces, registros sem autorização, input adversarial. |
| Soak | Carga sustentada, backlog limitado, RSS/timers/FDs estáveis após warmup, ausência de orphan processes. |
| Packaging | `npm pack`, instalar tarball em projeto limpo, import ESM e require CJS, tipos TS, runtime child path, sem Redis quando Memory. |
| Benchmarks | Fixed/adaptive, latência e throughput, diferentes CPUs/quotas, custos de persistência, crash recovery. |

Casos críticos com Given/When/Then:

- Given 100 jobs idempotentes aceitos no SQLite, when kill -9 no core, then após restart todos os receipts permanecem consultáveis e nenhum resultado terminal válido é sobrescrito; executar somente retries autorizados.
- Given worker em loop infinito, when deadline vence, then supervisor encerra instância dentro do limite operacional e outro worker saudável conclui jobs; restart budget contabilizado uma vez mesmo com `error` e `exit` duplicados.
- Given fila com 999/1000 jobs, when 100 submits concorrentes, then no máximo uma nova aceitação (exceto dedup de jobs existentes), nunca ultrapassar quota de bytes.
- Given lease A expirada e lease B emitida, when A envia complete, then `LeaseLost` e resultado de B permanece íntegro.
- Given operação externa com retrySafety unknown, when worker cai após início, then `UNKNOWN_OUTCOME`, sem retry automático.
- Given Redis indisponível ou ACK incerto, when produtor envia job, then erro explícito, sem fallback em memória; mesma idempotency key permite consulta/reenvio seguro dentro das garantias do backend.
- Given versão v1 com backlog, when v2 ativada, then novos jobs em v2 e v1 continua com artefato fixado até drenar.
- Given pressão crítica e otimizador propõe +1, when reconciler valida, then proposta vetada, reason code emitido.

Meta inicial: cobertura >=85% de statements/lines e >=80% branches no core; transitions/policies/invariantes críticas com todos os caminhos especificados testados; cobertura não substitui testes de integração. Sem sleeps arbitrários em unit; clocks fakes, eventual assertions com deadline em integração. Chaos em processos/containers descartáveis, nunca em produção. Gate sem falhas flaky conhecidas, sem orphan handles, sem regressões de compatibilidade. Cada PR inclui teste da mudança, typecheck, lint, docs, revisão de segurança para alteração de invariantes e ADR quando altera arquitetura.

## 15. Benchmark e validação em cases reais

### Matriz

- 1 CPU lógica (afinidade real) e 1 vCPU de quota (diferente de afinidade), 2 e 4 CPUs; quotas 0.5/1/2; memória restrita e ampla; registrar hardware/SMT/OS/Node/config.
- CPU-bound: transformação determinística, cálculo ou hash em fixture controlada. I/O-bound: servidor HTTP local com latência simulada e limite de conexões. Misto: CPU + espera assíncrona. Perfis heterogêneos por tamanho de payload.
- Baselines: execução serial, async nativo para I/O, pool fixo 1/2/4/5/8 slots, AdaptiveWorkerPool; benchmark opcional de Piscina para CPU-bound confiável e BullMQ para Redis/jobs (comparação de semânticas equivalentes, não marketing).
- Memory/SQLite/Redis com ACK e durabilidade explicitados. Não comparar Memory volátil com SQLite FULL como se tivessem mesmas garantias.

Metodologia: warmup, pelo menos 5 repetições independentes, janela suficiente para otimização, taxa de chegada controlada, mesma seed/payload e orçamento, medir saturação e recuperação; throughput de sucesso, p50/p95/p99 total e fila, CPU ms/job, RSS, event loop delay, throttling, falhas, duplicatas, tempo de recovery e quantidade de restarts. Reportar mediana e dispersão, sem ocultar regressões. Scripts e JSON/CSV brutos versionáveis; não registrar dados reais sensíveis. CI executa smoke curto; benchmarks completos em host controlado, não bloquear release por ruído de shared runner sem revisão.

### Hipóteses de aceite (a validar, não resultados)

| Hipótese | Meta inicial |
|---|---|
| CPU-bound em 1 CPU | Adaptive >=90% do melhor fixed válido após estabilização, com mesma segurança. |
| Workload misto | Adaptive >=90% do melhor fixed e melhora em relação ao serial quando existe espera aproveitável; caso contrário explicar. |
| Overload | Limites não ultrapassados, memória sem crescimento indefinido, admission explícita. |
| Crash isolado | Core operacional nos casos suportados, recovery dentro de timeout+backoff configurados, nenhuma tarefa silenciosamente descartada. |
| Durabilidade | Todos os receipts recuperáveis nos cenários cobertos pelo ACK declarado, não prometer perda zero em falha fora desse modelo. |

### Pilotos para uso diário

1. Repository/file processing: normalizar e indexar arquivos locais autorizados; medir CPU/RAM/throughput; sem credenciais nem rede por padrão.
2. Integração backend: processamento em lote de JSON e enriquecimento via mock HTTP; testar filas, pressão e falhas de dependência.
3. Geração de relatórios/imagens: artefato temporário, resultado por referência, quotas e timeout; medir custo de processo vs thread.
4. Job de manutenção idempotente: reprocessamento de registros de teste, chave de idempotência no destino; simular crash antes de ACK.

Começar com dados sintéticos ou públicos e execução local; não usar dados clínicos, credenciais corporativas ou código interno sem autorização. Registrar por piloto baseline, configuração, resultado, riscos, lições e decisão de adoção. Uma boa validação pode concluir que pool fixa ou async nativo são melhores para um case; essa conclusão é útil.

## 16. CI/CD e publicação npm

Pipeline de PR: npm ci -> lint -> typecheck -> unit/property -> contracts Memory/SQLite -> integração Redis Linux -> build -> pack -> smoke ESM/CJS. Matriz Node 22/24, Linux obrigatório, Windows/macOS para compatibilidade local; chaos/soak/nightly em ambiente descartável. Dependências auditadas, SBOM opcional, secret scanning e permissões mínimas. Pin de ações CI a referências revisadas; não usar workflow de PR não confiável para publicar ou acessar segredos.

Scripts propostos:

```json
{
  "scripts": {
    "lint": "eslint .",
    "typecheck": "tsc --noEmit",
    "test": "vitest run",
    "test:coverage": "vitest run --coverage",
    "test:contracts": "vitest run tests/contract",
    "test:chaos": "vitest run tests/chaos",
    "build": "node scripts/build.mjs",
    "bench": "node benchmarks/runner.mjs",
    "prepack": "npm run build"
  }
}
```

O build script e fixtures fazem parte do backlog; comandos são contratos propostos. Configurar `exports`, `types`, `files`, `engines`, `repository`, `license`, `publishConfig.access=public` e subpaths de adapters. Inspecionar `npm pack --dry-run` e instalar o `.tgz` real antes de publicar; excluir dados, `.env`, bancos, credenciais e fixtures sensíveis. Não depender de caminhos `src/` em runtime instalado.

Checklist de release:

- [ ] Confirmar conta/organização npm, disponibilidade do nome e licença.
- [ ] Configurar branch protection, review, GitHub release environment e publicação confiável OIDC (Trusted Publishing) conforme requisitos atuais do npm.
- [ ] Publicar primeiro prerelease, por exemplo `0.1.0-alpha.1` com dist-tag `next`, após gates aplicáveis; documentar funcionalidades realmente prontas.
- [ ] Verificar proveniência do pacote, tarball e instalação de consumidor limpo.
- [ ] SemVer e changelog; mudanças de contrato/schema exigem guia de migração, rollback/backup onde aplicável.
- [ ] Promover versão estável somente após critérios de v1; usar `latest` para release aprovado.
- [ ] Plano de incidentes: corrigir por nova versão, deprecate versões defeituosas, nunca tentar sobrescrever versão publicada.

Comandos indicativos (não executados): `npm pack --dry-run`, `npm pack`, `npm install ./<tarball>.tgz`, `npm publish --access public --tag next`. Publicação real requer conta, autorização e configuração externa. Trusted Publishing com GitHub Actions suporta OIDC e geração de provenance conforme documentação oficial; verificar versões mínimas de npm/Node e configuração do workflow antes de liberar.

## 17. Riscos e decisões abertas

| Risco / decisão | Mitigação |
|---|---|
| Escopo excessivo | v1 embedded; adiar gateway, remoto, sandbox e HA. |
| Processo filho ainda compartilha host/privilégios | Env allowlist, isolamento externo para código não confiável, limites OS, documentar domínio de falha. |
| OOM ou crash do core | Supervisor externo, estado durável, reservas, recovery e backups. |
| Redis failover perde writes | ACK mode declarado, AOF, WAITAOF opcional, testes e RPO; sem promessa de exactly-once. |
| SQLite bloqueia loop | Driver/executor dedicado, transações curtas, busy policy; selecionar driver após spike. |
| Métricas de CPU imprecisas | Capability detection e modo conservador; benchmark por plataforma. |
| Autoscaling oscilante | Cooldown, histerese, amostras e rollback. |
| Repetição de efeitos externos | Retry safety default unknown, dedup de submissão não equivale a idempotência de efeito. |
| Artefato desaparece/muda | Releases imutáveis e retenção por referências, digest e validação. |
| Nome/licença/stack | Confirmar mantenedor; validar nome npm, driver SQLite, mínimos Node, ESM/CJS e custo de dependências. |

## 18. Primeiro entregável e instrução para o agente

Priorizar F0+F1, sem Redis, API HTTP, IA ou otimização sofisticada. Entregar pacote instalável localmente, `MemoryAdapter`, `ProcessAdapter`, registro local mínimo de uma ou mais definições, fila limitada, lifecycle, timeout, tratamento de crash, restart guard e testes automatizados. Depois avançar registry completo e SQLite. Não chamar protótipo de produção segura antes dos gates. Não publicar ou modificar repositórios existentes sem autorização.

Prompt inicial para implementação:

> Implemente Yavanna, mantendo AdaptiveWorkerPool como abstração pública central, seguindo esta especificação como fonte de verdade. Comece pelas fases F0 e F1, com TypeScript strict, Ports & Adapters e API pública proposta. Antes de codificar, registre ADRs e invariantes. O core não deve importar código de negócio nem depender de storage específico. Use ProcessAdapter para execução isolada, MemoryAdapter volátil e fila com quotas atômicas, timeout, tratamento de falhas e shutdown. Crie testes unitários, contratos, integração e chaos para crash/loop infinito. Teste o tarball local ESM/CJS. Não implemente funcionalidades futuras para simular completude, não use fallback silencioso e não prometa exactly-once ou sandbox. Ao final, entregue comandos reproduzíveis, resultados de testes reais, limitações, decisões e próximos itens do backlog. Se houver conflito entre performance e integridade, preserve integridade. Não publique no npm até autorização explícita.

## 19. Referências técnicas oficiais

Consultadas para fundamentar os mecanismos e suas limitações; o desenho e os thresholds são propostas próprias.

- Node.js releases: https://nodejs.org/en/about/previous-releases
- Node.js worker threads: https://nodejs.org/api/worker_threads.html
- Node.js child process: https://nodejs.org/api/child_process.html
- SQLite WAL: https://www.sqlite.org/wal.html
- SQLite PRAGMA: https://www.sqlite.org/pragma.html
- Redis persistence: https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/
- Redis WAITAOF: https://redis.io/docs/latest/commands/waitaof/
- Redis scripting: https://redis.io/docs/latest/develop/interact/programmability/eval-intro/
- Redis Cluster: https://redis.io/docs/latest/operate/oss_and_stack/management/scaling/
- npm trusted publishing: https://docs.npmjs.com/trusted-publishers/
- npm publish: https://docs.npmjs.com/cli/publish/

---

**Critério central:** um worker pode falhar; a pool deve conter a falha, preservar a consistência e recuperar-se quando seguro. Se não houver recuperação segura, deve reduzir disponibilidade explicitamente em vez de sacrificar a integridade. A complexidade pertence ao motor, não à aplicação.
