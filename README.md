# GALUPA (Gossiping Aggregated Locking and oUtput Proofs for Accountability in BFT) implementation on BFT-SMaRt

This implementation is based on a Byzantine fault-tolerant state machine replication project called [BFT-SMaRt](https://github.com/bft-smart/library), a Java open source library maintained by the LASIGE Computer Science and Engineering Research Centre at the University of Lisbon.

Branch `galupa` is where we implement GALUPA accountability mechanism. 

On tag `original` We made vulnerability fixes and typo fixes on the original implementation. Those fixes have been submitted as Pull Requests on the upstream repo: https://github.com/bft-smart/library/pull/121. Sadly they have not been merged yet.

In order to reproduce our evaluation, follow the following instruction steps.

## Configurations

The validators' addresses must be specified in the configuration file (see `config/hosts.config`):

```
#replica id, address, request port, p2p port
0 172.24.236.202 11451 14514
1 172.24.236.205 11451 14514
2 172.24.105.154 11451 14514
3 172.29.171.251 11451 14514
```

The system configurations also have to be specified (see`config/system.config`). Most of the parameters' explanations can be found at https://github.com/bft-smart/library/wiki/BFT-SMaRt-Configuration.

Important system parameters:

1. `system.servers.num`: number of replicas.
2. `system.servers.f`: Maximum number of faulty replicas supported
3. `system.initial.view`: Replicas IDs for the initial view, separated by comma. Replica IDs refers to rows of `config/hosts.config`, and the number of IDs should be equal to `system.servers.num`.

GALUPA parameters:

1. `system.galupa.enabled`: Enable the QC storing data structure of GALUPA. When disabled, GALUPA falls back to BFT-SMaRt-verify.
2. `system.galupa.gossip_p`: Rate of disseminating QCs.

## Build & Pack

Type `./gradlew installDist` in the main directory. The required jar files and default configuration files will be available in the `build/install/library` directory.

**WARNING:** You might need to give execution permission to the `gradlew` script.

Copy content of `build/install/library` into multiple folders for local testing or machines for distributed testing.

## Start the validators

```
./smartrun.sh bftsmart.benchmark.ThroughputLatencyServer 0 {request_size}
./smartrun.sh bftsmart.benchmark.ThroughputLatencyServer 1 {request_size}
./smartrun.sh bftsmart.benchmark.ThroughputLatencyServer 2 {request_size}
./smartrun.sh bftsmart.benchmark.ThroughputLatencyServer 3 {request_size}
......
```

The `{request_size}` parameter is the size of the requests issued by the client. You can set it to 32 in accordance to our evaluation.

**Important tip #1:** Never forget to delete the `config/currentView` file after you modify `config/hosts.config` or `config/system.config`. If `config/currentView` exists, BFT-SMaRt always fetches the group configuration from this file first. Otherwise, BFT-SMaRt fetches information from the other files and creates `config/currentView` from scratch. Note that `config/currentView` only stores information related to the group of replicas. You do not need to delete this file if, for instance, you want to change the value of the request timeout.

## Start the client

**Important tip #2:** Clients requests should not be issued before all replicas have been properly initialized. Replicas are ready to process client requests when each one outputs `Ready to process operations` in the console.

Once all replicas are ready, a client can be launched as follows:

```
./smartrun.sh bftsmart.benchmark.ScheduledIntervalClient {client_id_start} {thread_num} {latency_lower_bound} {request_size} {exp_duration}
```

`bftsmart.benchmark.ScheduledIntervalClient` is a client we design for evaluating consensus-level throughput instead of a transaction-level one.
- `{thread_num}`: client threads will be launched in one process, numbered from `{client_id_start}` to `{client_id_start} + {thread_num} - 1`.
- After one request is issued, after `{latency_lower_bound}` ms, the next request will be issued once any thread is idle.
- If `{latency_lower_bound}` is higher than latency, validators will have to wait for requests. If `{latency_lower_bound}*{thread_num}` is lower than latency, there would be no idle threads at some time. 
- No more requests will be issued after `{exp_duration}` ms.

## Collect Data

Evaluate throughput with server logs. `grep "Last finished consensus"`

Evaluate latency with client logs.